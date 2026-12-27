# Falling back to Amazon S3 when the proxy is unavailable

`s3_fallback.py` wraps a boto3 S3 client so that requests go through Hybrid Cache for Amazon S3
first and go to Amazon S3 directly when the proxy cannot be reached. Use it where a request must
still succeed when no proxy is up. A request sent direct is not served from the cache.

It also counts what it does, so you can see how much traffic went around the cache and why.

## Contents

- [Usage](#usage)
- [When a request falls back](#when-a-request-falls-back)
- [Writes and cache staleness](#writes-and-cache-staleness)
- [Measuring traffic that bypasses the cache](#measuring-traffic-that-bypasses-the-cache)
- [Security](#security)
- [What it does not cover](#what-it-does-not-cover)
- [Running the tests](#running-the-tests)
- [License](#license)

## Usage

Copy `s3_fallback.py` into your project. It needs boto3 and nothing else.

```python
from s3_fallback import FallbackS3Client

s3 = FallbackS3Client(
    proxy_url="https://<proxy-host>:3129",  # The TLS proxy listener
    region_name="<region>",
)

obj = s3.get_object(Bucket="<bucket>", Key="<key>")
data = obj["Body"].read()

print(s3.stats())
# {'proxy_requests': 1, 'cache_hits': 1, 'cache_hit_bytes': 48213, 'proxy_bytes': 48213,
#  'direct_requests': 0, 'direct_bytes': 0, 'fallbacks': {}}
```

Every S3 API method of a boto3 client (`get_object`, `put_object`, `list_objects_v2`, and so on)
is available with the same parameters and return values. The wrapper holds two clients, one
routed through the proxy and one direct, created from the same `boto3.Session`, so both use the
same credentials.

`proxy_url` must be the TLS proxy listener (port 3129), an `https://` URL. The client's requests
then travel inside a TLS connection to the proxy, and the proxy connects to S3 over verified TLS.

The proxied client's endpoint URL is `http://s3.<region>.amazonaws.com`. The `http://` scheme
only tells botocore to hand each request to the proxy, which can then read and cache it; no
request goes to that address unencrypted. An `https://` endpoint would make botocore open a
`CONNECT` tunnel through the proxy instead, which the proxy cannot cache, so the wrapper refuses
one.

The wrapper refuses an `http://` `proxy_url` unless you pass `allow_plaintext_proxy=True`. With
it, signed requests reach the proxy unencrypted; see
[What a cleartext hop exposes](../../ARCHITECTURE.md#what-a-cleartext-hop-exposes). Use it only
for a proxy on the same host, reached over loopback, or for local testing.

The proxy is configured on the client itself, not through `HTTP_PROXY`, so nothing else in the
process is affected: no other AWS client, and no credential lookup from the instance metadata
service.

| Parameter | Default | Meaning |
|---|---|---|
| `proxy_url` | required | The TLS proxy listener, `https://<proxy-host>:3129`. No path and no credentials |
| `allow_plaintext_proxy` | `False` | Accept an `http://<proxy-host>:3128` `proxy_url`, for a proxy on the same host or local testing |
| `region_name` | required | The bucket's Region |
| `session` | a new `boto3.Session()` | Where credentials come from |
| `connect_timeout` | `2` | Seconds to wait for a connection to the proxy, TLS handshake included |
| `read_timeout` | `60` | Seconds to wait for data from the proxy |
| `open_seconds` | `30` | After a proxy failure, how long to send everything direct before trying the proxy again |
| `fallback_writes` | `False` | Whether writes also go direct when the proxy fails. See [Writes and cache staleness](#writes-and-cache-staleness) |
| `config` | none | A `botocore.config.Config` for both clients, for example retry settings. The wrapper sets the proxy and user-agent fields of both clients, and the timeouts of the proxied one |
| `on_event` | none | A function called with a `dict` for each request and fallback, for your own metrics |
| `proxied_endpoint_url` | `http://s3.<region>.amazonaws.com` | Override for other partitions or S3-compatible stores |
| `direct_endpoint_url` | S3's endpoint for the Region | Override for the direct path |

**If S3's hostnames resolve to the proxy in your network**, through a hosts file or a private DNS
zone, the direct client would reach the same proxy it is meant to avoid. Set
`direct_endpoint_url` to a hostname your override does not cover, for example
`https://s3.dualstack.<region>.amazonaws.com`.

## When a request falls back

| What happens on the proxy path | Falls back? | `fallbacks` reason |
|---|---|---|
| Connection refused, connect timeout, TLS failure, or a connection the proxy closes at a connection limit | Yes | `connect` |
| Read timeout, or the connection closes before a response | Yes | `transport` |
| A `5xx` the proxy generated itself (for example `502` when it cannot reach S3, `503` when it is shedding load) | Yes | `proxy-5xx` |
| Within `open_seconds` of one of the failures above | Yes, without trying the proxy | `circuit-open` |
| A `GetObject` body that breaks part-way through | The rest of the body comes from S3 | `mid-body` |
| An S3 error the proxy passes through: `404`, `403`, `412`, S3's own `503 SlowDown` | No. S3 would give the same answer direct | none |

When a proxy sheds load, by answering `503` at
[`max_concurrent_requests`](../../CONFIGURATION.md#max-concurrent-requests) or closing connections
at a [connection limit](../../CONFIGURATION.md#connection-limits), the wrapper sends requests direct
for `open_seconds` at a time. Size those limits for your clients' peak load.

**Why the connect timeout is short.** botocore waits 60 seconds per address by default. A proxy
that has crashed refuses the connection at once, but a hung one, or one behind a network path that
drops packets, makes each request wait out the whole timeout before anything else happens. Set
`connect_timeout` above the time a connection to the proxy normally takes on your network, so
that only a failed proxy reaches it.

**Retries.** botocore normally retries a request that fails to connect, which here would mean
trying the same unreachable proxy several times before falling back. The wrapper stops those
retries on the proxy path only. S3's own throttling and server errors, passed through the proxy,
keep botocore's normal retries, and the direct client keeps all of them. botocore's
`max_attempts` counts retries, so `max_attempts: 2` allows three attempts; use
`total_max_attempts` to set the total.

**Telling the proxy's errors from S3's.** The proxy passes S3's error responses through with S3's
`x-amz-request-id` header
([Common response headers](https://docs.aws.amazon.com/AmazonS3/latest/API/RESTCommonResponseHeaders.html)).
The proxy's own error responses carry no `x-amz-request-id`, so a `5xx` without it came from the
proxy. S3 may then be healthy, so the request is worth sending direct.

**The circuit breaker.** After a proxy failure, every request goes direct for `open_seconds`.
Then one request tries the proxy. If it succeeds, requests go through the proxy again; if it fails,
the wait starts over. Without this, a hung proxy would cost every request its connect timeout,
not only the first.

**A broken download.** A proxy that restarts or loses its connection mid-transfer ends the
response early. The `Body` the wrapper returns notices this, requests the remaining bytes from S3
with a `Range` header, and continues. The resumed request carries `If-Match` with the object's
original ETag, so if the object was overwritten in the meantime S3 answers
`412 Precondition Failed` and `read()` raises, rather than joining bytes from two versions
([GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)). botocore does
not check a resumed body against the object's checksum. This applies to `GetObject` only.

## Writes and cache staleness

By default only reads (operations whose names begin with `Get`, `Head` or `List`) fall back.
A write that fails on the proxy path raises the error, as it would without the wrapper.

Set `fallback_writes=True` to send failed writes direct too. The proxy removes its cached copy of
an object when a write for that object passes through it. A write sent direct does not pass
through it, so a client reading that key through the proxy can get the previous version until
`get_ttl` expires. The default is `1d` ([TTL types](../../CONFIGURATION.md#ttl-types)). Objects
written once under new keys are unaffected. Where keys are overwritten, set `get_ttl` to the
staleness you can accept; see [Cache freshness](../../CACHE_FRESHNESS.md#get-ttl-get_ttl).

A write body is sent again on the direct path, so it must be `bytes`, a `str`, or a seekable file
object. A non-seekable stream cannot be sent twice, and the wrapper raises the proxy-path error
instead.

## Measuring traffic that bypasses the cache

**The wrapper's counters** show how much of your traffic went around the cache, and why.
`stats()` returns them, and `on_event` receives one event per request:

```python
{"path": "proxy", "operation": "GetObject", "cache_hit": True, "bytes": 48213}
{"path": "direct", "operation": "GetObject", "reason": "connect", "bytes": 48213}
```

`cache_hit` comes from the `X-Cache: HIT` header the proxy sets on a response it served from its
cache. A proxy response without it was fetched from S3 by the proxy: a cache miss, or a request
the proxy does not cache.

**The proxy's metrics** count what the proxy did with the requests it received: cache hits and
misses, requests forwarded uncached by reason (`cache_bypasses_by_reason`), writes not cached
(`bypassed_puts_total`) and bytes served from cache. See
[Metrics reference](../../METRICS_REFERENCE.md). They cannot count requests that never reached
the proxy.

**S3 server access logs** record requests that reached S3, including fallbacks and clients that
use neither the wrapper nor the proxy. Cache hits never reach S3, so they do not appear. The
wrapper adds `s3-proxy-fallback/1 path/proxy` or `s3-proxy-fallback/1 path/direct` to the
`User-Agent` of each request, and a request forwarded by a proxy also carries the proxy's
`Referer`. [Querying S3 server access logs](../../CONFIGURATION.md#querying-s3-server-access-logs)
gives queries that group requests by `Referer`. In those queries,
`user_agent LIKE '%s3-proxy-fallback/1 path/direct%'` selects the wrapper's direct requests.

## Security

- **Credentials stay with the client.** Both clients sign their own requests. The proxy holds no
  AWS credentials and receives only signed requests, the same requests S3 receives.
- **boto3 does not verify the proxy's certificate.** For boto3, TLS on the hop to the proxy
  protects against passive observation only, not against an active attacker who can impersonate
  the proxy; see
  [Configuring clients to trust the certificate](../../GETTING_STARTED.md#configuring-clients-to-trust-the-certificate).
  The direct path verifies S3's certificate as usual.
- **Use urllib3 1.26 or later.** botocore on urllib3 1.25 fails every request to an `https://`
  proxy with `ConnectionClosedError`, so with this wrapper every request would go direct. A
  `connect` or `transport` fallback count close to your request count is the sign of this or
  another configuration problem.
- **The direct client ignores proxy environment variables.** It is created with an empty proxy
  map, so a process-wide `HTTPS_PROXY` cannot route the fallback path through the proxy it is
  meant to avoid.
- **`proxy_url` is validated** and must not contain credentials. Log messages name the operation
  and the error type, never the URL, key or response content.

## What it does not cover

- **Managed transfers** (`upload_file`, `download_file`, `upload_fileobj`, `download_fileobj`),
  paginators, waiters and presigned URLs. Use `s3.proxied_client` or `s3.direct_client` for
  those; they get no fallback. For large transfers, the AWS CRT-based transfer client in the AWS
  CLI spreads requests across proxies and retries another address on failure; see
  [Fleet behind one proxy name](../../GETTING_STARTED.md#fleet-behind-one-proxy-name).
- **SDKs other than boto3.** The same design applies: two clients, a short connect timeout, no
  retries against the proxy for connection failures, a breaker, and `If-Match` on any resumed read.
- **A proxy that answers with wrong content.** The wrapper falls back only when it cannot reach
  the proxy or finish an exchange with it. It does not check the content of a successful response.

## Running the tests

The tests run against a fake proxy and a fake S3 on loopback and need no AWS account. From this
directory, with boto3 and pytest installed:

```bash
python3 -m pytest -q test_s3_fallback.py
```

## License

MIT No Attribution (MIT-0), the same license as Hybrid Cache for Amazon S3. See the header of
`s3_fallback.py`.

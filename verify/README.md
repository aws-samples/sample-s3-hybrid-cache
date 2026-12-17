# Verification suite groups

This directory holds the verification suite for Hybrid Cache for Amazon S3: `run.sh`, the helpers in `lib/`, one file per group in `groups/` and the list of groups in `MANIFEST.tsv`. This page lists every group and what each one needs. [Verification](../docs/VERIFICATION.md) explains how to configure and run the suite and how to read its result.

Run the suite only against a test environment, never production. It creates, overwrites and deletes objects in the bucket and prefix you name, and with destructive groups enabled it also rewrites `cache_rules.json`, writes files on the cache volume and restarts proxies.

## What is here

| Path | Contents |
|---|---|
| `run.sh` | The runner. It takes `--config FILE` and the flags described in [Verification](../docs/VERIFICATION.md). |
| `verify.example.conf` | Every configuration field, commented. Copy it and fill in the required fields. |
| `groups/` | One shell file per group, run in the order of the third column of `MANIFEST.tsv`. |
| `lib/` | The helpers the runner and the groups share, including the configuration reader `config.py`. |
| `local/` | A single-proxy test environment in containers, with its own configuration file. |
| `profiles/` | A configuration file for one proxy on a local disk, in front of Amazon S3. |

## How to read the table

A group is a set of related checks. Each check prints one outcome line, so a group's Lines figure is the number of lines it prints in every state, including when it cannot run. The run prints the planned total as `planned lines` before the first group.

A group that cannot run prints its lines as NOT-RUN and names the missing input. A group that needs a state it cannot read prints APPARATUS, which means the verdict is unknown. The table gives the outcome of an unmet input where it is not NOT-RUN.

Name a group by the first column to run it alone: `bash verify/run.sh --config <file> --only T71`. T62 and T63 are one group, selected by either name.

A destructive group runs only when its kind is listed in `opt_in.destructive` and the run is started with `--allow-destructive`. Otherwise its lines read NOT-RUN naming the missing half. The kinds are:

- `cache_rules`: the group writes `cache_rules.json`. The run restores the file that was there.
- `cache_volume`: the group plants, rewrites or removes files on the cache volume, or holds a lock.
- `restart`: the group restarts a proxy.
- `proxy_state`: the group leaves state in a proxy's memory that outlives the run.

Several groups need the cache volume, so set `cache_volume.path` whenever you list `cache_rules` or `cache_volume`. Without a readable path, every line that reads the cache volume reads NOT-RUN naming `cache_volume.path`. Without a writable one, so does every line of a `cache_rules` or `cache_volume` group.

The table records no expected figures. A count of passing lines depends on the inputs you configure.

## Groups

| Group | Lines | What it checks | Optional input, and what an unmet input prints | Destructive |
|---|---|---|---|---|
| T1 | 2 | Reads a copy of the seed object twice through the proxy: both reads return the same bytes, and the second (a hit) is faster than the first. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T2 | 3 | HEAD of the seed copy returns ContentLength, ETag and ContentType. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T3 | 2 | A range GET of the seed copy returns a Content-Range header and exactly 1 MiB. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T4 | 1 | If-None-Match with the object's ETag answers 304. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T5 | 1 | If-Match with the object's ETag answers 200. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T6 | 1 | If-Match with a wrong ETag answers 412. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T7 | 1 | An If-Match list with one matching entry answers 200. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T8 | 1 | An If-None-Match list with one matching entry answers 304. | `s3.seed_object`, with NOT-RUN naming the field when it is unset or absent. `s3.origin_lacks` listing `etag_lists` also reads NOT-RUN naming it. | No |
| T9 | 1 | A small PUT then GET through the proxy returns the same bytes. | None. | No |
| T10 | 1 | A 256 MiB single-part PUT then GET returns the same bytes. | None. | No |
| T11 | 14 | A 2-part multipart upload returns the same bytes. A 10-part upload is write-cached with the right part count and the full content length. A HEAD with `partNumber` does not leave one part's length in the whole object's entry. | A readable `cache_volume.path` for the three lines that read the 10-part upload's entry, which read NOT-RUN naming it without one. `s3.origin_lacks` listing `part_head` reads the HEAD lines NOT-RUN naming it. | No |
| T12 | 1 | A GET after a DELETE through the proxy returns 404. | None. | No |
| T13 | 2 | A presigned GET URL with a Range, sent through the proxy, returns 206 and 1024 bytes. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. | No |
| T14 | 3 | An SSE-C PUT through the proxy succeeds, a GET with the key returns the exact bytes, and a GET without the key is refused and leaves no cache entry. | `buckets.sse_c`. Unset, its lines read NOT-RUN naming the field. Without a readable `cache_volume.path`, T14c reads NOT-RUN naming it. | No |
| T15 | 3 | A signed HEAD and GET through the proxy with the bucket in the host name (virtual-hosted style) succeed and return the same bytes. | None. | No |
| T16 | 2 | The Content-Type of an object written through the proxy is the one S3 holds and the proxy returns. | None. | No |
| T17 | 1 | Five concurrent GETs of one uncached key return identical bytes. | None. | No |
| T18 | 1 | After only the first 5 MiB of an object is cached by a range read, a full GET returns the correct bytes. | None. | No |
| T19 | 1 | A just-written object reads back byte-exact on a repeat GET. | None. | No |
| T20 | 3 | Each proxy in `proxy.hosts` reports Healthy on its `/health` listener. | A second and third proxy in `proxy.hosts`. With fewer, T20b and T20c read NOT-RUN naming the count. | No |
| T21 | 10 | A glob rule in `cache_rules.json` changes live caching: a no-cache rule leaves no entry, a control key is cached, `get_ttl` 0 and `head_ttl` 0 revalidate, and eager invalidation removes the entry. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. | `cache_rules` |
| T22 | 2 | With the proxy's `upstream_overrides` set to reach S3 over plaintext HTTP on port 80, a PUT and GET succeed with valid signatures and the second GET is served from cache. | A readable `cache_volume.path` for T22b, which reads NOT-RUN naming it without one. | No |
| T23 | 2 | With a self-signed HTTPS origin, an override with `validate_tls: false` accepts the certificate, and one with `validate_tls: true` rejects it with `UpstreamTLSValidationFailed`. | `origins.s3_compatible_endpoint`, the variables named by `origins.s3_compatible_credentials_env` and `origins.s3_compatible_bucket`. An unmet input reads NOT-RUN naming it. Also `origins.s3_compatible_tls_endpoints`, two `HOST:PORT` entries, with matching `upstream_overrides` entries in the proxy's configuration. | No |
| T24 | 1 | A PUT and GET through the proxy to a plaintext S3-compatible origin returns the same bytes. | `origins.s3_compatible_endpoint`, the variables named by `origins.s3_compatible_credentials_env` and `origins.s3_compatible_bucket`. An unmet input reads NOT-RUN naming it. | No |
| T25 | 2 | A 512 MiB single-part PUT then GET returns the full object byte-exact on the streamed write path. | None. | No |
| T26 | 2 | With an oversize `.meta` planted for a key, a burst of GETs returns the correct bytes and each completes within 10 seconds. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. | `cache_volume` |
| T27 | 3 | A corrupt `.meta` is healed: the second GET is a hit and the file holds valid metadata again. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. | `cache_volume` |
| T28 | 2 | A legacy `.meta` with an inline body is healed to the current format on GET. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. | `cache_volume` |
| T29 | 2 | All proxies are healthy with the upstream timeout settings, and a normal cached GET is not aborted by the idle watchdog. | `s3.seed_object` for T29b, which reads NOT-RUN naming the field when it is unset or absent. | No |
| T30 | 4 | One ranged download by the AWS CLI's CRT client of a 64 MiB object seeded direct to S3 is byte-exact, writes range data and a `.meta` with ranges, and re-reads byte-exact from cache. | A readable `cache_volume.path` for T30b and T30c, which read NOT-RUN naming it without one. | No |
| T31 | 2 | With `evaluate_conditions_from_cache` set for a prefix, an If-Match GET with the cached ETag is served from the cache without a new fetch from S3. | A writable `cache_volume.path`. When it is not writable both lines read NOT-RUN naming it. | `cache_rules` |
| T32 | 3 | `/metrics` carries `bucket_traffic` with the test bucket's entry, and the dashboard's `/api/bucket-traffic` returns it. | The metrics and dashboard listeners on the first proxy. An unreadable body reads APPARATUS. | No |
| T33 | 3 | `/metrics` and the dashboard's `/api/bandwidth` carry the download bandwidth fields. | The metrics and dashboard listeners on the first proxy. An unreadable body reads APPARATUS. | No |
| T34 | 3 | After a GET hit and a HEAD hit, the dashboard's `/api/cache-stats` reports non-zero `get_hits` and `head_hits`. | `s3.seed_object`; when it is unset or absent, its lines read NOT-RUN naming the field. The dashboard listener. An unreadable body reads APPARATUS. | No |
| T35 | 10 | The built-in denylist stores `.jpg` writes uncompressed and `.txt` writes LZ4-compressed, for single-part and multipart uploads, and a rule with `compression_enabled` forces compression of a `.jpg`. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. | `cache_rules` |
| T36 | 19 | With `page_widening` set for a prefix, footer and mid-object reads from a presigned URL are widened into page-sized range files and re-reads are byte-exact. Conditional range requests (If-Range, If-Match, If-None-Match) return the right status and bytes. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. `s3.origin_lacks` listing `if_range` reads the If-Range lines NOT-RUN naming it. | `cache_rules` |
| T37 | 6 | The TLS proxy listener completes a handshake, a PUT and GET through it are byte-exact and cached, a range read returns the exact bytes, and a direct upload to S3 leaves no cache entry. | `tls.enabled` true and `tls.ca_file`, the listener's certificate, which must be in this client's system trust store. Otherwise all lines read NOT-RUN naming the cause. A readable `cache_volume.path` for T37d and T37f, which read NOT-RUN naming it without one. | No |
| T45 | 6 | When a cached range has a missing middle extent file, the repair refetch is shed with `Retry-After` while other requests use up the in-flight memory ceiling. It completes byte-exact as a hit once one holder is released. | A writable `cache_volume.path` and a non-zero in-flight ceiling on the proxy (`server.max_inflight_buffer_bytes`). Without a writable `cache_volume.path` its lines read NOT-RUN naming it. When the proxy reports none and `proxy_config.file` does not set it, its lines read NOT-RUN naming it. When `proxy_config.expect` declares `ledger_ceiling` they read FAIL. | `cache_volume` |
| T41 | 3 | After `head_ttl` expires, a HEAD refresh returns metadata, and a later HEAD is served from cache. | None. | No |
| T42 | 6 | A presigned PUT through the proxy reads back byte-exact from S3 and is write-cached. A POST object upload reads back byte-exact from S3 and is not write-cached. | `boto3` for the client's `python3`; without it all lines read NOT-RUN naming it. A readable `cache_volume.path` for T42c and T42f, which read NOT-RUN naming it without one. | No |
| T43 | 2 | A large presigned PUT streams through the proxy without reserving memory for its body against the in-flight memory ceiling. | `boto3` as for T42, and a non-zero in-flight ceiling on the proxy (`server.max_inflight_buffer_bytes`). When the proxy reports none and `proxy_config.file` does not set it, its lines read NOT-RUN naming it. When `proxy_config.expect` declares `ledger_ceiling` they read FAIL. | No |
| T44 | 7 | Mountpoint for Amazon S3 mounts the bucket through the proxy, `ls` lists the seeded object, `cp` from the mount is byte-exact and fills the proxy cache, and `cp` into the mount reaches S3. | `mount-s3` on `PATH` and `clients.mount_s3_version` equal to its version. Missing, unset or different, all lines read NOT-RUN naming the cause. A readable `cache_volume.path` for T44e, which reads NOT-RUN naming it without one. | No |
| T39 | 5 | A signed PUT and a multipart upload to a bucket in a region the proxy has not used yet succeed, without a 502, and read back byte-exact. | `buckets.cold`, two `bucket@region` entries. Unset, all lines read NOT-RUN naming the field. | No |
| T48 | 5 | A GET with `partNumber` of a multipart object returns the part count and does not change what a later whole-object GET returns. | `s3.origin_lacks` listing `part_head` changes only how the fixture's part count is read. | No |
| T49 | 2 | The 256 MiB and 512 MiB uploads of T10 and T25 are write-cached. | A readable `cache_volume.path`. Without it the lines read NOT-RUN naming the path. | No |
| T50 | 3 | On the first proxy, `write_cache.resident_bytes` and `write_cache.inflight_bytes` do not exceed `write_cache.staging_bound_bytes`, and `over_bound` agrees with the comparison. | The metrics listener on the first proxy. | No |
| T87 | 1 | A write-cached object's first GET takes its staged bytes out of the write cache counter in `/metrics`. | A readable `cache_volume.path`. Without it the line reads NOT-RUN naming the path. | No |
| T52 | 5 | After an overwrite of a cached object, the object reads back byte-exact immediately and after a consolidation cycle, and a length-changing overwrite does not leave the old range file behind. | A readable `cache_volume.path`. Without it all lines read NOT-RUN naming it. | No |
| T54 | 6 | An expired but present entry is revalidated with a conditional request and its cached bytes are served, not downloaded again. A stored-fresh control entry does the same. | A writable `cache_volume.path`. Without it the lines read NOT-RUN naming the path. | `cache_rules` |
| T55 | 8 | After `get_ttl` is tightened to 0 for a cached object, an If-Match GET is forwarded to S3, and an object outside the rule is still served from cache. | A writable `cache_volume.path`. Without it the lines read NOT-RUN naming the path. | `cache_rules` |
| T56 | 8 | A write-cached object, single-part or multipart, is served with Last-Modified on GET and HEAD. | A writable `cache_volume.path` for the HEAD arm, which reads NOT-RUN without it. `s3.origin_lacks` listing `part_head` changes only how the multipart fixture's part count is read. | `cache_volume` |
| T59 | 5 | A 5 GiB object reads byte-exact cold and again from cache, the cached read holds no in-flight memory for the object, and a HEAD of it does not load it into memory. | `opt_in.large_objects` set to true; otherwise the lines read NOT-RUN naming it. 6 GiB free under the client's `/tmp` and a `cache.max_cache_size` that holds the object (the proxy's default of 10 GiB is assumed when `proxy_config.file` leaves the field out; with no `proxy_config.file`, only the cache's current total and limit from `/metrics` are checked). Otherwise the lines read NOT-RUN naming the cause. When the client's free space cannot be read, the local fixture comes out the wrong size, the direct seed to S3 fails or presigning fails, the first line reads APPARATUS. | No |
| T60 | 3 | `write_cache.setup_abandoned_total_put` is readable on every proxy and does not rise across a 4 MiB PUT. | A readable `cache_volume.path`. Without it T60b reads NOT-RUN naming it. | No |
| T62, T63 | 9 | On each proxy, the keys of `connection_pool.connections_created` are endpoint names, not IP addresses (T62), and the adaptive connection fields are present and in range (T63). | A second and third proxy in `proxy.hosts` for the lines that read them. With fewer, those lines read NOT-RUN naming the count. | No |
| T65 | 3 | A signed open-ended range and a signed suffix range over a partly cached `get_ttl` 0 object keep their Range and return the exact bytes. | A writable `cache_volume.path`. Without it the lines read NOT-RUN. | `cache_rules` |
| T68 | 10 | A GET with a version ID does not fill the unversioned key. A cold open-ended range read is not stored as the whole object. | Versioning Enabled on `s3.bucket`; otherwise the lines read NOT-RUN with the command to enable it. A readable `cache_volume.path`; without it the lines read NOT-RUN naming it. | No |
| T69 | 5 | A client's Host header that names an uncovered host does not make another client's correct request fail. | `buckets.cold`, two `bucket@region` entries, and `proxy_state` in `opt_in.destructive`. Unset, the lines read NOT-RUN naming the field. | `proxy_state` |
| T70 | 7 | After one proxy acknowledges an overwrite, a DeleteObjects, a form POST or a differently spelled key, the other proxies return the new object, or 404, within the bound. | Three proxies in `proxy.hosts`, `boto3` and a readable `cache_volume.path`. Otherwise the lines read NOT-RUN naming the cause. | No |
| T71 | 12 | A cached range hit reports the object's size, not the range's length, in Content-Range. | A readable `cache_volume.path` for the exact-extent lines. Without it, T71b, T71d-T71h, T71j and T71k read NOT-RUN naming the cause, and T71a, the sub-range controls T71c and T71i, and T71l still run. | No |
| T72 | 9 | A malformed Host header is refused with 400, and a double quote in the key or bucket name is escaped in the access log record. | `logs.access_log_dir`. Without it the access log lines read APPARATUS. | No |
| T73 | 10 | An upstream write that stalls ends in a 504 within `connection_pool.upstream_write_idle_timeout`, in the response and in the access log. | `origins.silent_endpoint`, an `upstream_overrides` entry for it in the proxy's configuration (and no `connect_allowlist`), `origins.s3_compatible_credentials_env`, `logs.access_log_dir` and `cache_volume.path`. An unmet input reads NOT-RUN or APPARATUS naming it. | No |
| T74 | 3 | SelectObjectContent is refused with 501 NotImplemented, and a control POST without the select parameter succeeds. | `origins.s3_compatible_endpoint`, the variables named by `origins.s3_compatible_credentials_env` and `origins.s3_compatible_bucket`. An unmet input reads NOT-RUN naming it. | No |
| T80 | 5 | A fill that meets a newer version removes the cached one. A write-cached object read past `put_ttl` is kept and revalidated. | A writable `cache_volume.path`. Unset or not writable, its lines read NOT-RUN naming it. A second proxy in `proxy.hosts` for T80c, which reads NOT-RUN naming the count. | `cache_rules` |
| T81 | 2 | Requests a proxy answers while it shuts down appear in its access log after the restart. | `restart.command`, `logs.access_log_dir` and `proxy_config.file` with `logging.access_log_enabled` true. With access logging off both lines read NOT-RUN naming it. | `restart` |
| T82 | 8 | After an overwrite made outside the proxies, a GET with part of the old version cached returns the new version, whole and at its new length. | A readable `cache_volume.path`, where each fixture's cached old version is confirmed. Without it the lines read NOT-RUN naming it. | No |
| T84 | 2 | A CopyObject that S3 holds past the client's 60 second read timeout completes through the proxy. | `s3.copy_seed_object` and `boto3`. Unset or absent, T84a and T84b read NOT-RUN naming it. | No |
| T86 | 2 | A mainline revalidation that S3 answers with 304 and one answered with new data each move their own outcome counter in `/metrics`. | A writable `cache_volume.path` and the metrics listener. Without them the lines read NOT-RUN or APPARATUS naming the cause. | `cache_rules` |
| T85 | 5 | The listener connection cap, the header-read timeout and a held CONNECT tunnel behave as configured on the first proxy, which is restarted on a changed configuration and restored. | `proxy_config.file` holding a top-level `server:` block, `restart.command`, and for the tunnel line `tls.enabled`. An unmet input reads NOT-RUN naming it. | `restart` |
| T58 | 7 | After one proxy overwrites an object with a same-length body, a warm proxy returns one self-consistent version, the new one, and not a mix. | Three proxies in `proxy.hosts`, `proxy_config.file`, `logs.app_log_dir` and `restart.command`. An unmet input reads NOT-RUN naming it. | `restart` |
| T88 | 7 | A request through a Multi-Region Access Point is cached like any other origin: hits, a range hit, revalidation signed with SigV4 and SigV4A, and a SigV4A aws-chunked PUT. | `mrap.alias`, `mrap.bucket` and `mrap.account_id`, `awscrt` for the client's `python3`, and a writable `cache_volume.path`. An unmet input reads NOT-RUN naming it. | `cache_rules` |
| T46 | 5 | Access log retention applies to the directory: a GET produces a record naming the key, and after a restart a backdated file that does not match the naming convention survives the sweep. | `logs.access_log_dir` and `proxy_config.file` with `logging.access_log_enabled` true. Otherwise the lines read NOT-RUN naming the cause. | `restart` |

For how to configure the suite, the five outcomes and troubleshooting, see [Verification](../docs/VERIFICATION.md).

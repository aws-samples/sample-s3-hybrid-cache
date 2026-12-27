# Verification suite

The verification suite in `verify/` checks a Hybrid Cache for Amazon S3 deployment end to end: it sends real requests through your proxies and checks what they return and cache. Run it only against a test environment, never production. It creates, overwrites and deletes objects under the bucket and prefix you name, and with destructive groups enabled it also rewrites `cache_rules.json`, writes files on the cache volume and restarts proxies. It refuses to start unless its configuration file declares a test environment and, by default, the bucket carries the tag `hybrid-cache-verify=allowed`. Reading the tag needs the `s3:GetBucketTagging` permission. If the call is denied, the run does not start.

This guide is for operators who maintain a deployment and want to check it after a change or an upgrade. You end with a `Results:` line that says which checks passed, which failed and which could not run, and a log that names the cause of each. The suite runs the same way against a fleet of proxies, a single proxy on a local disk, or the containerized environment in `verify/local/`.

## Prerequisites

- A test client with the AWS CLI version 2, `curl`, Python 3.9 or later and bash 4.4 or later. The suite refuses to start on an older bash and names the one to use.
- `boto3` for the client's `python3`, and `awscrt` for the Multi-Region Access Point group. A group that needs either reads NOT-RUN naming it when it is missing.
- A test bucket in Amazon S3 that holds nothing you need, tagged `hybrid-cache-verify=allowed`. Credentials that can read, write and delete objects in it, list its objects and versions, and read its tags and versioning state.
- Network reach from the client to every proxy's client listener and its three monitoring listeners (health, metrics and dashboard), and to S3 without going through a proxy. The monitoring listeners bind to `127.0.0.1` unless `bind_address` says otherwise, so set it, or run the suite on the proxy host. See [Listeners and ports](CONFIGURATION.md#listeners-and-ports).
- For the groups that read the cache volume, the log directories and `config.yaml`, a client that mounts the cache volume and can read the logs and the configuration file at the paths you set.
- For the local environment, Docker Engine with the Compose plugin.

## Run the suite

1. Copy the example configuration. The suite reads the copy and never changes it.

   ```bash
   cp verify/verify.example.conf my-verify.conf
   ```

2. Tag the test bucket. This call replaces the bucket's whole tag set, so include any tags the bucket already carries.

   ```bash
   aws s3api put-bucket-tagging --bucket <bucket> \
     --tagging 'TagSet=[{Key=hybrid-cache-verify,Value=allowed}]'
   ```

3. Fill in the required fields in `my-verify.conf`. Each appears uncommented in the example, and each optional field is commented out with its default.

   | Field | What it is |
   |---|---|
   | `environment.test_environment` | The sentence `yes-this-is-a-test-environment`, typed exactly. Anything else stops the run. |
   | `environment.name` | A name for the environment, printed in the first lines of the run. |
   | `s3.bucket`, `s3.prefix`, `s3.region` | The tagged bucket, the prefix under which every write goes, and the bucket's region. |
   | `proxy.endpoint_url` | What clients pass as `--endpoint-url`, for example `http://s3.<region>.amazonaws.com`. |
   | `proxy.hosts` | The address of each proxy. The first is the pinned proxy that per-proxy checks use. |

   The suite writes only under `s3://<bucket>/<prefix>-<run time>/`, where `<run time>` is the start time of the run as a Unix timestamp. With `proxy.route` set to `dns`, the endpoint's host name resolves to the proxies. With `http_proxy`, set `proxy.http_proxy_url` to the proxy's listener and the suite sends requests through it. Set `s3.seed_object` to an object of at least 1 MiB that already exists in the bucket outside the run's prefix, because many groups read a copy of it. Every field is described in the example file, and [Configuration](CONFIGURATION.md) describes the proxy fields it refers to.

4. Run the suite.

   ```bash
   bash verify/run.sh --config my-verify.conf
   ```

   The first lines say what the run is about to do and where, for example:

   ```text
   This run creates, overwrites and deletes objects under s3://<bucket>/<prefix>-<run time>/ and must run only against a test environment, never production.
   Hybrid Cache for Amazon S3 verification, environment "<name>", declared a test environment in <configuration file>.
   Proxies: <proxy addresses>. Destructive groups enabled: <kinds or none>. Planned lines: <number>.
   ```

   The run checks the declaration, every field, the bucket tags and each proxy's health before it writes anything. If a check fails, it prints one `REFUSED` line per reason and exits with code 2.

5. Read the `Results:` line at the end of the output.

   ```text
   Results: <passed> passed, <failed> failed, <expected-fail> expected-fail, <not-run> not-run, <apparatus> apparatus (<lines> lines)
   ```

   Before it, a `Leftovers:` line lists any object, version or file the run could not remove. A clean run reports none.
   Just above that line, a `Counters` block shows each proxy's backlog, rejection, reap and lock counters. It has one line for each process the run restarted, named for the group that restarted it, and a last line for the process still running. The block is information, not a verdict, and no `Results:` figure counts it.

The suite deletes what it created before it prints the result, also when you stop it with `Ctrl-C`.

## What each outcome means

Every check prints exactly one line with one of five outcomes.

| Outcome | Meaning | What to do |
|---|---|---|
| `PASS` | The property holds. | Nothing. |
| `FAIL` | The proxy did something other than what the check expects. | Read the line: it states what was observed. Fix the cause and run again. |
| `XFAIL (expected)` | A check you listed with `--expect-fail` failed for the cause you named. | Nothing, until you remove it from the list. |
| `NOT-RUN` | An input the check needs is missing, so it did not run. The line names the input. | Set the input to run the check, or leave it where the deployment does not have the feature. |
| `APPARATUS` | The suite could not read what it needed, such as a metric, a log or a file, so the verdict is unknown. | Fix the access the line names and run again. An unknown verdict is not a pass. |

The exit code is the number of `FAIL` and `APPARATUS` lines, capped at 255, so a run with failed or unknown verdicts fails a script. `NOT-RUN` and `XFAIL` lines do not change it. With `--strict` the exit code also counts `NOT-RUN` lines, and a run that leaves objects, versions or files behind exits with at least 1. A failed restore of `cache_rules.json`, a `cache_rules.json` that differs at the end of the run, and a refused delete outside the run's prefix each also give an exit code of at least 1, with or without `--strict`.

A group prints the same number of lines in every state, so the line count in the `Results:` line equals the `planned lines` figure printed at the start. A group that prints a different number adds an `APPARATUS` line that says so.

## Options, optional inputs and destructive groups

The runner takes these options.

| Option | Effect |
|---|---|
| `--config <file>` | The configuration file. Required, unless `DV_CONFIG_FILE` names it. |
| `--allow-destructive` | Lets the destructive groups listed in `opt_in.destructive` run. |
| `--strict` | Counts `NOT-RUN` lines and leftovers in the exit code. Use it for a release gate where every group must run. |
| `--expect-fail '<check>=<text>'` | Reports a check that does not pass, with a message containing `<text>`, as `XFAIL`. A listed check that passes counts as a failure. |
| `--only <group>` | Runs one group. [The group catalog](../verify/README.md) lists the names. |
| `--layer <directory>` | Adds a directory of extra groups. Also set with `run.layer_dir`. |

Optional inputs turn on the groups that need them. Each group in the catalog names its inputs, and its lines read NOT-RUN until you set them. The main ones are:

- `s3.copy_seed_object`, a 5 GiB object, for the CopyObject group.
- `buckets.sse_c` and `buckets.cold`, extra test buckets, for the SSE-C and cold-start groups. Tag them like the main bucket.
- `origins.*`, an S3-compatible server and the names of two environment variables that hold its credentials, for the groups that use a second origin. The suite never creates or deletes a bucket on it. Set `origins.s3_compatible_ca_bundle` to a PEM file that signs the origin's TLS certificates, and the suite's own direct requests to its TLS endpoints verify against it with `--ca-bundle`; unset, they verify against the system trust store.
- `origins.s3_compatible_skip_tls_verify`, default `false`. Set it to `true` for a test origin with a self-signed certificate and no CA bundle, and the suite's own direct requests to its TLS endpoints skip certificate verification. A CA bundle takes precedence.
- `tls.enabled` and `tls.ca_file` for the TLS proxy listener, whose certificate the client must trust.
- `cache_volume.path`, `logs.access_log_dir`, `logs.app_log_dir` and `proxy_config.file`, the paths on the client of the cache volume, the logs and `config.yaml`.
- `mrap.*`, an existing Multi-Region Access Point over one test bucket.

A destructive group changes something outside the run's prefix. It runs only when its kind is in `opt_in.destructive` and you pass `--allow-destructive`, so a configuration copied from someone else never restarts a proxy unless you also type the flag. Without both, its lines read NOT-RUN and name the missing half.

| Kind | What its groups do | What it needs |
|---|---|---|
| `cache_rules` | Write `cache_rules.json` in the cache volume. The run restores the file that was there. | A writable `cache_volume.path`. See [Cache rules](CONFIGURATION.md#cache-rules). |
| `cache_volume` | Plant, rewrite or remove files on the cache volume, or hold a lock. | A writable `cache_volume.path`. |
| `restart` | Restart a proxy, and change `config.yaml` for a checkpoint and restore it. | `restart.command`, run with `{host}` replaced by the proxy's address. |
| `proxy_state` | Leave state in a proxy's memory that outlives the run. | The cold-start buckets. |

The suite checks the tag of `s3.bucket`, of the `buckets.*` buckets and of the bucket behind a Multi-Region Access Point. Create the bucket on an S3-compatible origin beforehand. The suite writes only under its prefix there and never creates or deletes a bucket.

## Run the suite on a local environment

`verify/local/` runs the suite against containers on your machine, with nothing else to set up. It starts the proxy, built from this checkout with a Dockerfile derived from the one in [Docker deployment](DOCKER.md), and two S3-compatible servers. The servers use the RustFS image `docker.io/rustfs/rustfs:1.0.7`, pinned by digest. RustFS is a separate project with its own licence, and nothing of it is kept in this repository. One server stands in for S3 and the other is the second origin.

1. Choose local test credentials and start the environment. Every port it publishes binds to `127.0.0.1`.

   ```bash
   export LOCAL_S3_ACCESS_KEY=<local test value> LOCAL_S3_SECRET_KEY=<local test value>
   bash verify/local/up.sh
   ```

2. Run the suite with the environment's configuration file. Sign with the same credentials, and leave `AWS_SESSION_TOKEN`, `AWS_PROFILE` and the HTTPS and ALL proxy variables unset.

   ```bash
   export AWS_ACCESS_KEY_ID="$LOCAL_S3_ACCESS_KEY" AWS_SECRET_ACCESS_KEY="$LOCAL_S3_SECRET_KEY"
   bash verify/local/verify.sh --allow-destructive
   ```

3. Stop the environment and remove what it created.

   ```bash
   bash verify/local/down.sh
   ```

The environment has one proxy and no TLS listener, so groups that need several proxies or a TLS listener read NOT-RUN. The configuration file lists the two S3 behaviors RustFS lacks in `s3.origin_lacks`, so the groups that depend on them read NOT-RUN naming them.

## Run the suite against one proxy on a local disk

`verify/profiles/single-proxy-local-disk.conf` is a configuration file for one proxy whose cache is on an instance store, as in [Local NVMe cache fleets](LOCAL_NVME_CACHE.md), in front of Amazon S3. Run the suite on the proxy's own host, as root, so it reads the cache directory, the logs and `config.yaml` where the proxy keeps them and restarts the proxy through systemd.

1. Copy the profile and change every value marked `SET`: the environment name, the bucket, the region (also inside both endpoints), whether the bucket is versioned and the seed object.
2. Check that the proxy matches the profile's header. It expects a top-level `server:` block in `config.yaml`, `cache.write_cache_max_object_size` of 1 GiB and `cache.disk_streaming_threshold` of 256 MiB, as described in [Write cache basic settings](CONFIGURATION.md#write-cache-basic-settings) and [Disk streaming threshold](CONFIGURATION.md#disk-streaming-threshold).
3. Run it.

   ```bash
   bash verify/run.sh --config my-profile.conf --allow-destructive
   ```

Groups that need what one proxy on a local disk does not have read NOT-RUN naming the missing input.

## Troubleshooting

**The run stops with `REFUSED`.** Each line names its check. The declaration must be exactly `yes-this-is-a-test-environment`. A field that is invalid or an unknown key is named with the file. A bucket without the tag, or a denied `GetBucketTagging`, stops the run before any write. A proxy that does not answer `/health` as the proxy does, on the health port, stops it too. With `proxy.route` set to `http_proxy`, the endpoint's host must differ from every proxy address and from the direct endpoint's host, because requests to those hosts bypass the proxy.

**Many lines read `NOT-RUN`.** Each names the field or tool it needs. Read the list in [the group catalog](../verify/README.md) for the groups you want and set those inputs. A line that cannot read the cache volume names `cache_volume.path`, and so does every line of a destructive group that writes it when the path is unset or not writable.

**Lines read `APPARATUS`.** The suite could not read a metric, a log or a file, so it cannot say whether the proxy is right. The line names the source. Check that the monitoring listeners are reachable from the client and that the log and cache paths exist on it.

**A `FAIL` names a cache entry that is missing.** The group wrote through a proxy and found no entry on the cache volume. Check that `cache_volume.path` is the directory the proxies use as `cache_dir`, which [Basic settings](CONFIGURATION.md#basic-settings) describes.

**`Leftovers:` is not empty.** The run lists what it could not remove. Delete those objects and files yourself, because a later run removes only what it created. With `--strict` a leftover gives an exit code of at least 1.

## Next steps

- [The group catalog](../verify/README.md) lists every group, its inputs and what it prints without them.
- [Configuration](CONFIGURATION.md) describes every proxy field the suite reads.
- [Metrics reference](METRICS_REFERENCE.md) describes the `/metrics` fields several groups read.
- [Upgrading](UPGRADING.md) describes the upgrade steps to follow before you run the suite on a new release.

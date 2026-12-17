#!/usr/bin/env bash
# Deployment verification suite for Hybrid Cache for Amazon S3
# Run on the test client after every deploy.
#
# OUTCOMES. Every assertion line has exactly one of five outcomes, each with its
# own counter and line prefix:
#   PASS: ...              pass       the property holds.
#   FAIL: ...              fail       the product is wrong, or a listed red side
#                                     did not fail the way it was listed to.
#   NOT-RUN: ...           notrun     a precondition outside the proxy is unmet
#                                     (deploy, config, client, test-client mount),
#                                     so the group did not run; also every line
#                                     skipped because its parent did not run.
#   APPARATUS: ...         apparatus  the harness could not read what it needed,
#                                     so the product verdict is UNKNOWN.
#   XFAIL (expected): ...  (any non-pass helper, under EXPECT_FAIL)
#                                     a deliberate red side failed as intended.
# A precondition whose unmet state is itself a product outcome (a .meta that
# never appears after a write-through PUT, an entry the proxy did not cache) is a
# FAIL, not a NOT-RUN. A skip never reads as a pass.
#
# EXPECT_FAIL='ID=substring ...' is set by the RUN, never by the script: a
# space-separated list naming the assertion ids a deliberate red side is expected
# to fail, each with a substring of the expected message, for example
# EXPECT_FAIL='T57a=PREDATES'. A listed id whose fail/notrun/apparatus message
# contains its substring prints XFAIL; a listed id whose message lacks it prints
# FAIL saying the expected cause did not appear; a listed id that PASSES prints
# "XPASS (expected to fail)" and counts as FAIL. Message text alone never makes a
# line XFAIL.
#
# RESULTS LINE:
#   Results: P passed, F failed, X expected-fail, N not-run, A apparatus (L lines)
# with L = P+F+X+N+A. The line still begins "P passed, F failed", so greps written
# for the older two-figure form keep matching; F there means FAIL ONLY, not every
# non-pass.
#
# EXIT CODE = F + A, capped at 255. A failed or unknown verdict reds the run;
# NOT-RUN and XFAIL do not. STRICT_PRECONDITIONS=1 adds N, for a release gate that
# needs every family to run.
#
# LINE INVARIANT. A group emits the same number of lines in every state: an unmet
# precondition emits one NOT-RUN (or FAIL/APPARATUS) line per assertion it would
# otherwise have made. Classes partition L; they never add or remove lines.
#
# ORDERING CONSTRAINT — READ BEFORE ADDING OR
# REORDERING A GROUP. Groups run in FIXED, SEQUENTIAL order (T1, T2, T3, ...)
# against ONE long-lived proxy process, and warm state accumulates across the
# whole run: the IP distributor, RAM/disk cache entries, and per-process
# metrics counters are never reset between groups. A group that depends on
# COLD or FIRST-REQUEST state (an unregistered upstream endpoint, an empty
# cache, a metrics counter starting at a known baseline) must therefore either:
#   (a) run early enough that nothing before it could have warmed the state
#       it needs (fragile — anything inserted earlier silently breaks it), or
#   (b) establish and OBSERVE its own cold state directly (see 5.2 below),
#       independent of where it sits in the running order.
# T39 is the canonical example of why this matters: GitHub #15 (a cold-start
# signed-write bug) was invisible to this suite for five months because T1-T8
# are GETs and T9 is the first PUT, so by the time any write group ran the IP
# distributor was already warm from the GETs before it. T39 now closes that
# specific gap by deliberately targeting hosts (eu-west-2/eu-central-1) that
# no other group touches, so its cold-state precondition holds regardless of
# where it sits in the file. A new group with the same class of dependency
# should follow the same pattern — pick untouched hosts/keys, or an explicit
# reset — rather than assuming "runs before group N" is a stable invariant.
#
# Covers:
#   T1  - GET cache miss → hit (correctness + speedup)
#   T2  - HEAD request
#   T3  - Range request
#   T4  - If-None-Match → 304 (ETag list parsing, single entry)
#   T5  - If-Match → 200 (matching ETag)
#   T6  - If-Match → 412 (wrong ETag)
#   T7  - If-Match with comma-separated ETag list → 200 (list parsing)
#   T8  - If-None-Match with comma-separated list → 304 (list parsing)
#   T9  - PUT/GET round-trip (small)
#   T10 - Large single-part PUT (256 MiB, above old 128 MiB limit)
#   T11 - Multipart upload, three legs. Explicit API at 2 parts (T11/T11b), then
#         write-through caching at 10 concurrent 5 MiB parts (T11c-T11h), then the
#         part-scoped-HEAD three-way control (T11i-T11n).
#         The second leg exists because part count alone never caught the caching
#         failure — S3 assembles the object correctly regardless, so a byte-exact
#         GET proves nothing about whether the proxy cached anything. T11e is that
#         assertion; T11f catches the subset-sum truncation signature.
#         The third leg covers a silent data-truncation defect present from v0.5.0
#         to 2.5.0: one HEAD ?partNumber=N poisoned the whole-object cache entry,
#         after which every read returned one part's bytes with HTTP 200. ORDER IS
#         THE EXPERIMENT — the part-scoped HEAD must be the FIRST HEAD for its key,
#         so each of the three modes gets its own key. T11c's
#         `head-object --part-number 1` MUST STAY: that call is what surfaced the
#         defect, and removing it makes the group blind to a regression.
#   T12 - DELETE invalidates cache
#   T13 - Presigned URL GET
#   T14 - SSE-C bypass over a TLS upstream (the buckets.sse_c bucket, a
#         bucket that accepts SSE-C, no override): SSE-C PUT, keyed GET
#         byte-exact, keyless GET refused with no cache entry.
#         T14_BUCKET=an SSE-C-blocking bucket (SSE-C blocked) is its red side.
#   T15 - Virtual-hosted addressing (bucket.s3.region.amazonaws.com)
#   T16 - Content-Type preserved from S3 response on PUT→GET
#   T17 - Concurrent GETs for same key (download coordinator)
#   T18 - Partial cache + range merge (warm partial, then full-object GET)
#   T19 - A just-written object reads back byte-exact on a repeat GET. No restart: the client cannot tell which proxy it reached, so
#         restarting one is T46's and T81's job; the group was titled "cache survives SIGTERM" until 3.0.7 and never restarted anything.
#   T20 - Config loads correctly (version string, no startup errors)
#   T21 - cache_rules.json glob matching changes live caching behavior
#         (rule loaded → matched on full {bucket}/{key} → resolved setting honored)
#         Uses deterministic storage-based validation (no timing assertions):
#         read_cache_enabled:false (no .meta in cache + eager invalidation deletes
#         .meta/.bin), get_ttl:0 revalidation (proxy serves updated S3 content),
#         head_ttl:0 revalidation (proxy returns updated ContentLength), and a
#         control key proving glob matching targets only the matched prefix
#         (.meta present in cache)
#   T22 - S3-over-HTTP plaintext upstream override:
#         overrides s3.<region>.amazonaws.com:80 → Plaintext so the proxy reaches
#         REAL S3 over cleartext HTTP on :80 instead of verified TLS on :443.
#         Asserts a PUT/GET round-trip succeeds (valid SigV4 over HTTP) and that
#         the object is cached (second GET served from cache). Additive: does NOT
#         modify T1–T21, which remain the no-regression guard.
#   T23 - Self-signed HTTPS upstream override:
#         against an S3-compatible origin presenting a self-signed cert, asserts the
#         differential — validate_tls:false (:9443) accepts the cert (PUT/GET
#         round-trip succeeds), validate_tls:true (:9444) rejects the SAME cert
#         with a non-retryable 400 UpstreamTLSValidationFailed (no downgrade).
#   T24 - Plaintext S3-compatible upstream override (scheme:http on :9000): backs the
#         documented GETTING_STARTED local-dev recipe — a signed PUT/GET
#         round-trip over plaintext HTTP succeeds (valid SigV4 over HTTP).
#   T25 - Large-object streaming, bounded memory: pushes a 512 MiB object (2× T10) through a single-part PUT and
#         asserts a correct round-trip on the streamed write path. The headline
#         property is BOUNDED MEMORY — the streamed PUT forwards/tees the body
#         incrementally, so proxy RSS is O(per-connection buffer), independent of
#         object size. Asserted deterministically via byte-exact round-trip (no
#         timing, no RSS probe — see the T25 banner for why a client-side RSS
#         assertion isn't feasible against the load-balanced fleet).
#   T26 - Oversize .meta runtime isolation:
#         plants a 5 MiB oversize .meta on EFS for a cached key, issues a burst
#         of GETs, asserts no request exceeds 10s (well under 60s client timeout)
#         and the proxy serves correct bytes (healed via S3).
#   T27 - Corrupt .meta self-heal: plants a
#         corrupt (unparseable) .meta, GETs twice, asserts second GET is a cache
#         hit with the .meta file overwritten as valid NewCacheMetadata.
#   T28 - Legacy inline-body .meta heal: plants
#         a legacy CacheEntry .meta (body array, is_put_cached), GETs, asserts
#         healed to NewCacheMetadata format.
#   T29 - Upstream idle timeout config validation:
#         verifies all proxies healthy with the timeout config deployed and a
#         normal cached GET is not false-aborted by the watchdog.
#   T30 - CRT conditional ranged-GET populates cache: the AWS CLI CRT client stamps If-Match on every ranged GET of a
#         multipart download; before v2.2.0 conditional requests took a non-caching
#         forward, so CRT large-object downloads never cached (.meta "ranges": [],
#         zero .bin). Uploads a 64 MiB object DIRECT to S3 (bypassing the proxy so
#         write-through can't pre-cache), then does ONE proxied CRT ranged GET and
#         asserts the single pass populated the cache: byte-exact round-trip (T30a),
#         .bin range file present (T30b), .meta ranges array non-empty (T30c), and a
#         re-read through the warm cache is byte-exact (T30d — cached-data integrity:
#         proves the cached copy serves correct bytes, not just the populating pass).
#   T31 - Mode B If-Match cache-hit: writes a
#         16 MiB object DIRECT to S3, warms via proxied GET (no If-Match), enables
#         evaluate_conditions_from_cache:true for the key via cache_rules.json, then
#         issues an If-Match:<cached-etag> GET and asserts: (T31a) byte-exact response
#         served from cache; (T31b) the .bin mtime unchanged (no S3 re-fetch — Mode B
#         served from cache, not re-cached from S3). Requires CACHE_DIR writable on
#         the test instance (same as T21).
#   T32 - Per-bucket traffic metrics: drives a PUT through the
#         proxy to a known bucket, then asserts the per-bucket metric is observable
#         via the /metrics JSON endpoint (T32a: bucket_traffic section present,
#         T32b: test bucket entry present) and the /api/bucket-traffic dashboard
#         endpoint (T32c: bucket_traffic field returned).
#   T35 - Content-aware compression denylist enforced on writes:
#         the built-in denylist now
#         actually skips the LZ4 compressor for already-compressed extensions
#         (was previously always-compress regardless of extension), and every
#         write (compressed or not) is stored as a real, checksummed LZ4 frame.
#         Discriminator: read each range's compressed_size vs uncompressed_size
#         in the .meta ranges[] array — store-mode frames have ratio ≈ 1.0 (frame
#         envelope overhead only), real LZ4 compression of highly-repetitive text
#         drives ratio well below 1.0. Requires CACHE_DIR readable (same as
#         T21/T26-28). Covers both the single-part PUT path (T35a/b) and the
#         multipart path (T35c/d, parts ≥ 8 MiB so CRT/multipart applies
#         effective_compression per-part same as cache.rs:2657), plus the
#         rules-win override forcing compression of a denylisted extension
#         (T35e).
#   T36 - Page-aligned range caching: enables
#         page_widening for a test prefix via cache_rules.json. T36a/b/e-h
#         use t36_curl, a presigned URL over curl pinned to one proxy, to test
#         the unsigned-Range widening branch: a footer-style suffix read and
#         a mid-object small read populate a Page .bin, and their responses
#         and targeted sub-page re-reads are byte-exact. signed-Range is the
#         common path for AWS CLI and SDK clients; unsigned-Range from a
#         presigned URL or raw HTTP client is the exception. T36o-q use the
#         AWS CLI to cover the signed-Range exclusion itself: exact bytes,
#         skipped_signed_range metric increment, and no Page-sized cache
#         extent. The earlier CLI-only T36a/b tests fell through to the
#         unwidened path on every call, producing false positives against an
#         unwidened 4 KiB fragment. The
#         "no re-fetch" property itself (a `page_cache.page_hits` counter
#         delta on the repeat read) is NOT asserted — a live investigation
#         found the footer (suffix-range) and mid-object (absolute-range)
#         widened fetches cache through two different code paths
#         (`handle_widened_suffix_response` vs `serve_widened_pages`) with an
#         apparent RAM/disk-promotion inconsistency between them, producing a
#         genuine (not test-flake) non-deterministic miss on the counter;
#         fixing that is a follow-up src/ investigation, out of this spec's
#         scope. Also extends the T4-T8 conditional-request coverage with
#         page mode enabled for the same prefix: If-Range fresh/stale,
#         If-Match pass/fail, If-None-Match match/mismatch, each with a small
#         Range, asserting correct client status/bytes against real S3
#         (T36i-n). Requires CACHE_DIR writable on the test instance (same as
#         T21/T31/T35).
#   T37 - TLS proxy listener, encrypted client hop WITH caching (tls_proxy_port
#         3129): the configuration docs/GETTING_STARTED.md and
#         docs/AWS_DEPLOYMENT.md now recommend (LB TCP-passthrough or
#         re-encrypt to :3129) had NO fleet coverage before this group. Asserts
#         the listener completes a TLS handshake and presents a cert (T37a),
#         then that a PUT/GET round-trip through HTTP_PROXY=https://…:3129 is
#         byte-exact (T37b/c) and actually CACHED (T37d — .meta present, the
#         assertion that distinguishes :3129 from the :443 passthrough), that a
#         Range read works through the decrypted pipeline (T37e), and that an
#         upload made direct to S3, bypassing the proxy, leaves no cache entry
#         (T37f).
#         Requires the fleet config to carry server.tls (startup field, like
#         T22's upstream_overrides) and CACHE_DIR readable. See the T37 banner.
#   T42 - Presigned PUT and POST object upload: compares direct-S3 and proxied
#         statuses; verifies presigned PUT read-back plus write-through caching,
#         and POST object read-back directly from S3 plus its required absence
#         from the write-through cache.
#   T43 - Upload memory independence: a large presigned PUT must not raise live
#         inflight_memory.reserved_bytes (sampled during the upload;
#         the peak is echoed only), because the unsigned write path
#         streams instead of buffering the body. Needs a configured ledger
#         ceiling (a startup field) and fails loudly naming it otherwise.
#   T44 - Mountpoint for Amazon S3 (pinned client): the FUSE filesystem path,
#         which nothing else here covers — every other group drives the AWS CLI
#         or curl, so Mountpoint's readdir sequence, CRT range reads and
#         on-close upload had no fleet coverage. Scoped to mount (T44b), ls
#         (T44c), cp FROM the mount (T44d), the proxy caching that read (T44e),
#         and cp INTO the mount verified by a direct-S3 read-back (T44f).
#         Requires mount-s3 pre-installed at MP_PINNED_VERSION; a missing or drifted client
#         FAILS (T44a) rather than skipping. Throughput is deliberately out of
#         scope.
#   T45 - Gap repair under in-flight memory pressure: when cached extents no
#         longer cover a requested range, the merge degrades to a complete
#         upstream refetch, and a ledger refusal of that refetch must be a
#         TRANSIENT shed. It was permanent until 2.5.0, because the repair took
#         a second reservation for bytes the request's own buffered-serve
#         reservation already covered. Splits this concern out of T40g, which
#         reached the repair path only by accident of consolidation timing: the
#         hole here is built deliberately, as three adjacent warmed extents with
#         the middle one's .bin removed while its .meta entry stays — metadata
#         must keep claiming coverage or the request is not a cache hit and never
#         reaches the repair at all. Needs a configured ledger ceiling and a
#         writable CACHE_DIR (for the .bin removal and for a cache_rules.json
#         rule that keeps the extent out of RAM); fails loudly naming either.
#         Every leg is within the 8 MiB buffered-serve bound (a 7.5 MiB
#         request over three 2.5 MiB extents) and the ceiling is occupied by
#         concurrent 7.5 MiB holders; T45f retries with N-1 holders live, where
#         only a double count exceeds the ceiling.
#   T39 - Cold-start signed write, unregistered host (GitHub #15, fixed 2.4.2):
#         the signed-write path read the per-host IP distributor but nothing on
#         that path populated it, so the first signed write to a host 502'd until
#         a GET had seeded it. Drives a single-part PUT against eu-west-2 (T39a-c)
#         and a multipart upload against eu-central-1 (T39d/T39e) — two hosts no
#         other group touches, so each is genuinely cold without restarting the
#         proxy. Deliberately NOT $BUCKET: the fleet's
#         `s3.<region>.amazonaws.com:80` upstream override sends every <region>
#         request down a different, non-buggy arm, making the bug unreproducible
#         on the suite's normal endpoint — a second reason it survived five
#         months, alongside T1-T8-before-T9 ordering. T39b asserts the proxy's
#         registered-endpoint count INCREASES across the write (a direct read of
#         ip_distributors via /health), so cold state is observed rather than
#         assumed and a warm re-run cannot pass vacuously. See the T39 banner for
#         the full rationale before changing anything here.
#   T47 - Rust S3 Transfer Manager (aws-sdk-s3-transfer-manager): a NON-CRT
#         parallel ranged-GET client, which is a client family nothing else here
#         covers. Every other range-splitting client in this suite is the CRT
#         (aws s3 cp in T30, Mountpoint in T44); the non-CRT clients (aws s3api,
#         curl) issue one request at a time and never split a transfer. This
#         library is pure Rust — aws-sdk-s3 over hyper + rustls, hickory for DNS,
#         no CRT — and it stamps If-Match on every ranged chunk GET exactly as
#         CRT does, so it drives the Mode B evaluate_conditions_from_cache path
#         (the path that cached NOTHING before 2.2.0) from an independent
#         implementation. T47d is load-bearing: it reads the proxy's own access
#         log to prove the transfer really was split into ranged requests, so a
#         pass cannot come from a single full-object GET that would duplicate T1.
#         Requires tm-cp pre-built on the client. UNLIKE T44,
#         the version is TRACKED rather than pinned (the installer pulls latest
#         and records it, T47a reports it, and a non-asserting advisory flags
#         crates.io drift) because upstream is a developer preview — see the
#         banners in both files for why that is right here and wrong for T44.
#   T48 - Part-scoped GET (?partNumber=N) must not poison the whole-object cache
#         entry: the GET-side analogue of T11i-T11n, which covers part-scoped
#         HEAD and found a silent truncation live from v0.5.0 to 2.5.0. Worth
#         asking of GET because part-scoped GET is on a real client's default
#         path — the Rust transfer manager re-issues discovery as
#         GET ?partNumber=1 to learn the stored part size when validating a
#         multipart object, and the Java/PHP transfer managers expose the same
#         thing as a part-based download mode. ORDER IS THE EXPERIMENT: the
#         part-scoped GET must be the FIRST request for its key, so the fixture is
#         seeded direct to S3 rather than through the proxy (a write-through
#         upload would pre-create the clean entry this group must not have).
#         T48e is a control key that never receives a part-scoped request, so a
#         T48d failure is attributable to the part-scoped GET rather than to
#         multipart reads generally. New coverage with no known defect.
#   T49 - T10/T25 cache-presence assertions: T10 (256 MiB) and T25 (512 MiB) assert byte-exactness only,
#         which proves S3 returned the right bytes but says nothing about
#         whether either upload was write-through cached. Before this group,
#         T42c was the only assertion in the whole suite that checked for a
#         cache entry after an upload — a caching regression on the two largest
#         single-part paths could exist for months with the suite green
#         throughout, which is exactly the failure mode that motivated this
#         spec. Reuses the SAME keys T10/T25 already wrote; no new upload.
#         Polls up to 20s for .meta to appear, mirroring T44e, since journal
#         writes are not synchronous with the PUT response. Requires
#         CACHE_DIR readable (same as T21/T42c/T45).
#         T50c asserts inflight_bytes, the figure admission actually gates on.
#         T50a/T50b read resident_bytes, which is size state on the shared
#         volume and NOT what try_cas_reserve compares. The two normally agree
#         (warm startup seeds one from the other), so they were treated as
#         interchangeable when this group was written; a half-recovered fleet
#         separates them and makes T50a/T50b pass while every PUT is refused.
#         See the T50c comment block for the observed numbers.
#
#   T50 - staging bound assertion: reads write_cache.resident_bytes and
#         write_cache.staging_bound_bytes from ONE pinned proxy's /metrics and
#         asserts resident bytes does not exceed the staging bound, cross-
#         checking the derived comparison against the write_cache.over_bound
#         field the code already computes. THIS IS EXPECTED TO FAIL on a fleet
#         with the write-cache accounting bug present — that is
#         the point: it is the red side this group exists to capture, and it is
#         written to stay correct (not weakened) once the accounting fix
#         lands. Pinned to one proxy (T40_PROXY, default P1) per
#         the T36 counter-read trap.
#   T51 - Graduation fleet assertion:
#         nothing else in this suite asserts that the write-cache staging tier
#         DRAINS. Seeds a key K direct to S3 (proving no proxy-cached entry
#         could pre-exist for it), then PUTs K through the proxy with
#         different bytes — the write-through PUT that actually creates the
#         staged, is_write_cached:true entry. Asserts staged_entries and the
#         .meta both reflect the new staged entry (T51a-c), that ONE GET of K
#         through the proxy returns the PUT's bytes byte-exact (T51d), and
#         that the GET graduates the entry: graduations_total increases,
#         is_write_cached clears, resident_bytes falls by roughly the
#         compressed size, and cache.total_cache_size does NOT move (T51e-h).
#         The last pair is "the assertion with teeth" — the exact
#         unchanged-OK/unchanged-BROKEN row of the leak cases — and
#         T51e/T51g are EXPECTED TO FAIL against the pre-fix fleet (T51e's
#         graduations_total metric does not exist until the fix adds it, so it reads UNREADABLE here by design; T51g fails because
#         resident_bytes is never decremented on graduation, the leak this
#         group exists to catch). Direct-to-S3 seeding avoids the T30/T44
#         pre-existing-entry trap; every request and every /metrics read is
#         pinned to ONE proxy (T40_PROXY, default P1) per the T36
#         counter-read trap. Requires CACHE_DIR readable and /metrics
#         reachable on the pinned proxy.
#         THE GRADUATING GET is `aws s3api get-object`, NOT `aws s3 cp`. `aws s3 cp`
#         is the CRT client and signs if-match, which Mode A forwards to S3, so it can
#         never reach graduation and would report T51e-T51h as a defect that is a
#         client mismatch. T51i reads x-cache off T51d's OWN request, and T51j asserts
#         the CRT exclusion two-sided. See the group's third correction block.
#         T51h reads cache.read_cache_size, the non-staged on-disk remainder, which is
#         the figure the "nothing was fetched or written" claim is about. T51k asserts
#         that the change in total_cache_size equals the changes in its two disjoint disk
#         components, read and write_cache, within each scrape and across the GET.
#         T51g (the staged object's resident bytes fall after its first read) is the
#         leak check for write-cache accounting.
#         T51l exists because T51k CANNOT see the in-progress-part term at all: `P` enters
#         total_cache_size and write_cache_size by the same amount, so T51k's identity
#         holds whether P is wired in or silently zero. T51k must never gain an "upload
#         in flight" arm; that would be the tell that the derivation was implemented
#         wrongly. T51l builds a window containing exactly one part finalize and no
#         completion (explicit MPU API, no complete, then abort) and selects its shape
#         from write_cache.staged_authority_epoch, which is read, not a precondition.
#         Epoch 0 (before the fold is authoritative): d_in_progress!=0 with d_write_cache, d_total and d_read all
#         0. Epoch 1 (current shape): each scrape is judged on its
#         own against get_cache_size_stats's `total_size.checked_sub(R)` match. A scrape
#         with write <= total is the Some arm, where read + write == total is exact, so a
#         miss is TORN (PRODUCT). A scrape with write > total is the None arm, which
#         publishes a held read_cache_size for up to 87,300 s; it is judged on the
#         credit alone (HELD when d_total == d_in_progress, a PASS that says the read
#         tier was not judged; EXCESS otherwise, NOT-RUN). Otherwise CLEAN
#         (d_total == d_in_progress, d_read == 0) passes, two MISS windows fail as
#         PRODUCT (P not credited), and anything else is APPARATUS. The verdict order
#         and the one re-take are in the group's WINDOW AND VERDICT banner. A pre-I5
#         build publishes neither metric, so the group reports a METRICS failure.
#         T51k applies the same per-scrape split to its own two scrapes: an
#         EXCESS scrape makes its identity line NOT-RUN, because the held read breaks
#         d_total == d_read + d_write_cache by design. See T51k's own block.
#   T54 - An expired-but-present entry is REVALIDATED, not re-downloaded
#         (GitHub issue #17). Stored expiry used
#         to empty the range lookup, and both mainline GET handlers guard their
#         live-TTL check on a non-empty overlap, so the conditional request,
#         ttl_revalidations_total, the 304 handling and the cached serve were all
#         unreachable once get_ttl elapsed — every sequential re-read became a full
#         body transfer plus a cache rewrite while the cached bytes sat unread.
#         Reaches that state the way a customer does rather than by editing a
#         .meta: a write-through PUT lands under put_ttl, and the first GET's
#         write-cache GRADUATION re-anchors expires_at to the rule-aware get_ttl
#         (0s here), leaving the entry stored-expired with its data intact.
#         CARRIES ITS OWN CONTROL, which is what makes a T54d failure attributable:
#         GET #1 is stored-FRESH + live-expired and must revalidate (T54c), GET #2
#         is stored-EXPIRED + live-expired and must also revalidate (T54d). Same
#         key, same proxy, seconds apart, only stored expiry differing — so T54c
#         passing while T54d fails localises the defect to the stored-expiry gate
#         rather than to revalidation in general. T54a/T54b read candidate-available
#         and stored-expired off shared storage, so the group cannot pass vacuously.
#         Pins with `aws s3api` (botocore, honours HTTP_PROXY) NOT `aws s3 cp` (CRT
#         on this host, unverified), and also sums the per-instance counter across
#         all three proxies so "did it happen at all" does not rest on pinning.
#         NOT covered by T21: its get_ttl:"0s" rule tests the CHANGED object, which
#         a full miss satisfies (the defect's own trap). T54 is the unchanged case.
#         WHICH ASSERTIONS ARE DISCRIMINATORS, measured against a pre-fix 2.7.0
#         fleet: T54a, T54b, T54c,
#         T54e and T54f ALL PASSED there and only T54d failed. So T54d is the
#         discriminator and the rest are preconditions or support.
#         T54f in particular does NOT discriminate, and the reason is worth keeping:
#         it compares the mtime of a range file captured BEFORE the re-read, and a
#         full miss may cache the refetched bytes as a NEW .bin under a different
#         name rather than rewriting that one — leaving the old file's mtime intact.
#         An unchanged mtime therefore does not by itself prove a cache serve. It is
#         kept because it must hold after the fix too, but do not read a T54f pass as
#         evidence the bytes came from cache; T54d is what says that. Strengthening
#         it to a before/after comparison of the whole (path, mtime) SET would make
#         it a real discriminator and is the obvious next improvement — it was not
#         done here because its red side would then be unproven, and an assertion
#         whose red side has never been seen is decoration.
#   T55 - get_ttl:"0s" forbids the Mode B If-Match LOCAL SERVE on a
#         promoted-before-tightened entry (shipped 2.8.8, first fleet coverage 2.8.9). A GET
#         carrying only If-Match was answered from the cache's OWN stored ETag —
#         a self-comparison that establishes nothing about the origin and, for a
#         key an operator set to always-revalidate, is a read S3 never authorized.
#         FIXTURE ORDER IS THE EXPERIMENT, and a cold cache CANNOT fail: an entry
#         written while get_ttl:"0s" resolves is stored-expired, and 2.8.4 already
#         forwards those. The exposed state needs the tighten-AFTER-caching
#         sequence — warm under the fleet's generous default, then hot-reload the
#         rule to "0s" — which leaves a Stored_FRESH entry whose LIVE get_ttl is
#         zero. T55b observes that state off shared storage rather than assuming
#         it, so a run that cannot reach it fails naming the cause.
#         BYTES CANNOT DISCRIMINATE. The object is unchanged, so a local serve and
#         an S3 forward return identical bytes; T55h is sanity, not evidence.
#         TWO DISCRIMINATORS, DIFFERENT MECHANISMS. T55d reads x-cache off the
#         subject request's own --debug log (the same `served_from_cache` predicate
#         the proxy derives its hit/miss counters from). T55e reads the pinned
#         proxy's per-rule /api/bucket-stats counters: the subject rule's
#         get_miss_count must rise by exactly 1 (recorded on the forward path before
#         S3 is called) with get_hit_count flat; T55g wants the control's hit +1,
#         miss flat. (Comparing the range files' (path, mtime) set would not work, because
#         a same-ETag refill no longer rewrites them; see the group banner.)
#         THE CONTROL IS ALSO THE PARSER'S RED SIDE. T55d asserts an ABSENT header,
#         and absence is what an unreadable log also looks like. T55f asserts the
#         control key's x-cache IS "HIT" through the identical parser in the same
#         run, so a broken parser fails both rather than silently passing T55d.
#         T55f/T55g are equally the guard on the fix's WIDTH: the rule is
#         `get_ttl == 0`, NOT "live-expired forwards", and widening it would delete
#         the warm CRT / transfer-manager local serve the setting exists for.
#   T56 - A write-cached object must not be served without Last-Modified
#         (GitHub issue #19, reported by James Connor
#         @megakid; shipped on the hotfix line as public 2.8.2, forward-ported
#         here). S3's PutObject and CompleteMultipartUpload responses carry no
#         Last-Modified, so the write-through cache stored an empty one, and the
#         first GET was a cache HIT that never reached S3 — so nothing ever learned
#         the field and every later GET/HEAD of a written object omitted it. Covers
#         both upload shapes: T56a-T56c single-part PutObject, T56d-T56f multipart
#         (T56f also asserts the part count, so it cannot pass against a
#         single-part object). T56g constructs the residual-hole state on
#         shared storage and T56h is the HEAD arm gated on it.
#         RED SIDE: against the fleet at public 2.8.1 (before the fix) the group is RED;
#         against public 2.8.2 it passes.
#   T58 - Cross-instance overwrite on a warm proxy: one response must describe ONE
#         object version. Proxy P1 holds the object's metadata in its per-instance
#         metadata cache; proxy P2 overwrites the key with a SAME-LENGTH body,
#         rewriting the shared .meta. Nothing tells P1, so for up to
#         metadata_cache.refresh_interval its copy names the old version; the range
#         read re-reads the shared .meta and refuses an extent listed under another
#         version, so P1 must answer version B whole. T58d asserts the measured GET
#         was a fresh metadata-cache hit, so T58e judges the re-read and not a stale
#         refresh. P1 runs a 60 s refresh_interval through a checkpoint (the shared
#         config restored at once, P1 restarted on it after the arms; T58g reads that
#         restart), so the window does not rest on the 5 s default. Red side: a P1
#         that answers version B's bytes under version A's ETag reads T58e FAIL
#         DEFECT REPRODUCED, and the same bytes with no ETag the no-validator
#         variant. 3.0.8 and 3.1.0 both carry the re-read, so neither reads red.
#         7 lines; runs after T85, before T88 (its restarts zero P1's counters).
#   T87 - A write-cached object's first GET debits cache_size.write_cache_size by the
#         object's staged bytes S (read from its .meta) within four consolidation
#         intervals plus 30 s, and by no more than S + S/4 over the next two
#         consolidation intervals (a double debit fails). Red on 3.0.8 at staged_authority_epoch 1 (graduation debits
#         nothing there); green on 3.1.0. A validation install or a counter that
#         moves with no request in flight reads APPARATUS. 1 line; after T51.
#   T60 - Write-cache setup abandonment is READABLE, and a small PUT does not trip
#         it. write_cache.setup_abandoned_total_put is wired into eighteen other
#         groups as an apparatus discriminator, but no group read it, echoed it or
#         asserted anything about it, so fleet-wide setup abandonment was visible
#         only as somebody else's missing .meta. T60a echoes the figure per proxy,
#         T60b asserts a 4 MiB pinned PUT is write-through cached, T60c asserts the
#         pinned counter did not move — and a MOVED counter is reported as an
#         APPARATUS reading naming the cache volume, never as a product failure.
#   T64 - Orphan reclamation: the rotation is always on, on every proxy: there is no
#         enable and no config edit. A seeded ranges/ root
#         holding three orphans and one journal-present look-alike (a peer-journal Add) is
#         visited; the orphans are reclaimed (T64a), the look-alike survives byte-exact
#         (T64b), journal_present and confirmed_absent are both reported (T64c),
#         bytes_reclaimed summed over the fleet moves by exactly the orphans' bytes (T64d),
#         and every proxy still publishes orphan_reclaim.enabled=true (T64e); a young
#         unlisted file survives the age guard (T64f). 6 lines in
#         every state.
#   T68 - Wrong-bytes serve paths (fixes a client can observe). Arm 1: a versioned
#         no-cache GET must not fill the unversioned key (T68a precondition, T68b control,
#         T68c versioned response, T68d plain GET returns the CURRENT version). Arm 2: a
#         cold-key bytes=500- must not be stored as the whole object (T68e precondition,
#         T68f response, T68g secondary no-.meta observation, T68h a later bytes=0-99 is
#         the true prefix, T68i control that ranges are cached). 9 lines in every state;
#         placed after T65 and before T46. Needs bucket versioning Enabled for arm 1.
#   T69 - One client's uncovered Host header must not make another client's correct request
#         fail. Pinned to P1 in eu-west-2: a made-up multi-label hostname
#         is registered by hand, then 32 signed virtual-hosted GETs of a real bucket must all
#         be 200 and byte-exact (T69d). T69a precondition, T69b virtual-hosted control in
#         eu-central-1, T69c the poisoning name is registered, T69e the victim used the IP
#         path against a shared address set. 5 lines in every state; after T68, before T46.
#   T70 - Write ordering across proxies. P2 writes, P3
#         and P1 read: a signed overwrite (T70b), a DeleteObjects (T70c) and a form POST
#         (T70d) are seen by both readers within 10 s; six spellings of one key share one
#         entry (T70e) and a write under one spelling replaces all six (T70f); T70a controls
#         (an object overwritten and one deleted DIRECT to S3 still read stale).
#         7 lines in every state (T70a-T70f, and T70j: no cache entry remains after DELETEs through the proxy); after
#         T69, before T46. Arm (e), T70g-T70i, is a private layer group: it holds the key's internal
#         metadata slot lock over NFS, and restarts P2, never P1.
#   T75 - A staging eviction pass on the fleet. Unread 8 MiB write-through PUTs across all three proxies take the
#         staged figure over the trigger (95 percent of the 10 GiB write-cache bound); one pass must run (T75b), free
#         the band and no more (T75c), bring the figure back (T75d), record how long global_eviction.lock was held
#         against eviction_lock_timeout (T75e) and not repeat (T75f). 6 lines in every state; after T74, before T46.
#   T76 - A held {instance}.pending.lock on P1 (flock from this host over NFS): the staged figure goes unknown and
#         nothing is evicted by size (T76b-T76d), everything returns to normal on release (T76e, T76f), and a hold across
#         a pass's re-fold must not make the next pass evict the same band again (T76g, T76h; T76d is not exercised on the fleet).
#         8 lines in every state; after T75, before T46.
#   T82 - An object overwritten DIRECT to S3 while part of its old version is cached: a plain GET gets 200 and the new
#         version whole (grown, shrunk, same length), presigned Ranges are answered against the new length (end past the
#         old length, open-ended, suffix, and a crossing range on a write-through entry), and a signed --range control.
#         8 lines in every state; after T81, before T46.
#   T83 - Real clients: five fillers (Java 2.x sync Apache whole and partNumber, Java 2.x async Netty whole, boto3
#         partNumber with checksum mode, presigned curl) by ten readers (Java 2.x Apache, URLConnection and Netty,
#         boto3, CLI s3api, s3 cp classic and CRT, presigned curl, Go v2, Mountpoint), each over whole, range,
#         suffix, bytes=N-, partNumber and HEAD on a 1 KiB and a 24 MiB 3-part object, bodies compared by sha256.
#         50 lines (one per pair) in every state; drivers installed on the test client. The Java 1.x
#         reader is no longer used.
#   T84 - A CopyObject that S3 holds past botocore's 60 s read timeout completes through the pinned proxy (3.0.8).
#         2 lines.
#   T86 - The mainline revalidation's outcome counters: one answered 304, one that returns new data (3.0.8). 2 lines.
#   T85 - The listener connection cap, the header-read timeout and a held CONNECT tunnel on the pinned proxy, through a
#         checkpoint (P1 restarted with small values, the shared config restored at once, P1 restarted again at the end;
#         3.0.8). 5 lines.
#   T88 - A Multi-Region Access Point request is cached like a request to any other S3 hostname: hits on the bucket's
#         regional name and through the MRAP, a range hit, revalidation under a get_ttl "0s" rule signed with SigV4 and
#         SigV4A, a broken SigV4A signature answered 403, and a SigV4A aws-chunked PUT read back as a hit. Needs the
#         optional [mrap] section (an MRAP the operator made beforehand) with mrap.alias and mrap.account_id, since the
#         direct probe names the MRAP by its ARN; NOT-RUN without either. 7 lines; kind cache_rules;
#         the last group before T46.
#   T46 - Access log retention is a property of the DIRECTORY, not of whether this
#         instance is writing. Retention used to be gated on access_log_enabled, so
#         a deployment that disabled access logging kept every old file forever
#         while the configured retention was silently ignored; the sweep was also
#         scoped to the local hostname, so an orphaned file from a decommissioned
#         instance was never reaped by anyone. T46a asserts the
#         access_log_enabled: true precondition (PERMANENT fleet config, not
#         checkpoint state to revert). T46b/T46c are new coverage of existing
#         behaviour with no defect to reproduce. T46d/T46e are the two-sided pair.
#         RUNS LAST, and must stay last: its proxy restart consumes T39b's
#         single-use cold state, so any group after it loses that assertion.

set -uo pipefail
# ── split-suite prologue (split.py): where the tree is, and the private layer ─────
# DV_ROOT, given or derived, is canonicalised (cd, then pwd: no trailing /, no //, no . or .. component), so every path
# built from it is spelt one way. The kind table below is keyed on those paths and refuses a group it cannot find.
DV_ROOT="$(CDPATH= cd -- "${DV_ROOT:-$(dirname "${BASH_SOURCE[0]}")}" 2>/dev/null && pwd)" \
    || { echo "run.sh: DV_ROOT ${DV_ROOT:-} is not a directory"; exit 2; }
DV_API_VERSION=1
DV_LAYER_DIR="${DV_LAYER_DIR:-}"
DV_LIBS_LOADED=""
# Arguments. The environment variables the monolith read keep their meaning (STRICT_PRECONDITIONS, EXPECT_FAIL,
# DV_ONLY_GROUP, RUN_DEMAND_FILL and the per-group ones); --strict, --expect-fail and --only set the same variable
# and win over it. The configuration file is --config FILE, or DV_CONFIG_FILE when the flag is absent.
DV_CONFIG="${DV_CONFIG_FILE:-}"
DV_ALLOW_DESTRUCTIVE=0
DV_USAGE="usage: run.sh --config FILE [--layer DIR] [--allow-destructive] [--strict] [--expect-fail 'ID=substring ...'] [--only ID]"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --layer) DV_LAYER_DIR="${2:-}"; shift 2 || { echo "--layer needs a directory"; exit 2; } ;;
        --config) DV_CONFIG="${2:-}"; shift 2 || { echo "--config needs a file"; exit 2; } ;;
        --allow-destructive) DV_ALLOW_DESTRUCTIVE=1; shift ;;
        --strict) STRICT_PRECONDITIONS=1; shift ;;
        --expect-fail) EXPECT_FAIL="${2:-}"; shift 2 || { echo "--expect-fail needs a value"; exit 2; } ;;
        --only) DV_ONLY_GROUP="${2:-}"; shift 2 || { echo "--only needs a group ID"; exit 2; } ;;
        *) echo "unknown argument: $1 (${DV_USAGE})"; exit 2 ;;
    esac
done
# ── the banner's first line, printed before the configuration is validated, then refusal checks 1 and 2 ──
# Checks 1 and 2 are local and come before any network call; config.py
# validates the file, and its output, shell-quoted DV_* assignments, is the only thing evaluated from it.
DV_RUN_EPOCH="$(date +%s)"
DV_PEEK_BUCKET=""; DV_PEEK_PREFIX=""; DV_PEEK_NAME=""
command -v python3 >/dev/null 2>&1 && eval "$(python3 "${DV_ROOT}/lib/config.py" peek "${DV_CONFIG:-/dev/null/none}")"
echo "This run creates, overwrites and deletes objects under s3://${DV_PEEK_BUCKET:-<bucket not set>}/${DV_PEEK_PREFIX:-<prefix not set>}-${DV_RUN_EPOCH}/ and must run only against a test environment, never production."
WORKDIR=""
# dv_refuse REASON... — refuse to start: one REFUSED line per reason, exit 2. No group has run and no trap is set.
dv_refuse() {
    local l
    for l in "$@"; do echo "REFUSED: ${l}"; done
    echo "The run did not start (exit 2)."
    [[ -n "$WORKDIR" && -d "$WORKDIR" ]] && rm -rf "$WORKDIR"
    exit 2
}
# bash 4.4 or later: before 4.4, "${a[@]}" of an empty array is an unbound variable under set -u, which stops cleanup
# part-way and leaves the run scope behind. Refused here, before the run writes anything.
if (( BASH_VERSINFO[0] < 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] < 4) )); then
    dv_refuse "this is bash ${BASH_VERSION} (${BASH}); the suite needs bash 4.4 or later. Run run.sh with a newer bash, for example: /path/to/bash run.sh --config FILE"
fi
command -v python3 >/dev/null 2>&1 || dv_refuse "check 2: python3 is not on PATH, so the configuration file cannot be read"
[[ -n "$DV_CONFIG" ]] || dv_refuse "check 1: no configuration file: pass --config FILE (or set DV_CONFIG_FILE) naming a file that declares environment.test_environment = yes-this-is-a-test-environment"
DV_CONF_ERR="$(mktemp "${TMPDIR:-/tmp}/dv-config-XXXXXX")" || dv_refuse "check 2: mktemp failed"
if ! DV_CONF_SH="$(python3 "${DV_ROOT}/lib/config.py" emit "$DV_CONFIG" 2>"$DV_CONF_ERR")"; then
    mapfile -t DV_CONF_ERRS < "$DV_CONF_ERR"
    rm -f "$DV_CONF_ERR"
    dv_refuse "${DV_CONF_ERRS[@]:-check 2: lib/config.py failed and gave no reason}"
fi
rm -f "$DV_CONF_ERR"
eval "$DV_CONF_SH"
# DV_RUN_EPOCH (set above, before the banner) is the run's start in epoch seconds, and RUN_ID ends with it. A group that needs
# the epoch reads DV_RUN_EPOCH, never a parse of RUN_ID: s3.prefix is the operator's, so RUN_ID's shape is not fixed.
RUN_ID="${DV_S3_PREFIX}-${DV_RUN_EPOCH}"
if [[ -z "$DV_LAYER_DIR" && -n "$DV_RUN_LAYER_DIR" ]]; then
    case "$DV_RUN_LAYER_DIR" in
        /*) DV_LAYER_DIR="$DV_RUN_LAYER_DIR" ;;
        *) DV_LAYER_DIR="$(dirname "$DV_CONFIG_PATH")/${DV_RUN_LAYER_DIR}" ;;
    esac
fi
if [[ -n "$DV_LAYER_DIR" ]]; then
    DV_LAYER_DIR="$(cd "$DV_LAYER_DIR" 2>/dev/null && pwd)" || { echo "layer directory not found"; exit 2; }
    DV_LAYER_API_DECLARED="$(sed -n 's/^DV_LAYER_API=\([0-9][0-9]*\)$/\1/p' "${DV_LAYER_DIR}/layer.sh" 2>/dev/null | head -1)"
    if [[ "$DV_LAYER_API_DECLARED" != "$DV_API_VERSION" ]]; then
        echo "layer ${DV_LAYER_DIR}: DV_LAYER_API=${DV_LAYER_API_DECLARED:-none}, this core needs ${DV_API_VERSION}"; exit 2
    fi
fi
# ── end of split-suite prologue ──────────────────────────────────────────────────

# Addresses, ports, buckets and paths come from the configuration file (lib/config.py),
# through lib/route.sh, and from nowhere else: CACHE_DIR, MINIO_IP and TLS_PROXY are set from the file, and a value
# inherited from the environment under those names is ignored (CACHE_DIR is a generic name another tool may export, and
# the groups that write under it must write where the file says). The run's flags and the per-group tunables are
# still read from the environment.
source "${DV_ROOT}/lib/route.sh"
BUCKET="${DV_S3_BUCKET}"
ENDPOINT="${DV_PROXY_ENDPOINT_URL}"
DV_ENDPOINT_HOST="$(dv_url_host "$ENDPOINT")"
DV_PROXY_PORT="$(dv_url_port "$ENDPOINT")"
# How a URL the AWS CLI builds on proxy.endpoint_url writes the port: ":PORT" when the endpoint names one, else nothing
# (botocore keeps the authority as written). Groups that check a URL's host append it (T15a, T69b).
DV_ENDPOINT_PORT_SUFFIX=""; DV_EP_AUTH="$(dv_url_authority "$ENDPOINT")"
[[ "${DV_EP_AUTH##*]}" == *:* ]] && DV_ENDPOINT_PORT_SUFFIX=":${DV_EP_AUTH##*:}"
RAMDISK="/tmp/ramdisk"
# proxy.hosts: the first is the pinned proxy, P1. DV_P2 and DV_P3 fall back to the one before when fewer are listed, so
# a group whose verdict compares proxies asks dv_need_proxies (lib/route.sh) first and reads NOT-RUN with fewer.
# lib/config.py refuses an address listed twice, so DV_PROXY_COUNT is the number of distinct proxies.
read -r -a DV_PROXIES <<< "$DV_PROXY_HOSTS"
DV_PROXY_COUNT=${#DV_PROXIES[@]}
DV_P1="${DV_PROXIES[0]}"; DV_P2="${DV_PROXIES[1]:-$DV_P1}"; DV_P3="${DV_PROXIES[2]:-$DV_P2}"
# buckets.sse_c (T14) and buckets.cold (T39, T69), each bucket@region.
DV_SSEC_BUCKET="${DV_BUCKETS_SSE_C%@*}"; DV_SSEC_REGION="${DV_BUCKETS_SSE_C#*@}"
read -r DV_COLD1 DV_COLD2 <<< "$DV_BUCKETS_COLD"
DV_COLD1_BUCKET="${DV_COLD1%@*}"; DV_COLD1_REGION="${DV_COLD1#*@}"
DV_COLD2_BUCKET="${DV_COLD2%@*}"; DV_COLD2_REGION="${DV_COLD2#*@}"
# The client-side paths: the proxies' config.yaml, the TLS listener's certificate, the log directories.
DV_FLEET_CONFIG="${DV_FLEET_CONFIG:-${DV_PROXY_CONFIG_FILE}}"
DV_ACCESS_LOG_DIR="${DV_LOGS_ACCESS_LOG_DIR}"
DV_APP_LOG_DIR="${DV_LOGS_APP_LOG_DIR}"
# The S3-compatible test origin (origins.*): an S3-compatible store the groups reach THROUGH the proxy via HTTP_PROXY, so the
# proxy-to-origin leg uses the configured upstream_overrides transport. s3_compatible_endpoint names the plaintext server, and
# s3_compatible_tls_endpoints T23's two self-signed TLS servers as HOST:PORT: first the one the proxy reaches with
# validate_tls:false, then the one with validate_tls:true (no default: T23 reads NOT-RUN while it is unset).
# The credentials are read from the two environment variables origins.s3_compatible_credentials_env names.
MINIO_IP="$(dv_url_host "${DV_ORIGINS_S3_COMPATIBLE_ENDPOINT}")"
MINIO_PORT="$( [[ -n "$DV_ORIGINS_S3_COMPATIBLE_ENDPOINT" ]] && dv_url_port "$DV_ORIGINS_S3_COMPATIBLE_ENDPOINT")"
MINIO_PROXY="${MINIO_PROXY:-${DV_P1}}"
MINIO_BUCKET="${DV_ORIGINS_S3_COMPATIBLE_BUCKET}"
# The region S3-compatible origin requests are signed for (lib/env.sh): origins.s3_compatible_region, else s3.region.
MINIO_REGION="${DV_ORIGINS_S3_COMPATIBLE_REGION:-${DV_S3_REGION}}"
read -r MINIO_TLS_ACCEPT MINIO_TLS_REJECT <<< "${DV_ORIGINS_S3_COMPATIBLE_TLS_ENDPOINTS}"
read -r DV_MINIO_USER_ENV DV_MINIO_PASS_ENV <<< "$DV_ORIGINS_S3_COMPATIBLE_CREDENTIALS_ENV"
# There is no default: a variable that is unset or empty leaves MINIO_USER or MINIO_PASS empty, and every group that
# needs the origin reads NOT-RUN naming it (dv_minio_creds_missing, lib/env.sh).
MINIO_USER="${DV_MINIO_USER_ENV:+${!DV_MINIO_USER_ENV:-}}"
MINIO_PASS="${DV_MINIO_PASS_ENV:+${!DV_MINIO_PASS_ENV:-}}"
# cache_volume.path: the client-side path of the proxies' shared cache_dir, where T21 and the other cache_rules groups
# write cache_rules.json. Groups that read it take a precondition branch when it is not mounted and writable here.
CACHE_DIR="${DV_CACHE_VOLUME_PATH}"
CACHE_RULES_FILE="${CACHE_DIR}/cache_rules.json"
# The TLS proxy listener (T37, tls.port) on the pinned proxy. The client verifies the name it connects to, so the
# certificate (tls.ca_file) must carry an IP SAN for that address and be in this client's SYSTEM trust store (not
# AWS_CA_BUNDLE, which applies to the S3 endpoint, not the proxy hop).
TLS_PROXY="${DV_P1}"
TLS_PORT="${TLS_PORT:-${DV_TLS_PORT}}"
# Child processes (the groups' helper scripts and Python heredocs) read these from the environment.
export DV_PROXY_PORT DV_PROXY_METRICS_PORT DV_PROXY_HEALTH_PORT DV_S3_REGION DV_ENDPOINT_HOST
# Every AWS CLI and SDK call that names no region signs for s3.region, whatever this client's own default is. A call
# for another bucket passes its own --region (T14, T39, T69).
export AWS_REGION="${DV_S3_REGION}" AWS_DEFAULT_REGION="${DV_S3_REGION}"
# Set to "true" by T21 once it has actually written CACHE_RULES_FILE, so cleanup
# only ever removes a rules file this run created.
T21_RULES_WRITTEN=false
# Mountpoint for Amazon S3 (T44). The pinned client version this suite verifies
# against — it MUST match MP_VERSION in the mount-s3 installer,
# which is the source of truth for the pin. T44 fails rather
# than skips when the installed client does not match, so drift is visible in the
# run output instead of silently changing what was tested.
MP_PINNED_VERSION="${MP_PINNED_VERSION:-${DV_CLIENTS_MOUNT_S3_VERSION}}"
# Set by T44 to the directory it mounted, so cleanup unmounts only a mount this
# run created. Never point this at a shared path like /mnt/s3.
T44_MOUNT_DIR=""
# Outcome counters (PASS, FAIL, XFAIL, NOTRUN, APPARATUS) are initialised in the
# OUTCOME HELPERS block below, beside the helpers that move them.
# RUN_ID, the run scope "<s3.prefix>-<epoch>" that isolates each run from earlier ones, is set in the prologue.
WORKDIR=$(mktemp -d /tmp/dvtest-XXXXXX) || dv_refuse "check 2: mktemp -d failed"

source "${DV_ROOT}/lib/cleanup.sh"
source "${DV_ROOT}/lib/runscope.sh"
# The direct (proxy-bypassing) endpoint for s3.region, and its host (lib/runscope.sh dv_direct_ep).
DV_DIRECT_EP="$(dv_direct_ep "$DV_S3_REGION")"; DV_DIRECT_HOST="$(dv_url_host "$DV_DIRECT_EP")"
export DV_DIRECT_EP DV_DIRECT_HOST
# proxy.route = http_proxy: every AWS CLI or boto3 request that names proxy.endpoint_url and sets no proxy of its own
# goes through proxy.http_proxy_url, as a client configured that way sends it, so a group never reads green on a
# request the proxy did not see. curl reads only the lowercase variable, so a curl of a URL at the endpoint (a
# presigned URL) goes through dv_curl_fleet (lib/route.sh), which passes --proxy. NO_PROXY names, by host only (the
# AWS CLI's CRT client ignores HOST:PORT entries), what the suite reaches without the proxy: the direct endpoint of
# each region the configuration declares a bucket in, the proxies' own addresses (their monitoring listeners) and the
# instance metadata and container credential addresses. A call that sets HTTP_PROXY or NO_PROXY itself (a pinned or a
# direct call) keeps its own. The lowercase forms are unset because the AWS CLI prefers them to these. With
# proxy.route = dns this block changes nothing.
if [[ "$DV_PROXY_ROUTE" == http_proxy ]]; then
    DV_NO_PROXY_HOSTS=" "
    for DV_BR in $DV_TAG_BUCKETS; do
        DV_H="$(dv_url_host "$(dv_direct_ep "${DV_BR#*@}")")"
        [[ "$DV_NO_PROXY_HOSTS" == *" ${DV_H} "* ]] || DV_NO_PROXY_HOSTS+="${DV_H} "
    done
    for DV_H in $DV_PROXY_HOSTS 169.254.169.254 169.254.170.2; do
        [[ "$DV_NO_PROXY_HOSTS" == *" ${DV_H} "* ]] || DV_NO_PROXY_HOSTS+="${DV_H} "
    done
    # The endpoint's host on that list would send every routed request around the proxy, and those groups would pass
    # without it. The refusal names the setting to change: for a direct endpoint's host, usually s3.direct_endpoint_url
    # (the default https://s3.<region>.amazonaws.com has the same host as an AWS regional proxy.endpoint_url).
    if [[ "$DV_NO_PROXY_HOSTS" == *" ${DV_ENDPOINT_HOST} "* ]]; then
        if [[ " ${DV_PROXY_HOSTS} 169.254.169.254 169.254.170.2 " == *" ${DV_ENDPOINT_HOST} "* ]]; then
            dv_refuse "check 2: ${DV_CONFIG_PATH}: proxy.route is http_proxy and proxy.endpoint_url's host ${DV_ENDPOINT_HOST} is also a proxy's address in proxy.hosts or an instance metadata address, which the suite reaches without the proxy, so requests to the endpoint would bypass it; give proxy.endpoint_url a host of its own"
        else
            dv_refuse "check 2: ${DV_CONFIG_PATH}: proxy.route is http_proxy and proxy.endpoint_url's host ${DV_ENDPOINT_HOST} is also the host of a direct endpoint (s3.direct_endpoint_url is ${DV_S3_DIRECT_ENDPOINT_URL}), which the suite reaches without the proxy, so requests to the endpoint would bypass it; set s3.direct_endpoint_url to another name for the region, for example https://s3.dualstack.${DV_S3_REGION}.amazonaws.com, or give proxy.endpoint_url a host of its own"
        fi
    fi
    DV_NO_PROXY_HOSTS="${DV_NO_PROXY_HOSTS# }"; DV_NO_PROXY_HOSTS="${DV_NO_PROXY_HOSTS% }"
    unset http_proxy no_proxy
    # The other proxy variables of the operator's shell are unset too: the suite reaches the direct endpoints and the
    # proxies' monitoring listeners without any proxy, and curl would send its http:// probes through ALL_PROXY.
    DV_ROUTE_UNSET=""
    for DV_V in HTTPS_PROXY https_proxy ALL_PROXY all_proxy; do
        [[ -n "${!DV_V+set}" ]] && DV_ROUTE_UNSET+="${DV_ROUTE_UNSET:+, }${DV_V}"
        unset "$DV_V"
    done
    export HTTP_PROXY="$DV_PROXY_HTTP_PROXY_URL" NO_PROXY="${DV_NO_PROXY_HOSTS// /,}"
fi
source "${DV_ROOT}/lib/outcomes.sh"
source "${DV_ROOT}/lib/metrics.sh"
source "${DV_ROOT}/lib/env.sh"
source "${DV_ROOT}/lib/cache_volume.sh"
source "${DV_ROOT}/lib/write_seed.sh"
[[ -n "$DV_LAYER_DIR" ]] && source "${DV_LAYER_DIR}/layer.sh"

# ── the plan: group files in order-key order, each file's destructive kinds (MANIFEST.tsv), planned lines ──
DV_FILES=()
while IFS= read -r DV_F; do DV_FILES+=("$DV_F"); done < <(
    { ls "${DV_ROOT}/groups/"*.sh; [[ -n "$DV_LAYER_DIR" ]] && ls "${DV_LAYER_DIR}/groups/"*.sh; } 2>/dev/null \
    | awk -F/ '{print $NF "\t" $0}' | sort | cut -f2)
dv_hdr() { sed -n "s/^${2}=//p" "$1" | head -1; }
# The kind table: MANIFEST.tsv column 9 per group file, keyed "<tree>/<column 6>" with <tree> the same string the
# file list above was built from. awk splits on single tabs (bash's read would merge empty fields into the next one).
DV_KINDS_VALID=" cache_rules cache_volume restart proxy_state "
declare -A DV_KIND_OF=()
for DV_T in "$DV_ROOT" ${DV_LAYER_DIR:+"$DV_LAYER_DIR"}; do
    [[ -f "${DV_T}/MANIFEST.tsv" ]] || continue
    while IFS=$'\t' read -r DV_MF DV_MK; do
        DV_KIND_OF["${DV_T}/${DV_MF}"]="$DV_MK"
    done < <(awk -F'\t' '!/^#/ && $1 != "" {print $6 "\t" (NF >= 9 ? $9 : "")}' "${DV_T}/MANIFEST.tsv")
done
# Fail closed: a group file with no row, an empty column 9, or a kind outside the four is a refusal (exit 2), checked
# before any network call. Treating it as "not destructive" would run it ungated; treating it as every kind would
# still run it on a fleet that opts in to all four, so the tree error would go unseen there.
DV_KIND_ERRS=()
for DV_F in "${DV_FILES[@]}"; do
    if [[ -z "${DV_KIND_OF[$DV_F]+set}" ]]; then
        DV_KIND_ERRS+=("check 2: ${DV_F} has no row in its tree's MANIFEST.tsv, so its destructive kinds are unknown")
        continue
    fi
    DV_MK="${DV_KIND_OF[$DV_F]}"
    [[ "$DV_MK" == "-" ]] && continue
    DV_MK_OK=1
    [[ "$DV_MK" =~ ^[a-z_]+(,[a-z_]+)*$ ]] || DV_MK_OK=0
    for DV_K in ${DV_MK//,/ }; do [[ "$DV_KINDS_VALID" == *" ${DV_K} "* ]] || DV_MK_OK=0; done
    (( DV_MK_OK )) || DV_KIND_ERRS+=("check 2: ${DV_F}: MANIFEST.tsv column 9 (destructive) is '${DV_MK}'; it must be - or a comma-separated list of cache_rules, cache_volume, restart, proxy_state")
done
(( ${#DV_KIND_ERRS[@]} == 0 )) || dv_refuse "${DV_KIND_ERRS[@]}"
DV_PLANNED=0; DV_SEEN_IDS=" "
for DV_F in "${DV_FILES[@]}"; do
    DV_G="$(dv_hdr "$DV_F" DV_GROUP)"
    [[ "$DV_SEEN_IDS" == *" ${DV_G} "* ]] && dv_refuse "group ${DV_G} is defined twice (${DV_F}); a layer cannot replace a core group"
    if [[ "$DV_F" == "${DV_LAYER_DIR:-/nonexistent}/"* && "$(dv_hdr "$DV_F" DV_ORDER)" > "9990" ]]; then dv_refuse "layer group ${DV_G} is keyed above T46 (9990)"; fi
    DV_SEEN_IDS+="${DV_G} "
    DV_PLANNED=$(( DV_PLANNED + $(dv_hdr "$DV_F" DV_LINES) ))
done
# Run one group alone: --only T71 (or DV_ONLY_GROUP=T71) runs that group's file (core or layer), then the results printer.
DV_ONLY_FILE=""
if [[ -n "${DV_ONLY_GROUP:-}" ]]; then
    for DV_F in "${DV_FILES[@]}"; do
        DV_F_IDS=",$(sed -n 's/^DV_GROUP=//p;s/^DV_ALSO=//p' "$DV_F" | tr '\n' ',')"
        [[ "$DV_F_IDS" == *",${DV_ONLY_GROUP},"* ]] && DV_ONLY_FILE="$DV_F"
    done
    [[ -n "$DV_ONLY_FILE" ]] || dv_refuse "DV_ONLY_GROUP=${DV_ONLY_GROUP}: no selectable group of that name"
fi
# dv_kinds_missing FILE — prints what a destructive group lacks: the kinds opt_in.destructive does not list, and/or the
# flag, or for a cache_rules or cache_volume group a writable cache_volume.path (lib/cache_volume.sh dv_cache_volume_why).
# A cache_volume group whose header sets DV_CACHE_VOLUME=per-line checks the path itself, line by line, so its lines
# that do not touch the cache volume still run. Prints nothing (and returns 1) when the group has no kind or has all of
# them.
dv_kinds_missing() {
    local kinds="${DV_KIND_OF[$1]:-cache_rules,cache_volume,restart,proxy_state}" k miss=""
    [[ "$kinds" == "-" ]] && return 1
    for k in ${kinds//,/ }; do [[ " ${DV_OPT_IN_DESTRUCTIVE} " == *" ${k} "* ]] || miss+="${miss:+, }${k}"; done
    if [[ -n "$miss" && "$DV_ALLOW_DESTRUCTIVE" != 1 ]]; then
        echo "opt_in.destructive does not list ${miss} and the run was started without --allow-destructive"
    elif [[ -n "$miss" ]]; then
        echo "opt_in.destructive in ${DV_CONFIG_PATH} does not list ${miss}"
    elif [[ "$DV_ALLOW_DESTRUCTIVE" != 1 ]]; then
        echo "the run was started without --allow-destructive"
    elif [[ ",${kinds}," == *",cache_rules,"* \
            || ( ",${kinds}," == *",cache_volume,"* && "$(dv_hdr "$1" DV_CACHE_VOLUME)" != per-line ) ]] \
            && [[ -n "$(dv_cache_volume_why write)" ]]; then
        echo "$(dv_cache_volume_why write), and this group writes the cache volume"
    elif [[ -n "${DV_RULES_UNBACKED:-}" && ",${kinds}," == *",cache_rules,"* ]]; then
        echo "$DV_RULES_UNBACKED"
    else
        return 1
    fi
}
# dv_destructive_skip FILE — a destructive group without both opt-in halves: print its DV_LINES lines as NOT-RUN naming
# the missing half (the line count does not change) and return 0; otherwise return 1 and print nothing.
dv_destructive_skip() {
    local why g n i
    why="$(dv_kinds_missing "$1")" || return 1
    g="$(dv_hdr "$1" DV_GROUP)"; n="$(dv_hdr "$1" DV_LINES)"
    echo "  GROUP_START_EPOCH ${g} $(date +%s)"
    for (( i = 1; i <= n; i++ )); do
        notrun "${g}: destructive group (${DV_KIND_OF[$1]}) not run, line ${i} of ${n}: ${why}"
    done
    return 0
}
# dv_needs_skip FILE — a group whose header names a client prerequisite (DV_NEEDS=boto3) that this client lacks: print
# its DV_LINES lines as NOT-RUN naming it (the line count does not change) and return 0; otherwise return 1.
dv_needs_skip() {
    local why="" g n i
    [[ " $(dv_hdr "$1" DV_NEEDS) " == *" boto3 "* ]] && why="$(dv_boto3_missing)"
    [[ -n "$why" ]] || return 1
    g="$(dv_hdr "$1" DV_GROUP)"; n="$(dv_hdr "$1" DV_LINES)"
    echo "  GROUP_START_EPOCH ${g} $(date +%s)"
    for (( i = 1; i <= n; i++ )); do
        notrun "${g}: client prerequisite missing, line ${i} of ${n}: ${why}"
    done
    return 0
}
if [[ -n "$DV_ONLY_FILE" ]]; then DV_BANNER_PLANNED="$(dv_hdr "$DV_ONLY_FILE" DV_LINES)"; else DV_BANNER_PLANNED="$DV_PLANNED"; fi
if [[ "$DV_ALLOW_DESTRUCTIVE" == 1 && -n "$DV_OPT_IN_DESTRUCTIVE" ]]; then
    DV_BANNER_KINDS="${DV_OPT_IN_DESTRUCTIVE// /, }"
elif [[ -n "$DV_OPT_IN_DESTRUCTIVE" ]]; then
    DV_BANNER_KINDS="none (opt_in.destructive lists ${DV_OPT_IN_DESTRUCTIVE// /, }; the run was started without --allow-destructive)"
else
    DV_BANNER_KINDS="none"
fi
echo "Hybrid Cache for Amazon S3 verification, environment \"${DV_ENVIRONMENT_NAME}\", declared a test environment in ${DV_CONFIG_PATH}."
echo "Proxies: ${DV_PROXY_HOSTS// /, }. Destructive groups enabled: ${DV_BANNER_KINDS}. Planned lines: ${DV_BANNER_PLANNED}."
if [[ "$DV_PROXY_ROUTE" == http_proxy ]]; then
    echo "Route: http_proxy. Requests that set no proxy of their own use HTTP_PROXY=${HTTP_PROXY}; NO_PROXY=${NO_PROXY}.${DV_ROUTE_UNSET:+ Unset from this shell: ${DV_ROUTE_UNSET}.}"
fi

# ── refusal checks 3 and 4: read-only network calls, before any write ──
DV_REFUSALS=()
DV_CHK_ERR="${WORKDIR}/preflight.err"
if [[ "$DV_S3_REQUIRE_BUCKET_TAG" == true ]]; then
    for DV_BR in $DV_TAG_BUCKETS; do
        DV_B="${DV_BR%@*}"; DV_R="${DV_BR#*@}"
        if DV_T_JSON="$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api get-bucket-tagging --bucket "$DV_B" --region "$DV_R" \
                --endpoint-url "$(dv_direct_ep "$DV_R")" --output json --no-cli-pager 2>"$DV_CHK_ERR")"; then
            DV_T_SET="$(printf '%s' "$DV_T_JSON" | python3 "${DV_ROOT}/lib/runscope.py" tags)" \
                || DV_REFUSALS+=("check 3: bucket ${DV_B} (${DV_R}) does not carry the tag hybrid-cache-verify=allowed (its tags: ${DV_T_SET}); add it only to a bucket that holds no data anyone needs")
        elif grep -q 'NoSuchTagSet' "$DV_CHK_ERR" 2>/dev/null; then
            DV_REFUSALS+=("check 3: bucket ${DV_B} (${DV_R}) has no tags, so it does not carry hybrid-cache-verify=allowed; add the tag only to a bucket that holds no data anyone needs")
        else
            DV_REFUSALS+=("check 3: GetBucketTagging on bucket ${DV_B} (${DV_R}) failed: $(grep -v '^[[:space:]]*$' "$DV_CHK_ERR" 2>/dev/null | tail -1 | cut -c1-200). The credentials the suite runs with need s3:GetBucketTagging on arn:aws:s3:::${DV_B}; an unreadable tag never counts as allowed")
        fi
    done
fi
for DV_H in $DV_PROXY_HOSTS; do
    [[ "$DV_H" == *:* ]] && DV_HU="[${DV_H}]" || DV_HU="$DV_H"
    # The proxy's own answer (src/health.rs): HTTP 200 (Healthy, Degraded) or 503 (Unhealthy) with a JSON object whose
    # status is one of those three and whose components is a list. Any other server on the port is refused.
    rm -f "${WORKDIR}/health.body"
    DV_HC="$(curl -s -o "${WORKDIR}/health.body" -w '%{http_code}' --noproxy '*' --connect-timeout 5 --max-time 10 \
        "http://${DV_HU}:${DV_PROXY_HEALTH_PORT}/health" 2>/dev/null || true)"
    if [[ ! "$DV_HC" =~ ^[1-5][0-9][0-9]$ ]]; then
        DV_REFUSALS+=("check 4: proxy ${DV_H} did not answer http://${DV_HU}:${DV_PROXY_HEALTH_PORT}/health (HTTP code ${DV_HC:-none}); every address in proxy.hosts must be a running proxy, and the suite asks for the path /health, which differs from the proxy's health.endpoint if that was changed")
    elif ! DV_HWHY="$(python3 "${DV_ROOT}/lib/runscope.py" health "$DV_HC" < "${WORKDIR}/health.body" 2>/dev/null)"; then
        # The proxy answers 404 with an empty body on any path other than its health.endpoint (endpoint_rejection,
        # src/main.rs), so a 404 here is also what a proxy whose health.endpoint was changed from /health answers.
        DV_HHINT=""
        [[ "$DV_HC" == 404 ]] && DV_HHINT=". A proxy answers 404 on every path other than its health.endpoint, so if health.endpoint was changed from /health this is a running proxy the suite cannot use: the suite asks for the path /health"
        DV_REFUSALS+=("check 4: http://${DV_HU}:${DV_PROXY_HEALTH_PORT}/health on ${DV_H} answered, but not as the proxy does (${DV_HWHY:-unreadable answer}); every address in proxy.hosts must be a running proxy${DV_HHINT}")
    fi
done
rm -f "${WORKDIR}/health.body"
(( ${#DV_REFUSALS[@]} == 0 )) || dv_refuse "${DV_REFUSALS[@]}"
rm -f "$DV_CHK_ERR"

# From here on every exit path cleans up the run scope (lib/runscope.sh).
trap 'dv_cleanup; dv_leftovers' EXIT
trap 'dv_on_signal INT 130' INT
trap 'dv_on_signal TERM 143' TERM
trap 'dv_on_signal HUP 129' HUP
# What cache_rules.json was before the run, for the end-of-run check (lib/runscope.sh dv_rules_check), which reads the file
# again apart from the backup and restore, so a restore that never ran or went wrong is reported either way.
dv_rules_record
# cache_rules groups: back up an existing cache_rules.json before any group can write it (the ledger's first entry).
if [[ " ${DV_OPT_IN_DESTRUCTIVE} " == *" cache_rules "* && "$DV_ALLOW_DESTRUCTIVE" == 1 \
        && -z "$(dv_cache_volume_why write)" ]]; then
    dv_rules_backup
fi
echo "========================================"
echo "Hybrid Cache for Amazon S3 — Deployment Verification"
echo "$(date -u)"
echo "Proxy endpoint: $ENDPOINT"
echo "Bucket: $BUCKET"
echo "Run scope: s3://${BUCKET}/${RUN_ID}/"
echo "========================================"

if [[ -n "$DV_ONLY_FILE" ]]; then
    if [[ "$DV_ONLY_GROUP" == T53 ]]; then
        T51_PROXY="${T51_PROXY:-${T40_PROXY:-${DV_P1}}}"
        T51_APP_LOG_DIR="${T51_APP_LOG_DIR:-${DV_APP_LOG_DIR}}"
        T51_E1_TOLERANCE=65536
    fi
    if ! dv_destructive_skip "$DV_ONLY_FILE" && ! dv_needs_skip "$DV_ONLY_FILE"; then
        [[ "$DV_ONLY_GROUP" == T46 ]] && dv_counters_snapshot "before T46, which restarts the pinned proxy"
        source "$DV_ONLY_FILE"
    fi
    source "${DV_ROOT}/lib/results.sh"
fi
# ── split-suite loader (split.py): run every group file in order-key order ───────
echo "planned lines: ${DV_PLANNED} (${#DV_FILES[@]} group files${DV_LAYER_DIR:+, layer ${DV_LAYER_DIR}})"
# A group file its tree's MANIFEST.tsv lists and the tree lacks: the plan above is short by its lines, so
# say so as one APPARATUS line naming the group (an external count is then not the only check).
for DV_M in "${DV_ROOT}/MANIFEST.tsv" ${DV_LAYER_DIR:+"${DV_LAYER_DIR}/MANIFEST.tsv"}; do
    [[ -f "$DV_M" ]] || continue
    while IFS=$'\t' read -r DV_MG _ _ _ DV_ML DV_MF _; do
        [[ -z "$DV_MG" || "$DV_MG" == "#"* ]] && continue
        [[ -f "$(dirname "$DV_M")/${DV_MF}" ]] || apparatus "${DV_MG}: split suite: ${DV_MF} is listed in ${DV_M} and missing, so the group did not run and its ${DV_ML} result lines are absent"
    done < "$DV_M"
done
for DV_F in "${DV_FILES[@]}"; do
    DV_BEFORE=$(( PASS + FAIL + XFAIL + NOTRUN + APPARATUS ))
    # A destructive group without both opt-in halves prints its DV_LINES lines as NOT-RUN instead of running.
    dv_destructive_skip "$DV_F" && continue
    # A group whose client prerequisite is missing prints its DV_LINES lines as NOT-RUN instead of running.
    dv_needs_skip "$DV_F" && continue
    # T46 restarts the pinned proxy, which zeroes that process's counters: read every proxy's first (lib/metrics.sh).
    # Only when T46 runs; a skipped T46 leaves the reading to the results printer, labelled as the run's end.
    if [[ "$(dv_hdr "$DV_F" DV_GROUP)" == T46 ]]; then dv_counters_snapshot "before T46, which restarts the pinned proxy"; fi
    source "$DV_F"
    DV_EMITTED=$(( PASS + FAIL + XFAIL + NOTRUN + APPARATUS - DV_BEFORE ))
    if [[ "$DV_EMITTED" != "$DV_LINES" ]]; then
        apparatus "${DV_GROUP}: split suite: the group printed ${DV_EMITTED} outcome lines, its file declares DV_LINES=${DV_LINES} ($(basename "$DV_F"))"
    fi
done
# ── end of split-suite loader ────────────────────────────────────────────────────
source "${DV_ROOT}/lib/results.sh"

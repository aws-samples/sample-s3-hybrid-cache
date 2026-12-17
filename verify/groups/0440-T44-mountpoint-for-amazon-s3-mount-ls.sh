# DV_GROUP=T44 DV_ORDER=0440 DV_LINES=7 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T44
DV_ORDER=0440
DV_LINES=7
# ── T44: Mountpoint for Amazon S3 — mount, ls, and cp both ways ───────────────
# Covers the FUSE filesystem client, which nothing else in this suite exercises.
# Every other group drives the AWS CLI or curl, so the request shapes Mountpoint
# produces (its readdir sequence, its CRT range reads, its on-close upload) had
# zero fleet coverage. This group is deliberately scoped to the four operations
# that matter for a deployment verdict — mount, ls, cp from, cp to — and leaves
# throughput to a separate fio benchmark.
#
# PRECONDITION: mount-s3 must already be installed at the pinned version by
# the environment's install script. This group does NOT install it, for this
# reason: downloading a client at verification time
# makes a proxy verdict depend on upstream package availability, and lets a
# Mountpoint change masquerade as a proxy change. A missing or drifted client
# FAILS here rather than skipping — a silently-skipped group is how the
# filesystem path went uncovered in the first place.
#
# ADDRESSING: no --force-path-style, so this group exercises Mountpoint's DEFAULT
# addressing against a custom --endpoint-url, which is virtual-hosted. That
# resolves here because the Route 53 private zone carries a
# *.s3.<region>.amazonaws.com CNAME to the apex, which multi-value A-records
# across all three proxies.
#
# The flag was passed in earlier versions of this group, on the reasoning that path-style kept the
# request shape identical to every other group and so kept find_cache_meta's key
# layout a known quantity. That traded away the more important property: what
# docs/GETTING_STARTED.md tells a Mountpoint user to run has no --force-path-style
# in it, so the group was verifying a shape no customer sends. Path-style is
# already covered by T1-T14 and every other group; virtual-hosted through the AWS
# CLI is covered by T15. Mountpoint's own default was covered by nothing.
#
# The cache-key concern it was protecting against is real but was resolved by
# measurement rather than avoidance: T15 (repaired the same day) confirms the
# proxy serves signed virtual-hosted HEAD and GET byte-exact, and T44e's .meta
# lookup is by key fragment, which the proxy derives from the bucket+key pair
# rather than from the request's addressing style. If T44e ever fails while
# T44b-T44d pass, an addressing-dependent cache key is the first thing to check.
#
# NO --cache: Mountpoint's own data cache is opt-in via `--cache <DIR>`, so
# omitting it is the disable. That is load-bearing for T44e — a Mountpoint-side
# cache would serve the re-read locally and the proxy would never see it.
# Metadata TTL defaults to `minimal` in this mode, which is the consistent
# behaviour docs/GETTING_STARTED.md recommends.
#
# SHOWN FAILING FIRST on the fleet. The regression lever is a cache_rules.json
# rule setting read_cache_enabled:false for this group's own read key, which makes
# the proxy serve Mountpoint's GET correctly while caching nothing. With it in
# place T44e FAILED ("no .meta appeared ... within 20s") while T44a-T44d and T44f
# all PASSED (`133 passed, 21 failed`).
# Without it, all six PASSED (`135 passed, 19 failed`). Same script otherwise (sha256 verified on the client
# before both runs), same fleet at 2.5.0, same client at the 1.23.0 pin.
#
# The lever is deliberately NOT committed here: it belongs in a scratch copy for
# the demonstration, because a permanent knob that suppresses caching for this
# group's key is one accidental default away from making T44e vacuous. To
# re-demonstrate, insert the rule write (pattern **/${RUN_ID}/t44-read.bin,
# read_cache_enabled:false, plus a "**" catch-all) immediately after T44a and
# sleep STALENESS_WAIT before the seed, as the groups that write a rules file do.
#
# So a T44e failure is now a meaningful signal rather than an unknown: it means
# the proxy did not cache Mountpoint's request shape. Investigate the caching
# path, do not relax the assertion.
echo ""
echo "T44: Mountpoint for Amazon S3 — mount, ls, cp both ways"
echo "  GROUP_START_EPOCH T44 $(date +%s)"
T44_READ_KEY="$(dv_key t44-read.bin)"
T44_WRITE_NAME="t44-write.bin"
T44_WRITE_KEY="$(dv_key "${T44_WRITE_NAME}")"
T44_READ_SRC="${WORKDIR}/t44-read-source.bin"
T44_READ_OUT="${WORKDIR}/t44-read-via-mount.bin"
T44_WRITE_SRC="${WORKDIR}/t44-write-source.bin"
T44_WRITE_BACK="${WORKDIR}/t44-write-readback.bin"

T44_MP_VERSION=""
if command -v mount-s3 >/dev/null 2>&1; then
    T44_MP_VERSION=$(mount-s3 --version 2>&1 | head -1 | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1)
fi

if [[ -n "$MP_PINNED_VERSION" ]]; then
    T44_PIN_WANT="${MP_PINNED_VERSION} (clients.mount_s3_version)"
else
    T44_PIN_WANT="at the version you will test, and set clients.mount_s3_version in ${DV_CONFIG_PATH} to it (it is not set),"
fi
if [[ -z "$T44_MP_VERSION" ]]; then
    # The cause rides on T44a, so the group prints its 7 lines in this state too.
    notrun "T44a: PRECONDITION MISSING — mount-s3 is not installed on this test client; install Mountpoint for Amazon S3 ${T44_PIN_WANT} and re-run"
    for t44_skipped in T44b T44c T44d T44e T44f T44g; do
        notrun "${t44_skipped}: skipped — mount-s3 not installed"
    done
elif [[ -z "$MP_PINNED_VERSION" ]]; then
    notrun "T44a: PRECONDITION MISSING — clients.mount_s3_version is not set in ${DV_CONFIG_PATH}, so the installed mount-s3 ${T44_MP_VERSION} has no pin to be checked against; set it to ${T44_MP_VERSION} if that is the version you mean to test"
    for t44_skipped in T44b T44c T44d T44e T44f T44g; do
        notrun "${t44_skipped}: skipped — clients.mount_s3_version not set"
    done
elif [[ "$T44_MP_VERSION" != "$MP_PINNED_VERSION" ]]; then
    # A drifted client is failed, not tolerated: the recorded verdict must be
    # attributable to a known client version, per the upgrade procedure in
    # the Mountpoint upgrade procedure (test at the old pin, upgrade, test again, re-pin).
    notrun "T44a: PRECONDITION MISSING — installed mount-s3 is ${T44_MP_VERSION}, pinned is ${MP_PINNED_VERSION} (clients.mount_s3_version); install the pinned version, or change the pin deliberately"
    for t44_skipped in T44b T44c T44d T44e T44f T44g; do
        notrun "${t44_skipped}: skipped — mount-s3 version drift (${T44_MP_VERSION} != ${MP_PINNED_VERSION})"
    done
else
    pass "T44a: mount-s3 on this client is the pinned ${MP_PINNED_VERSION}, so the verdict below is attributable to a known client version"

    # Seed DIRECT to S3 over the dualstack endpoint. Same isolation requirement
    # as T30/T38/T41: a PUT through the proxy is write-through cached, so T44e
    # would pass on a pre-populated entry without Mountpoint's read ever
    # populating anything.
    dd if=/dev/urandom of="$T44_READ_SRC" bs=1M count=8 2>/dev/null
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T44_READ_SRC" "s3://${BUCKET}/${T44_READ_KEY}" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet 2>/dev/null

    # Mount inside WORKDIR only. Never a shared path like /mnt/s3 — cleanup
    # unmounts whatever this variable points at, and a generic path risks
    # tearing down a real mount that happens to exist on the instance.
    T44_MOUNT_DIR="${WORKDIR}/t44-mnt"
    mkdir -p "$T44_MOUNT_DIR"

    # --prefix scopes the mount to this run's keys, so the readdir in T44c lists
    # a two-entry directory instead of walking a bucket with millions of objects.
    T44_MOUNT_LOG="${WORKDIR}/t44-mount.log"
    # --debug --log-directory exist for T44g, which reads the addressing style out
    # of Mountpoint's own log. Debug logging is chatty but this group is short, and
    # it changes no request behaviour.
    T44_MP_LOGDIR="${WORKDIR}/t44-mp-log"
    mkdir -p "$T44_MP_LOGDIR"
    mount-s3 "$BUCKET" "$T44_MOUNT_DIR" \
        --prefix "${RUN_ID}/" \
        --endpoint-url "$ENDPOINT" \
        --region "${DV_S3_REGION}" \
        --debug --log-directory "$T44_MP_LOGDIR" \
        >"$T44_MOUNT_LOG" 2>&1
    T44_MOUNT_RC=$?

    # mount-s3 daemonises once the mount is ready, so a zero exit is necessary
    # but not sufficient — confirm the kernel actually has it mounted.
    if [[ "$T44_MOUNT_RC" == "0" ]] && grep -q " ${T44_MOUNT_DIR} fuse" /proc/mounts 2>/dev/null; then
        T44_MOUNTED=true
        pass "T44b: mount-s3 mounted ${BUCKET} through the proxy endpoint and the kernel reports a FUSE mount"
    else
        T44_MOUNTED=false
        fail "T44b: mount failed (rc=${T44_MOUNT_RC}) log=$(tr '\n' ' ' < "$T44_MOUNT_LOG" 2>/dev/null | head -c 300)"
    fi

    if [[ "$T44_MOUNTED" != "true" ]]; then
        for t44_skipped in T44c T44d T44e T44f T44g; do
            notrun "${t44_skipped}: skipped — mount not established"
        done
    else
        # T44c: readdir through the proxy. This is the ListObjectsV2 +
        # concurrent HeadObject sequence Mountpoint issues on lookup, which no
        # other group in this suite sends.
        T44_LS=$(ls -1 "$T44_MOUNT_DIR" 2>&1 || true)
        assert_contains "T44c: ls through the mount lists the seeded object (readdir path works through the proxy)" \
            "t44-read.bin" "$T44_LS"

        # T44d: read path. cp out of the mount and byte-compare against the
        # bytes that were seeded direct to S3.
        cp "${T44_MOUNT_DIR}/t44-read.bin" "$T44_READ_OUT" 2>/dev/null || true
        if [[ -f "$T44_READ_OUT" ]]; then
            assert_file_eq "T44d: cp FROM the mount returns byte-exact data (Mountpoint read through the proxy)" \
                "$T44_READ_SRC" "$T44_READ_OUT"
        else
            fail "T44d: cp from the mount produced no output file"
        fi

        # T44e: the Mountpoint read populated the proxy cache. This is the
        # assertion that distinguishes "Mountpoint works" from "Mountpoint works
        # AND its request shape is cacheable" — the read was seeded direct to S3,
        # and Mountpoint's own data cache is off, so a .meta here can only have
        # come from the proxy caching Mountpoint's own GET.
        T44_META=""
        T44_CV="$(dv_cache_volume_why)"
        T44_POLLS=20; [[ -n "$T44_CV" ]] && T44_POLLS=0
        for _ in $(seq 1 "$T44_POLLS"); do
            T44_META=$(find_cache_meta "t44-read.bin")
            [[ -n "$T44_META" ]] && break
            sleep 1
        done
        if [[ -n "$T44_CV" ]]; then
            notrun "T44e: ${T44_CV}, so whether the Mountpoint read populated the proxy cache cannot be read"
        elif [[ -n "$T44_META" ]]; then
            pass "T44e: the Mountpoint read populated the proxy cache ($(basename "$(echo "$T44_META" | head -1)"))"
        else
            fail "T44e: no .meta appeared for ${T44_READ_KEY} within 20s — either the proxy is not caching Mountpoint's request shape (a real gap worth investigating, see this group's banner) or CACHE_DIR (${CACHE_DIR}) is not readable here"
        fi

        # T44f: write path. cp INTO the mount, then read the object back DIRECT
        # from S3. The direct read-back is what proves the bytes reached S3
        # through the proxy rather than merely landing in a local page cache.
        printf 'T44 write through Mountpoint %s\n' "$RUN_ID" > "$T44_WRITE_SRC"
        T44_CP_ERR=$(cp "$T44_WRITE_SRC" "${T44_MOUNT_DIR}/${T44_WRITE_NAME}" 2>&1 || true)
        if [[ -n "$T44_CP_ERR" ]]; then
            fail "T44f: cp INTO the mount failed: $(echo "$T44_CP_ERR" | tr '\n' ' ' | head -c 200)"
        else
            # Mountpoint uploads on close, so the object should exist as soon as
            # cp returns; retry briefly rather than assuming zero lag.
            T44_BACK_OK=false
            for _ in $(seq 1 10); do
                if HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "s3://${BUCKET}/${T44_WRITE_KEY}" \
                    "$T44_WRITE_BACK" --endpoint-url "${DV_DIRECT_EP}" \
                    --region "${DV_S3_REGION}" --quiet 2>/dev/null; then
                    T44_BACK_OK=true
                    break
                fi
                sleep 1
            done
            if [[ "$T44_BACK_OK" == "true" ]]; then
                assert_file_eq "T44f: cp INTO the mount uploaded through the proxy and reads back byte-exact direct from S3" \
                    "$T44_WRITE_SRC" "$T44_WRITE_BACK"
            else
                fail "T44f: object written through the mount never became readable direct from S3 (${T44_WRITE_KEY})"
            fi
        fi

        # T44g: everything above ran on Mountpoint's DEFAULT addressing, which is
        # virtual-hosted. Assert that rather than trusting it — the whole reason
        # --force-path-style was dropped is to cover the shape a real user gets, and
        # if a future Mountpoint release changed its default to path-style this
        # group would silently collapse into re-testing what T1-T14 already cover,
        # with every assertion still green. That is precisely how T15 was vacuous
        # for months, so it gets an explicit guard here.
        #
        # The evidence is Mountpoint's own per-host metric, which names the host it
        # actually connected to:
        #   s3.client.host_count[host=<bucket>.s3.<region>.amazonaws.com]: 3
        # Bucket in the host means virtual-hosted; a bare s3.<region> host would
        # mean path-style. Retried because the line appears on a metrics flush
        # rather than per request.
        T44_ADDRESSING=""
        for _ in $(seq 1 20); do
            if grep -rqs "host_count\[host=${BUCKET}\.s3\." "$T44_MP_LOGDIR" 2>/dev/null; then
                T44_ADDRESSING="virtual-hosted"
                break
            elif grep -rqs "host_count\[host=s3\." "$T44_MP_LOGDIR" 2>/dev/null; then
                T44_ADDRESSING="path-style"
                break
            fi
            sleep 1
        done
        if [[ "$T44_ADDRESSING" == "virtual-hosted" ]]; then
            pass "T44g: Mountpoint's default addressing is virtual-hosted, so T44b-T44f covered the shape docs/GETTING_STARTED.md's recipe produces ($(grep -rhos "host_count\[host=[^]]*\]" "$T44_MP_LOGDIR" 2>/dev/null | head -1))"
        elif [[ "$T44_ADDRESSING" == "path-style" ]]; then
            fail "T44g: Mountpoint connected PATH-STYLE, so T44b-T44f re-tested the shape T1-T14 already cover and proved nothing about the recipe's addressing — Mountpoint's default appears to have changed; re-read this group's ADDRESSING banner before adjusting anything"
        else
            fail "T44g: could not determine addressing from Mountpoint's debug log in ${T44_MP_LOGDIR} (no host_count metric found within 20s) — the assertions above stand, but which addressing shape they exercised is unknown"
        fi

        # Unmount here rather than leaving it to cleanup, so a failure in a later
        # group cannot be confused with a lingering FUSE mount. cleanup() still
        # covers the abort path; both are idempotent.
        t44_unmount
    fi
    rm -rf "$T44_MP_LOGDIR"
    rm -f "$T44_READ_SRC" "$T44_READ_OUT" "$T44_WRITE_SRC" "$T44_WRITE_BACK" "$T44_MOUNT_LOG"
fi


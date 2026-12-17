# t44_unmount — idempotent unmount of the T44 mount, safe to call twice.
# Ordering matters in dv_cleanup (lib/runscope.sh): a FUSE mount inside WORKDIR must come down
# BEFORE `rm -rf "$WORKDIR"`, or the recursive delete walks into a live mount and
# starts issuing S3 deletes through it (or wedges on a stale handle).
t44_unmount() {
    [[ -n "${T44_MOUNT_DIR:-}" ]] || return 0
    grep -q " ${T44_MOUNT_DIR} fuse" /proc/mounts 2>/dev/null || return 0
    umount "$T44_MOUNT_DIR" 2>/dev/null \
        || fusermount -u "$T44_MOUNT_DIR" 2>/dev/null \
        || echo "  T44 cleanup: WARNING could not unmount ${T44_MOUNT_DIR} — unmount it manually before the next run"
}

# dv_cleanup_groups — each group's own exit hook, then the T44 unmount. dv_cleanup (lib/runscope.sh) calls it first,
# before the ledger walk, the cache_rules.json restore, the run-scope purge and the removal of WORKDIR.
dv_cleanup_groups() {
    # T64 restores the shared config and drops the pinned proxy's rotation enable likewise.
    declare -F t64_restore_on_exit >/dev/null && t64_restore_on_exit
    # T68 removes every version of its keys (a versioned bucket keeps them after `aws s3 rm`).
    declare -F t68_cleanup_on_exit >/dev/null && t68_cleanup_on_exit
    # A layer's T70 arm releases any lock it holds (t70_release_holds); then T70 removes every version of its keys.
    declare -F t70_release_holds >/dev/null && t70_release_holds
    declare -F t70_cleanup_on_exit >/dev/null && t70_cleanup_on_exit
    # The staging helpers release a layer's lock holds, then remove every version under STG_PURGE_PREFIXES.
    declare -F stg_cleanup_on_exit >/dev/null && stg_cleanup_on_exit
    # T79 empties and deletes its twenty buckets.
    declare -F t79_cleanup_on_exit >/dev/null && t79_cleanup_on_exit
    # T83 unmounts its Mountpoint reader (inside WORKDIR, so before the rm below).
    declare -F t83_cleanup_on_exit >/dev/null && t83_cleanup_on_exit
    # T58 restores the shared config and restarts the pinned proxy if it still runs the checkpoint.
    declare -F t58_cleanup_on_exit >/dev/null && t58_cleanup_on_exit
    # T89 restores the shared config and the pinned proxy's configuration, then deletes its bucket.
    declare -F t89_cleanup_on_exit >/dev/null && t89_cleanup_on_exit
    t44_unmount
}


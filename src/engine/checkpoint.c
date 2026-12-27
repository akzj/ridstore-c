#include "storage/admission.h"
#include "engine/internal.h"
#include "mapping/backend.h"
#include "mapping/mapping.h"
#include "engine/runtime.h"
#include "transaction/commit.h"
#include "storage/manifest.h"
#include "storage/log.h"
#include "base/io.h"

/* Enter and return holding the state write lock. Release the lock while waiting
 * so a builder can install its manifest or the writer can publish its group. */
void rsi_wait_for_snapshot_locked(rs_store *s) {
    while ((s->maintenance.building || s->writer.io_active || rsi_commit_count(s)) && !rsi_failed(s)) {
        s->maintenance.waiters++;
        pthread_mutex_lock(&s->control);
        pthread_rwlock_unlock(&s->lock);
        rs_test_point("checkpoint-wait");
        pthread_cond_wait(&s->maintenance.thaw, &s->control);
        pthread_mutex_unlock(&s->control);
        pthread_rwlock_wrlock(&s->lock);
        s->maintenance.waiters--;
    }
}

/* GC has verified that no live or pending address points to exclude.
 * Build a durable root without that dependency. Never mutate the directory. */
static rs_result checkpoint(rs_store *s, uint32_t exclude, bool reuse_only) {
    rsi_wait_for_snapshot_locked(s);
    if (rsi_failed(s))
        return RS_IO;
    /* Even a superseded post-cut Commit can replay a pre-cut PUT. */
    if (exclude && exclude < (s->index.base.cut >> 32) && s->index.seq == s->index.base.covered)
        return RS_OK;
    if (reuse_only)
        return RS_NO_SPACE;
    if (s->index.base.generation == UINT64_MAX)
        return RS_LIMIT;
    /* Reclaim stale files before checking free space for the next root. */
    rs_result e = rsi_mapping_retry_cleanup(&s->index);
    if (e)
        return e;
    uint64_t bytes = rsi_backend_bytes(&s->index.base, s->index.active.used);
    e = rsi_space(s, true, s->log.buffered + PREFIX + bytes + CURRENT_BYTES + 4096);
    if (e)
        return e;
    map_candidate candidate = {.next = {.cut = rsi_address(s->log.seg, s->log.end),
                                        .reserved_rid = s->ids.rid_high,
                                        .reserved_bid = s->ids.bid_high}};
    e = rsi_mapping_prepare(&s->index, &candidate);
    if (e)
        return e;
    if (rsi_drain(s, true)) {
        rsi_mapping_discard(&candidate);
        return RS_IO;
    }
    rsi_mapping_freeze(&s->index);
    s->maintenance.building = true;
    pthread_rwlock_unlock(&s->lock);
    rs_test_point("frozen");
    uint64_t started = rsi_now_ns();
    e = rsi_mapping_build(&s->index, &candidate, exclude);
    uint64_t build_ns = rsi_elapsed_ns(started);
    /* Drain old-root readers without blocking ordinary commits. Once we
     * hold both locks, no reader can race retirement of borrowed runs. */
    if (!e) {
        rs_test_point("before-root-lock");
        pthread_rwlock_wrlock(&s->root);
    }
    bool root_locked = !e;
    pthread_rwlock_wrlock(&s->lock);
    s->maintenance.building = false;
    rsi_snapshot_wake_locked(s);
    if (rsi_failed(s))
        e = RS_IO;

    /* Only rebase the snapshot fields: segment rotation may have advanced
     * while the builder ran. Keep the old fd and directory until install. */
    started = rsi_now_ns();
    if (!e)
        e = rsi_install(s, &candidate.next);
    if (e) {
        if (root_locked)
            pthread_rwlock_unlock(&s->root);
        rsi_mapping_discard(&candidate);
        /* A frozen layer may still be needed for reads. Fail closed and
         * let replay reconstruct both layers from the last valid cut. */
        rsi_fail(s, e);
        return e;
    }

    /* The durable root is now authoritative. Publishing it cannot fail. */
    s->maintenance.install_ns += rsi_elapsed_ns(started);
    s->maintenance.build_ns += build_ns;
    rsi_mapping_publish(&s->index, &candidate);
    pthread_rwlock_unlock(&s->root);
    s->maintenance.checkpoints++;
    return RS_OK;
}

rs_result rsi_checkpoint_locked(rs_store *s) {
    return checkpoint(s, 0, false);
}

rs_result rsi_checkpoint_exclude_locked(rs_store *s, uint32_t id, bool reuse_only) {
    if (!id || id >= s->log.seg)
        return RS_INVALID;
    return checkpoint(s, id, reuse_only);
}

rs_result rs_checkpoint(rs_store *s) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance.serial);
    pthread_rwlock_wrlock(&s->lock);
    rs_result e = rsi_checkpoint_locked(s);
    pthread_rwlock_unlock(&s->lock);
    pthread_mutex_unlock(&s->maintenance.serial);
    return e;
}

#include "storage/admission.h"
#include "storage/segment_cache.h"
#include "engine/internal.h"
#include "mapping/backend.h"
#include "mapping/mapping.h"
#include "engine/runtime.h"
#include "storage/manifest.h"
#include "storage/log.h"
#include "base/io.h"
#include "base/budget.h"
#include <unistd.h>

/* Enter and return holding the state write lock. Release the lock while waiting
 * so a builder can install its manifest or the writer can publish its group. */
void rsi_wait_for_snapshot_locked(rs_store *s) {
    while ((s->maintenance.building || s->writer.io_active) && !s->failed) {
        pthread_mutex_lock(&s->control);
        pthread_rwlock_unlock(&s->lock);
        rs_test_point("checkpoint-wait");
        while (s->maintenance.building || s->writer.io_active)
            pthread_cond_wait(&s->maintenance.thaw, &s->control);
        pthread_mutex_unlock(&s->control);
        pthread_rwlock_wrlock(&s->lock);
        if (s->failed)
            return;
    }
}

static bool can_retire(rs_store *s, uint32_t id) {
    segment_entry *entry = rsi_segment_find(&s->segments, id);
    return entry && id < s->log.seg && !entry->live && !entry->pending;
}

/* CURRENT is durable before either the directory or the file changes. */
static rs_result remove_segment(rs_store *s, uint32_t retire) {
    rsi_segment_retire(&s->segments, retire);
    s->maintenance.reclaimed++;
    char path[32];
    rsi_segment_name(path, retire);
    rs_test_point("before-unlink");
    if (unlinkat(s->dir, path, 0) || rsi_flush(s->dir))
        return RS_IO;
    return RS_OK;
}

rs_result rsi_checkpoint_locked(rs_store *s, uint32_t retire) {
    rsi_wait_for_snapshot_locked(s);
    if (s->failed)
        return RS_IO;
    if (retire && !can_retire(s, retire))
        return RS_BUSY;
    /* A later Commit can reference a pre-cut Put even if another Commit
     * superseded it. Only reuse the cut when replay has no Commits. */
    if (retire && retire < (s->index.base.cut >> 32) && s->index.seq == s->index.base.covered) {
        rs_result e =
            rsi_space(s, true, rsi_manifest_payload(s->log.seg, s->segments.count) + 4096);
        if (e)
            return e;
        e = rsi_install(s, retire, &s->index.base);
        if (e) {
            s->failed = true;
            return e;
        }
        return remove_segment(s, retire);
    }
    if (s->index.base.generation == UINT64_MAX)
        return RS_LIMIT;
    uint64_t bytes = rsi_backend_bytes(&s->index.base, s->index.active.used);
    rs_result e = rsi_space(s, true,
                            s->log.buffered + PREFIX + bytes +
                                rsi_manifest_payload(s->log.seg, s->segments.count) + 4096);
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
    pthread_mutex_lock(&s->control);
    s->maintenance.building = true;
    pthread_mutex_unlock(&s->control);
    pthread_rwlock_unlock(&s->lock);
    rs_test_point("frozen");
    uint64_t started = rsi_now_ns();
    e = rsi_mapping_build(&s->index, &candidate, retire);
    uint64_t build_ns = rsi_elapsed_ns(started);
    /* Drain old-root readers without blocking ordinary commits. Once we
     * hold both locks, no reader can race retirement of borrowed runs. */
    if (!e) {
        rs_test_point("before-root-lock");
        pthread_rwlock_wrlock(&s->root);
    }
    bool root_locked = !e;
    pthread_rwlock_wrlock(&s->lock);
    pthread_mutex_lock(&s->control);
    s->maintenance.building = false;
    pthread_cond_broadcast(&s->maintenance.thaw);
    pthread_mutex_unlock(&s->control);
    if (s->failed)
        e = RS_IO;

    /* Only rebase the snapshot fields: segment rotation may have advanced
     * while the builder ran. Keep the old fd and directory until install. */
    if (!e && retire && !can_retire(s, retire))
        e = RS_BUSY;
    started = rsi_now_ns();
    if (!e)
        e = rsi_install(s, retire, &candidate.next);
    if (e) {
        if (root_locked)
            pthread_rwlock_unlock(&s->root);
        rsi_mapping_discard(&candidate);
        /* A frozen layer may still be needed for reads. Fail closed and
         * let replay reconstruct both layers from the last valid cut. */
        s->failed = true;
        return e;
    }

    /* The durable root is now authoritative. Publishing it cannot fail. */
    s->maintenance.install_ns += rsi_elapsed_ns(started);
    s->maintenance.build_ns += build_ns;
    rsi_mapping_publish(&s->index, &candidate);
    pthread_rwlock_unlock(&s->root);
    s->maintenance.checkpoints++;
    return retire ? remove_segment(s, retire) : RS_OK;
}

rs_result rs_checkpoint(rs_store *s) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance.serial);
    pthread_rwlock_wrlock(&s->lock);
    rs_result e = rsi_checkpoint_locked(s, 0);
    pthread_rwlock_unlock(&s->lock);
    pthread_mutex_unlock(&s->maintenance.serial);
    return e;
}

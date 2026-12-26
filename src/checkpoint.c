#include "internal.h"
#include "snapshot.h"
#include "runtime.h"
#include "batch.h"
#include "manifest.h"
#include "log.h"
#include "io.h"
#include "budget.h"
#include <unistd.h>

/* Enter and return holding the state write lock. Release the lock while waiting
 * so a builder can install its manifest or the writer can publish its group. */
void rsi_wait_for_snapshot_locked(rs_store *s) {
    while ((s->maintenance.building || s->writer.syncing) && !s->failed) {
        pthread_mutex_lock(&s->control);
        pthread_rwlock_unlock(&s->lock);
        rs_test_point("checkpoint-wait");
        while (s->maintenance.building || s->writer.syncing)
            pthread_cond_wait(&s->maintenance.thaw, &s->control);
        pthread_mutex_unlock(&s->control);
        pthread_rwlock_wrlock(&s->lock);
        if (s->failed)
            return;
    }
}

static bool can_retire(rs_store *s, uint32_t id) {
    segment_entry *entry = rsi_segment_find(&s->segments, id);
    return entry && id < s->log.seg && !entry->live && !rsi_batch_pins(s, id);
}

/* CURRENT is durable before either the directory or the file changes. */
static rs_result remove_segment(rs_store *s, uint32_t retire) {
    rsi_segment_retire(s, retire);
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
    if (retire && retire < (s->base.cut >> 32) && s->index.seq == s->base.covered) {
        rs_result e =
            rsi_space(s, true, rsi_manifest_payload(s->log.seg, s->segments.count) + 4096);
        if (e)
            return e;
        e = rsi_install(s, retire);
        if (e) {
            s->failed = true;
            return e;
        }
        return remove_segment(s, retire);
    }
    if (s->base.generation == UINT64_MAX)
        return RS_LIMIT;
    uint64_t max_pages = s->base.pages + (s->index.active.used + ITEMS - 1) / ITEMS;
    if (max_pages > UINT32_MAX)
        return RS_LIMIT;
    rs_result e = rsi_space(s, true,
                            PREFIX + max_pages * PAGE +
                                rsi_manifest_payload(s->log.seg, s->segments.count) + 4096);
    if (e)
        return e;
    snapshot_state next = {.fd = -1,
                           .generation = s->base.generation + 1,
                           .covered = s->index.seq,
                           .cut = rsi_address(s->log.seg, s->log.end),
                           .reserved_rid = s->ids.rid_high,
                           .reserved_bid = s->ids.bid_high};
    e = rsi_snapshot_directory(s, &next, max_pages);
    if (e)
        return e;
    entry *delta = rsi_alloc(s, s->index.active.used + 1, sizeof(entry));
    if (!delta) {
        rsi_free(next.first);
        return RS_NOMEM;
    }
    if (rsi_drain(s, true)) {
        rsi_free(next.first);
        rsi_free(delta);
        return RS_IO;
    }

    s->index.frozen = s->index.active;
    s->index.active = (delta_table){0};
    pthread_mutex_lock(&s->control);
    s->maintenance.building = true;
    pthread_mutex_unlock(&s->control);
    snapshot_input input = {.dir = s->dir,
                            .uuid = s->format.uuid,
                            .base = &s->base,
                            .frozen = &s->index.frozen,
                            .retire = retire};
    if (max_pages >= SNAPSHOT_BATCH_PAGES)
        input.output = rsi_alloc(s, SNAPSHOT_BATCH_PAGES, PAGE);
    pthread_rwlock_unlock(&s->lock);
    rs_test_point("frozen");

    e = rsi_snapshot_build(&input, delta, &next);
    rsi_free(input.output);
    rsi_free(delta);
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
    snapshot_state old = s->base;
    if (!e) {
        s->base = next;
        e = rsi_install(s, retire);
        if (e) {
            s->base = old;
        }
    }
    if (e) {
        if (next.fd >= 0)
            close(next.fd);
        rsi_free(next.first);
        /* A frozen layer may still be needed for reads. Fail closed and
         * let replay reconstruct both layers from the last valid cut. */
        s->failed = true;
        return e;
    }

    if (old.fd >= 0) {
        char path[32];
        rsi_snapshot_name(path, old.generation);
        close(old.fd);
        unlinkat(s->dir, path, 0);
    }
    rsi_free(old.first);
    rsi_free(s->index.frozen.items);
    s->index.frozen = (delta_table){0};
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

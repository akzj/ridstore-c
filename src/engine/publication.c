#include "engine/publication.h"
#include "engine/runtime.h"
#include "transaction/commit.h"
#include "storage/flusher.h"
#include "storage/log.h"
#include <assert.h>

void rsi_publication_stats(const rs_store *s, rs_stats *out) {
    const publication_state *p = &s->publication;
    out->sync_groups = p->sync_groups;
    out->synced_batches = p->synced_batches;
    out->idle_published_batches = p->idle_published_batches;
    out->group_sync_ns = p->sync_ns;
    out->group_sync_max_ns = p->sync_max_ns;
}

void rsi_publication_add(rs_store *s, reply *ack) {
    unsigned n = rsi_commit_count(s);
    assert(n && n <= COMMIT_GROUP_LIMIT);
    pending_commit *last = s->publication.entries + n - 1;
    if (!ack->rc) {
        *last = (pending_commit){rsi_address(s->log.seg, s->log.end), ack};
    } else {
        /* A rejection may depend on a still invisible predecessor. */
        ack->next = last->acks;
        last->acks = ack;
    }
}

reply *rsi_publication_collect(rs_store *s, flush_result f) {
    publication_state *p = &s->publication;
    p->sync_groups = f.groups;
    p->sync_ns = f.ns;
    p->sync_max_ns = f.max_ns;
    if (f.failed)
        rsi_fail(s, RS_IO);
    /* A seal or ID reservation may have synced commits Flusher has never
     * seen. Compare both log ends before resolving a failed suffix. */
    if (s->log.synced_end > f.durable)
        f.durable = s->log.synced_end;
    unsigned n = rsi_commit_count(s), durable = 0;
    while (durable < n && p->entries[durable].end <= f.durable)
        durable++;
    if (durable) {
        rs_test_point("after-commit-sync");
        rsi_commit_publish(s, durable);
        p->synced_batches += durable;
    }
    unsigned count = durable;
    if (rsi_failed(s) && durable < n) {
        rsi_commit_release(s);
        count = n;
    }
    if (!count)
        return NULL;
    reply *replies = NULL;
    for (unsigned i = 0; i < count; i++) {
        reply *ack = p->entries[i].acks;
        while (ack) {
            reply *next = ack->next;
            if (i >= durable && !ack->rc)
                ack->rc = RS_UNKNOWN;
            ack->next = replies;
            replies = ack;
            ack = next;
        }
    }
    memmove(p->entries, p->entries + count, (n - count) * sizeof *p->entries);
    if (count == n)
        rsi_snapshot_wake_locked(s);
    return replies;
}

/* Fences and errors have to settle replies inside the current drain. */
static void settle(rs_store *s) {
    flush_result result = rsi_flusher_collect(s);
    rsi_channel_notify(rsi_publication_collect(s, result));
}

void rsi_publication_submit(rs_store *s) {
    publication_state *p = &s->publication;
    unsigned n = rsi_commit_count(s);
    if (!n)
        return;
    uint64_t target = p->entries[n - 1].end;
    if (!rsi_failed(s) && target > p->requested) {
        rs_test_point("before-commit-sync");
        if (!rsi_write_tail(s)) {
            rsi_flusher_request(s, s->log.fd, target);
            p->requested = target;
        }
    }
    if (rsi_failed(s))
        settle(s);
}

void rsi_publication_fence(rs_store *s) {
    rsi_publication_submit(s);
    if (!rsi_commit_count(s))
        return;
    rsi_writer_io_begin(s);
    rsi_flusher_wait(s);
    rs_test_point("fence-wait");
    rsi_writer_io_end(s);
    settle(s);
    assert(!rsi_commit_count(s));
}

/* Under control. Leave a busy Writer in charge, especially if another
 * physical sync can start immediately. Errors always go through Writer. */
static bool can_publish(const rs_store *s) {
    return rsi_channel_idle_locked(s) && rsi_flusher_caught_up_locked(s);
}

/* The Writer may wake and take the completion while control is dropped.
 * Recheck under both locks before claiming it. Never wait on a Writer
 * which might itself be waiting for the next physical sync. */
static void try_publish(rs_store *s) {
    pthread_mutex_unlock(&s->control);
    rs_test_point("idle-candidate");
    bool locked = !pthread_rwlock_trywrlock(&s->lock);
    pthread_mutex_lock(&s->control);
    if (!locked) {
        rs_test_point("idle-lock-missed");
        return;
    }
    if (!can_publish(s)) {
        pthread_rwlock_unlock(&s->lock);
        return;
    }
    flush_result result = rsi_flusher_collect_locked(s);
    pthread_mutex_unlock(&s->control);
    uint64_t before = s->publication.synced_batches;
    reply *ready = rsi_publication_collect(s, result);
    s->publication.idle_published_batches += s->publication.synced_batches - before;
    pthread_rwlock_unlock(&s->lock);
    rsi_channel_notify(ready);
    pthread_mutex_lock(&s->control);
}

void *rsi_sync_main(void *arg) {
    rs_store *s = arg;
    pthread_mutex_lock(&s->control);
    while (rsi_flusher_step_locked(s)) {
        if (can_publish(s))
            try_publish(s);
        if (rsi_flusher_ready_locked(s))
            rsi_channel_wake_locked(s);
    }
    pthread_mutex_unlock(&s->control);
    return NULL;
}

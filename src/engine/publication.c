#include "engine/publication.h"
#include "engine/runtime.h"
#include "transaction/commit.h"
#include "storage/flusher.h"
#include "storage/log.h"
#include <assert.h>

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
    s->writer.sync_groups = f.groups;
    s->writer.sync_ns = f.ns;
    s->writer.sync_max_ns = f.max_ns;
    if (f.failed)
        s->failed = true;
    unsigned n = rsi_commit_count(s), count = 0;
    while (count < n && p->entries[count].end <= f.durable)
        count++;
    if (s->failed) {
        rsi_commit_release(s);
        count = n;
    } else if (count) {
        rs_test_point("after-commit-sync");
        rsi_commit_publish(s, count);
        s->writer.synced_batches += count;
    }
    if (!count)
        return NULL;
    reply *replies = NULL;
    for (unsigned i = 0; i < count; i++) {
        reply *ack = p->entries[i].acks;
        while (ack) {
            reply *next = ack->next;
            if (s->failed && !ack->rc)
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
    rsi_channel_notify(s, rsi_publication_collect(s, result));
}

void rsi_publication_submit(rs_store *s) {
    publication_state *p = &s->publication;
    unsigned n = rsi_commit_count(s);
    if (!n)
        return;
    uint64_t target = p->entries[n - 1].end;
    if (!s->failed && target > p->requested) {
        rs_test_point("before-commit-sync");
        if (!rsi_write_tail(s)) {
            rsi_flusher_request(s, s->log.fd, target);
            p->requested = target;
        }
    }
    if (s->failed)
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
    const flusher_state *f = &s->flusher;
    return s->writer.parked && !s->writer.queued && !s->writer.stop && f->completion &&
           !f->failed && f->durable == f->requested;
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
    uint64_t before = s->writer.synced_batches;
    reply *ready = rsi_publication_collect(s, result);
    s->writer.idle_published_batches += s->writer.synced_batches - before;
    pthread_rwlock_unlock(&s->lock);
    pthread_mutex_lock(&s->control);
    rsi_channel_notify_locked(ready);
}

void *rsi_sync_main(void *arg) {
    rs_store *s = arg;
    pthread_mutex_lock(&s->control);
    while (rsi_flusher_step_locked(s)) {
        if (can_publish(s))
            try_publish(s);
        if (s->flusher.completion && s->writer.parked)
            pthread_cond_signal(&s->writer.ready);
    }
    pthread_mutex_unlock(&s->control);
    return NULL;
}

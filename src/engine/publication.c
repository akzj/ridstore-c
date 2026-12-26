#include "engine/publication.h"
#include "transaction/commit.h"
#include "storage/flusher.h"
#include "storage/log.h"
#include <assert.h>

/* Both locks protect transitions so checkpoint waiters can drop state. */
static void pending(rs_store *s, bool value) {
    pthread_mutex_lock(&s->control);
    s->writer.pending = value;
    if (!value)
        pthread_cond_broadcast(&s->maintenance.thaw);
    pthread_mutex_unlock(&s->control);
}

void rsi_publication_add(rs_store *s, publication *p, reply *ack) {
    unsigned n = rsi_commit_count(s);
    assert(n && n <= COMMIT_GROUP_LIMIT);
    pending_commit *last = p->entries + n - 1;
    if (!ack->rc) {
        if (n == 1)
            pending(s, true);
        *last = (pending_commit){rsi_address(s->log.seg, s->log.end), ack};
    } else {
        /* A rejection may depend on a still invisible predecessor. */
        ack->next = last->acks;
        last->acks = ack;
    }
}

void rsi_publication_collect(rs_store *s, publication *p) {
    flush_result f = rsi_flusher_collect(s);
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
        return;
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
        pending(s, false);
    rsi_channel_notify(s, replies);
}

void rsi_publication_submit(rs_store *s, publication *p) {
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
        rsi_publication_collect(s, p);
}

void rsi_publication_fence(rs_store *s, publication *p) {
    rsi_publication_submit(s, p);
    if (!rsi_commit_count(s))
        return;
    rsi_writer_io_begin(s);
    rsi_flusher_wait(s);
    rs_test_point("fence-wait");
    rsi_writer_io_end(s);
    rsi_publication_collect(s, p);
    assert(!rsi_commit_count(s));
}

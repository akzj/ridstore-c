#include "internal.h"
#include "runtime.h"
#include "channel.h"
#include "history.h"
#include "batch.h"
#include "budget.h"
#include "log.h"
#include "io.h"
#include <assert.h>

typedef struct {
    reply *pending[COMMIT_GROUP_LIMIT];
} commit_group;

/* No checkpoint may freeze a cut between writing Commit and publishing its
 * mapping. During a snapshot build retain the original locked sync path. */
static rs_result flush_group(rs_store *s) {
    if (s->maintenance.building)
        return rsi_drain(s, true);
    if (s->failed)
        return RS_IO;
    pthread_mutex_lock(&s->control);
    s->writer.syncing = true;
    pthread_mutex_unlock(&s->control);
    rs_test_point("writer-lock-end");
    pthread_rwlock_unlock(&s->lock);
    rs_result e = rsi_log_transfer(&s->log, true);
    rs_test_point("publish-wait");
    pthread_rwlock_wrlock(&s->lock);
    rs_test_point("writer-lock-start");
    pthread_mutex_lock(&s->control);
    s->writer.syncing = false;
    pthread_cond_broadcast(&s->maintenance.thaw);
    pthread_mutex_unlock(&s->control);
    return rsi_log_complete(s, e);
}

static void sync_group(rs_store *s, commit_group *g) {
    if (!s->txn.staged)
        return;
    rs_test_point("before-commit-sync");
    uint64_t start = rsi_now_ns();
    if (flush_group(s)) {
        for (unsigned i = 0; i < s->txn.staged; i++) {
            assert(g->pending[i]);
            g->pending[i]->rc = RS_UNKNOWN;
        }
        rsi_batch_unstage(s);
    } else {
        uint64_t elapsed = rsi_elapsed_ns(start);
        s->writer.sync_ns += elapsed;
        if (elapsed > s->writer.sync_max_ns)
            s->writer.sync_max_ns = elapsed;
        s->writer.synced_batches += s->txn.staged;
        rs_test_point("after-commit-sync");
        rsi_batch_publish(s);
        s->writer.sync_groups++;
    }
}

static rs_result stage(rs_store *s, commit_group *g, rs_batch *b, reply *ack) {
    size_t n = rsi_batch_size(b);
    size_t staged = s->txn.ends[s->txn.staged] / 16;
    /* Bound the entire group by the existing Commit scratch buffer. */
    if (n + staged > s->format.max_changes ||
        n + staged > s->format.delta_limit - s->index.active.used)
        sync_group(s, g);
    if (n > s->format.delta_limit - s->index.active.used) {
        rsi_wait_for_snapshot_locked(s);
        if (s->failed)
            return RS_IO;
        if (n > s->format.delta_limit - s->index.active.used) {
            rs_result e = rsi_checkpoint_locked(s, 0);
            if (e)
                return e;
        }
    }
    rs_result e = rsi_batch_stage(b, &ack->value);
    if (!e)
        g->pending[s->txn.staged - 1] = ack;
    return e;
}

static rs_result execute(rs_store *s, commit_group *g, space_sample *sample, const request *j,
                         const void *data) {
    rs_batch *b = j->batch;
    switch (j->op) {
    case BEGIN:
    case BEGIN_RELOCATION:
        return rsi_batch_begin(s, &j->ack->batch, j->op == BEGIN_RELOCATION);
    case CANCEL:
        return rsi_batch_abort(b);
    default:
        break;
    }
    rs_result e = rsi_batch_error(b);
    if (!e && s->failed)
        e = RS_IO;
    if (j->op == SUBMIT) {
        assert(j->ack);
        if (!e)
            e = stage(s, g, b, j->ack);
        if (e && e != RS_UNKNOWN)
            rsi_remember(s, rs_batch_id(b), 0);
        rsi_batch_finish(b);
        return e;
    }
    if (e)
        return e;
    switch (j->op) {
    case ALLOCATE:
        return rsi_batch_allocate(b, (uint32_t)j->arg, &j->ack->value);
    case WRITE:
        return rsi_batch_put(b, j->id, data, j->len, sample);
    case DELETE_ID:
        return rsi_batch_delete(b, j->id);
    case EXPECT:
        return rsi_batch_expect(b, j->id, j->arg);
    case MOVE:
        e = rsi_batch_put(b, j->id, data, j->len, sample);
        return e ? e : rsi_batch_expect(b, j->id, j->arg);
    case BARRIER:
        return RS_OK;
    default:
        return RS_INVALID;
    }
}

static void process(rs_store *s, const channel_view *view) {
    /* Replies live only for this drain. No staged group may cross drains. */
    assert(!s->txn.staged);
    commit_group group = {0};
    space_sample sample = {0};
    for (unsigned i = 0; i < view->count; i++) {
        const channel_block *block = view->blocks[i];
        const uint8_t *data = (const uint8_t *)block->items + block->top + block->bytes;
        for (size_t k = 0; k < block->count; k++) {
            const request *j = &block->items[k];
            data -= j->len;
            rs_result e = execute(s, &group, &sample, j, data);
            if (j->ack)
                j->ack->rc = e;
            else if (e)
                rsi_batch_fail(j->batch, e);
            if (s->txn.staged == COMMIT_GROUP_LIMIT)
                sync_group(s, &group);
        }
    }
    sync_group(s, &group);
}

static bool expired(struct timespec end) {
    struct timespec t = rsi_after_ms(0);
    return t.tv_sec > end.tv_sec || (t.tv_sec == end.tv_sec && t.tv_nsec >= end.tv_nsec);
}

void *rsi_writer_main(void *arg) {
    rs_store *s = arg;
    bool armed = false;
    struct timespec deadline = {0};
    channel_view view;
    while (rsi_channel_take(s, &view, armed ? &deadline : NULL)) {
        if (view.count)
            rs_test_point("writer-drained");
        rs_test_point("drain-wait");
        pthread_rwlock_wrlock(&s->lock);
        rs_test_point("writer-lock-start");
        if (s->log.buffered && expired(s->log.deadline))
            rsi_drain(s, false);
        if (view.count)
            process(s, &view);
        armed = s->log.buffered && !s->failed;
        deadline = s->log.deadline;
        rs_test_point("writer-lock-end");
        pthread_rwlock_unlock(&s->lock);
        if (view.count)
            rsi_channel_release(s, &view);
    }
    return NULL;
}

/* A synchronous caller owns its response until the writer releases the view.
 * No pointer into a caller's stack is retained by an asynchronous request. */
static rs_result call(rs_store *s, request req, const void *data, rs_batch **out, uint64_t *value) {
    reply ack = {.ready = PTHREAD_COND_INITIALIZER};
    req.ack = &ack;
    rs_result e = rsi_channel_send(s, req, data);
    pthread_cond_destroy(&ack.ready);
    if (out)
        *out = ack.batch;
    if (!e && value)
        *value = ack.value;
    return e;
}
rs_result rs_begin(rs_store *s, rs_batch **out) {
    if (!out)
        return RS_INVALID;
    if (s && rsi_batch_try_begin(s, out))
        return RS_OK;
    return call(s, (request){.op = BEGIN}, NULL, out, NULL);
}
rs_result rsi_relocation_begin(rs_store *s, rs_batch **out) {
    return call(s, (request){.op = BEGIN_RELOCATION}, NULL, out, NULL);
}
rs_result rsi_relocation_put(rs_batch *b, uint64_t id, uint64_t old, const void *data, size_t n) {
    if (n > UINT32_MAX)
        return RS_LIMIT;
    return call(rsi_batch_store(b),
                (request){.op = MOVE, .batch = b, .id = id, .arg = old, .len = (uint32_t)n}, data,
                NULL, NULL);
}
rs_result rs_allocate(rs_batch *b, uint64_t *id) {
    return rs_allocate_range(b, 1, id);
}
rs_result rs_allocate_range(rs_batch *b, uint32_t count, uint64_t *first) {
    if (!b || !first || !count)
        return RS_INVALID;
    return call(rsi_batch_store(b), (request){.op = ALLOCATE, .batch = b, .arg = count}, NULL, NULL,
                first);
}
rs_result rs_put(rs_batch *b, uint64_t id, const void *data, size_t n) {
    if (!b || !id || (n && !data))
        return RS_INVALID;
    if (n > UINT32_MAX)
        return RS_LIMIT;
    return rsi_channel_send(rsi_batch_store(b),
                            (request){.op = WRITE, .batch = b, .id = id, .len = (uint32_t)n}, data);
}
rs_result rs_delete(rs_batch *b, uint64_t id) {
    if (!id)
        return RS_INVALID;
    return rsi_channel_send(rsi_batch_store(b), (request){.op = DELETE_ID, .batch = b, .id = id},
                            NULL);
}
rs_result rs_expect(rs_batch *b, uint64_t id, const rs_token *t) {
    rs_store *s = rsi_batch_store(b);
    if (!s || !id || (t && (!t->addr || memcmp(s->format.uuid, t->store, 16))))
        return RS_INVALID;
    return rsi_channel_send(
        s, (request){.op = EXPECT, .batch = b, .id = id, .arg = t ? t->addr : 0}, NULL);
}
rs_result rs_batch_wait(rs_batch *b) {
    return call(rsi_batch_store(b), (request){.op = BARRIER, .batch = b}, NULL, NULL, NULL);
}
rs_result rs_abort(rs_batch *b) {
    return call(rsi_batch_store(b), (request){.op = CANCEL, .batch = b}, NULL, NULL, NULL);
}
rs_result rs_commit(rs_batch *b, uint64_t *seq) {
    return call(rsi_batch_store(b), (request){.op = SUBMIT, .batch = b}, NULL, NULL, seq);
}

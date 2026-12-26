#include "storage/admission.h"
#include "engine/internal.h"
#include "engine/runtime.h"
#include "engine/channel.h"
#include "transaction/commit.h"
#include "transaction/batch.h"
#include "base/budget.h"
#include "storage/log.h"
#include "base/io.h"
#include <assert.h>

typedef struct {
    reply *pending[COMMIT_GROUP_LIMIT];
} group_replies;

/* The Writer owns the immutable tail until it reacquires the state lock.
 * Keep checkpoints out of both early writes and commit synchronization.
 * An existing builder can install a new root, so stay locked in that case. */
static rs_result flush_tail(rs_store *s, bool sync) {
    if (s->maintenance.building)
        return rsi_drain(s, sync);
    if (s->failed)
        return RS_IO;
    pthread_mutex_lock(&s->control);
    s->writer.syncing = true;
    pthread_mutex_unlock(&s->control);
    rs_test_point("writer-lock-end");
    pthread_rwlock_unlock(&s->lock);
    rs_result e = rsi_log_transfer(&s->log, sync);
    rs_test_point(sync ? "publish-wait" : "tail-wait");
    pthread_rwlock_wrlock(&s->lock);
    rs_test_point("writer-lock-start");
    pthread_mutex_lock(&s->control);
    s->writer.syncing = false;
    pthread_cond_broadcast(&s->maintenance.thaw);
    pthread_mutex_unlock(&s->control);
    return rsi_log_complete(s, e);
}

static void sync_group(rs_store *s, group_replies *g) {
    if (!rsi_commit_count(s))
        return;
    rs_test_point("before-commit-sync");
    uint64_t start = rsi_now_ns();
    if (flush_tail(s, true)) {
        for (unsigned i = 0; i < rsi_commit_count(s); i++) {
            assert(g->pending[i]);
            g->pending[i]->rc = RS_UNKNOWN;
        }
        rsi_commit_release(s);
    } else {
        uint64_t elapsed = rsi_elapsed_ns(start);
        s->writer.sync_ns += elapsed;
        if (elapsed > s->writer.sync_max_ns)
            s->writer.sync_max_ns = elapsed;
        s->writer.synced_batches += rsi_commit_count(s);
        rs_test_point("after-commit-sync");
        rsi_commit_publish(s);
        s->writer.sync_groups++;
    }
}

static rs_result stage(rs_store *s, group_replies *g, rs_batch *b, reply *ack) {
    size_t n = rsi_batch_size(b);
    if (!rsi_commit_fits(s, n))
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
        g->pending[rsi_commit_count(s) - 1] = ack;
    return e;
}

static rs_result execute(rs_store *s, group_replies *g, space_sample *sample, const request *j,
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
        rsi_batch_finish(b, e);
        return e;
    }
    if (e)
        return e;
    switch (j->op) {
    case ALLOCATE:
        return rsi_batch_allocate(b, (uint32_t)j->arg, &j->ack->value);
    case WRITE:
    case MOVE:
        e = rsi_batch_put(b, j->id, data, j->len, sample);
        /* The batch now owns the pending reference, even if transfer fails. */
        if (!e && s->log.buffered >= s->options.buffer_bytes)
            e = flush_tail(s, false);
        if (!e && j->op == MOVE)
            e = rsi_batch_expect(b, j->id, j->arg);
        return e;
    case DELETE_ID:
        return rsi_batch_delete(b, j->id);
    case EXPECT:
        return rsi_batch_expect(b, j->id, j->arg);
    case BARRIER:
        return RS_OK;
    default:
        return RS_INVALID;
    }
}

static void process(rs_store *s, const channel_view *view) {
    /* Replies live only for this drain. No staged group may cross drains. */
    assert(!rsi_commit_count(s));
    group_replies group = {0};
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
            if (rsi_commit_count(s) == COMMIT_GROUP_LIMIT)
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
            flush_tail(s, false);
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

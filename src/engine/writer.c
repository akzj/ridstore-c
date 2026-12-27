#include "storage/admission.h"
#include "engine/internal.h"
#include "engine/runtime.h"
#include "engine/channel.h"
#include "transaction/commit.h"
#include "transaction/batch.h"
#include "base/io.h"
#include "storage/log.h"
#include "engine/publication.h"
#include <assert.h>

static rs_result stage(rs_store *s, rs_batch *b, reply *ack) {
    size_t n = rsi_batch_size(b);
    if (!rsi_commit_fits(s, n)) {
        rs_test_point(rsi_commit_count(s) == COMMIT_GROUP_LIMIT ? "commit-window-full"
                                                                : "commit-budget-full");
        rsi_publication_fence(s);
        rs_test_point("group-replied");
        if (rsi_failed(s))
            return RS_IO;
    }
    if (n > s->format.delta_limit - s->index.active.used) {
        rsi_wait_for_snapshot_locked(s);
        if (rsi_failed(s))
            return RS_IO;
        if (n > s->format.delta_limit - s->index.active.used) {
            rs_result e = rsi_checkpoint_locked(s);
            if (e)
                return e;
        }
    }
    return rsi_batch_stage(b, &ack->value);
}

static rs_result execute(rs_store *s, space_sample *sample, const request *j, const void *data) {
    rs_batch *b = j->batch;
    switch (j->op) {
    case BEGIN:
    case BEGIN_RELOCATION:
        return rsi_batch_begin(s, &j->ack->batch,
                               j->op == BEGIN_RELOCATION ? BEGIN_GC : BEGIN_WRITER);
    case CANCEL:
        sample->remaining = 0;
        return rsi_batch_abort(b);
    default:
        break;
    }
    rs_result e = rsi_batch_error(b);
    if (!e && rsi_failed(s))
        e = RS_IO;
    if (e)
        return e;
    switch (j->op) {
    case ALLOCATE:
        return rsi_batch_allocate(b, (uint32_t)j->arg, &j->ack->value);
    case SUBMIT:
        return RS_OK;
    case WRITE_SUBMIT_CRC:
    case WRITE_SUBMIT:
    case WRITE_CRC:
    case WRITE:
    case MOVE: {
        bool crc = j->op == WRITE_CRC || j->op == WRITE_SUBMIT_CRC;
        const relocation_input *move = j->op == MOVE ? j->move : NULL;
        record_payload value = {move ? move->data : data, crc ? &j->payload_crc : NULL};
        e = rsi_batch_put(b, j->id, value, move ? move->len : j->len, sample);
        /* The batch now owns the pending reference, even if transfer fails. */
        if (!e && s->log.buffered >= s->options.buffer_bytes)
            e = rsi_write_tail(s);
        if (!e && move)
            e = rsi_batch_expect(b, j->id, move->expected);
        return e;
    }
    case DELETE_ID:
        return rsi_batch_delete(b, j->id, sample);
    case EXPECT:
        return rsi_batch_expect(b, j->id, j->arg);
    case BARRIER:
        return RS_OK;
    default:
        return RS_INVALID;
    }
}

static void process(rs_store *s, channel_view *view) {
    space_sample sample = {0};
    const request *j;
    while ((j = rsi_channel_next(view))) {
        rs_result e = execute(s, &sample, j, j + 1);
        if (e)
            sample.remaining = 0;
        bool submit = j->op == SUBMIT || j->op == WRITE_SUBMIT || j->op == WRITE_SUBMIT_CRC;
        /* A submission consumes the handle even if an earlier operation or
         * its final Put failed. No batch access after finish. */
        if (submit) {
            assert(j->ack);
            rs_test_point("submit-start");
            if (!e)
                e = stage(s, j->batch, j->ack);
            rsi_batch_finish(j->batch, e);
            rs_test_point("submit-end");
        }
        /* stage may publish the preceding group before staging this
         * request. Only completed requests may enter the reply list. */
        if (j->ack) {
            j->ack->rc = e;
            if (submit && rsi_commit_count(s)) {
                rsi_publication_add(s, j->ack);
            } else {
                j->ack->next = view->acks;
                view->acks = j->ack;
            }
        } else if (e)
            rsi_batch_fail(j->batch, e);
        /* No access to j or its payload after returning these bytes. */
        rsi_channel_consumed(s, view);
    }
    rs_test_point("round-end-start");
    if (s->maintenance.waiters)
        rsi_publication_fence(s);
    else
        rsi_publication_submit(s);
    rs_test_point("round-end-finish");
}

static bool expired(struct timespec end) {
    struct timespec t = rsi_after_ms(0);
    return t.tv_sec > end.tv_sec || (t.tv_sec == end.tv_sec && t.tv_nsec >= end.tv_nsec);
}

void *rsi_writer_main(void *arg) {
    rs_store *s = arg;
    bool armed = false;
    struct timespec deadline = {0};
    channel_view view = {0};
    while (rsi_channel_advance(s, &view, armed ? &deadline : NULL)) {
        if (view.available)
            rs_test_point("writer-drained");
        rs_test_point(view.completion ? "fence-wait" : "drain-wait");
        pthread_rwlock_wrlock(&s->lock);
        rs_test_point("writer-lock-start");
        if (view.completion) {
            reply *ready = rsi_publication_collect(s, view.result);
            /* With more work, reply before it can delay the prior commits.
             * Otherwise unlock state and notify while returning to sleep. */
            if (view.available || s->log.buffered) {
                rs_test_point("busy-notify-start");
                rsi_channel_notify(ready);
                rs_test_point("busy-notify-end");
            } else
                view.acks = ready;
        }
        if (s->log.buffered && expired(s->log.deadline))
            rsi_write_tail(s);
        if (view.available)
            process(s, &view);
        armed = s->log.buffered && !rsi_failed(s);
        deadline = s->log.deadline;
        rs_test_point("writer-lock-end");
        pthread_rwlock_unlock(&s->lock);
    }
    pthread_rwlock_wrlock(&s->lock);
    rsi_publication_fence(s);
    pthread_rwlock_unlock(&s->lock);
    return NULL;
}

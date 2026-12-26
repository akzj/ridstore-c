#include "engine/channel.h"
#include "base/budget.h"
#include <errno.h>

/* Requests occupy contiguous, aligned spans. If an append wraps, the
 * oldest range ends at wrap and the newer range starts at zero. Only
 * release advances head, so a Producer cannot reuse in-flight bytes. */
rs_result rsi_channel_init(rs_store *s) {
    s->writer.ring = rsi_alloc(&s->budget, 1, s->options.queue_bytes);
    return s->writer.ring ? RS_OK : RS_NOMEM;
}
void rsi_channel_destroy(rs_store *s) {
    rsi_free(s->writer.ring);
}

static request *reserve(rs_store *s, size_t cost) {
    writer_state *w = &s->writer;
    size_t end = w->wrap ? w->head : s->options.queue_bytes;
    if (cost > end - w->tail) {
        if (w->wrap || cost > w->head)
            return NULL;
        w->wrap = w->tail;
        w->tail = 0;
    }
    request *slot = (request *)(w->ring + w->tail);
    w->tail += cost;
    return slot;
}

rs_result rsi_channel_send(rs_store *s, request req, const void *payload) {
    if (!s || (req.len && !payload))
        return RS_INVALID;
    uint64_t cost = rsi_request_bytes(req.len);
    if (req.len > s->format.max_value || cost > s->options.queue_bytes)
        return RS_LIMIT;
    writer_state *w = &s->writer;
    if (req.len)
        rs_test_point("put-lock-start");
    pthread_mutex_lock(&s->control);
    if (req.len)
        rs_test_point("put-lock-end");
    request *slot;
    while (!(slot = reserve(s, (size_t)cost))) {
        w->waits++;
        rs_test_point("queue-wait");
        pthread_cond_wait(&w->space, &s->control);
        rs_test_point("queue-resume");
    }
    *slot = req;
    if (req.len) {
        rs_test_point("enqueue-copy-start");
        memcpy(slot + 1, payload, req.len);
        rs_test_point("enqueue-copy-end");
    }
    w->queued_bytes += (size_t)cost;
    if (++w->queued == 1)
        pthread_cond_signal(&w->ready);
    rs_result rc = RS_OK;
    if (req.ack) {
        while (!req.ack->done)
            pthread_cond_wait(&req.ack->ready, &s->control);
        rc = req.ack->rc;
    }
    pthread_mutex_unlock(&s->control);
    return rc;
}

/* False means shutdown. An empty view means the append timer expired. */
bool rsi_channel_take(rs_store *s, channel_view *view, const struct timespec *deadline) {
    writer_state *w = &s->writer;
    pthread_mutex_lock(&s->control);
    while (!w->queued && !w->stop) {
        if (!deadline)
            pthread_cond_wait(&w->ready, &s->control);
        else if (pthread_cond_timedwait(&w->ready, &s->control, deadline) == ETIMEDOUT)
            break;
    }
    size_t end = w->wrap ? w->wrap : w->tail;
    *view = (channel_view){.first = w->ring + w->head, .available = end - w->head};
    bool run = w->queued || !w->stop;
    pthread_mutex_unlock(&s->control);
    return run;
}

/* Walk a snapshot outside the queue lock. One oversized request always
 * makes progress. Collect only synchronous replies for the release path. */
const request *rsi_channel_next(channel_view *v) {
    if (v->used == v->available || v->count == DRAIN_REQUESTS)
        return NULL;
    const request *j = (const request *)(v->first + v->used);
    size_t cost = (size_t)rsi_request_bytes(j->len);
    if (v->count && (v->used >= DRAIN_BYTES || cost > DRAIN_BYTES - v->used))
        return NULL;
    v->used += cost;
    v->count++;
    if (j->ack) {
        j->ack->next = v->acks;
        v->acks = j->ack;
    }
    return j;
}

void rsi_channel_release(rs_store *s, const channel_view *view) {
    writer_state *w = &s->writer;
    pthread_mutex_lock(&s->control);
    w->queued -= view->count;
    w->queued_bytes -= view->used;
    w->head += view->used;
    if (w->head == w->wrap)
        w->head = w->wrap = 0;
    if (!w->queued)
        w->head = w->tail = 0;
    for (reply *ack = view->acks; ack; ack = ack->next) {
        ack->done = true;
        pthread_cond_signal(&ack->ready);
    }
    pthread_cond_broadcast(&w->space);
    pthread_mutex_unlock(&s->control);
}

/* A synchronous caller owns its response until the writer releases the view.
 * No pointer into a caller's stack is retained by an asynchronous request. */
rs_result rsi_channel_call(rs_store *s, request req, const void *data, rs_batch **out,
                           uint64_t *value) {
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

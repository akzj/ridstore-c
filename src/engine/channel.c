#include "engine/channel.h"
#include "base/budget.h"
#include <errno.h>

/* The ring contains a processing prefix followed by a queued suffix.
 * Only its queued tail can be extended. A drain seals even a partial tail.
 * Both portions consume credits until release, including during fsync. */
struct channel {
    channel_block blocks[CHANNEL_BLOCKS];
    unsigned head, processing, pending, count;
    size_t stride;
};

rs_result rsi_channel_init(rs_store *s) {
    size_t max = RIDSTORE_MAX_RECORD_SIZE;
    if (max > s->options.queue_bytes)
        max = s->options.queue_bytes;
    uint64_t bytes = (uint64_t)s->options.queue_depth * max;
    if (bytes > s->options.queue_bytes)
        bytes = s->options.queue_bytes;
    /* Enough room for one maximum Put per block. Small configurations
     * need only two blocks to overlap ingestion and processing. */
    size_t unit = max > 65536 ? max : 65536;
    if (unit > bytes)
        unit = (size_t)bytes;
    uint64_t blocks = 1 + (bytes - 1) / unit;
    if (blocks < 2)
        blocks = 2;
    if (blocks > CHANNEL_BLOCKS)
        blocks = CHANNEL_BLOCKS;
    uint64_t payload = 1 + (bytes - 1) / blocks;
    if (payload < max)
        payload = max;
    uint64_t slots = 1 + ((uint64_t)s->options.queue_depth - 1) / blocks;
    if (slots < 128)
        slots = 128;
    if (slots > s->options.queue_depth)
        slots = s->options.queue_depth;
    uint64_t stride = payload + slots * sizeof(request);
    if (stride > SIZE_MAX / blocks - 8)
        return RS_NOMEM;
    stride = (stride + 7) & ~UINT64_C(7);
    struct channel *c = rsi_alloc(&s->budget, 1, sizeof *c);
    if (!c)
        return RS_NOMEM;
    uint8_t *pool = rsi_alloc(&s->budget, (size_t)blocks, (size_t)stride);
    if (!pool) {
        rsi_free(c);
        return RS_NOMEM;
    }
    c->stride = (size_t)stride;
    c->count = (unsigned)blocks;
    for (unsigned i = 0; i < c->count; i++) {
        c->blocks[i].items = (request *)(pool + i * c->stride);
        c->blocks[i].top = c->stride;
    }
    s->writer.channel = c;
    return RS_OK;
}
void rsi_channel_destroy(rs_store *s) {
    struct channel *c = s->writer.channel;
    if (c) {
        rsi_free(c->blocks[0].items);
        rsi_free(c);
    }
}

static channel_block *reserve(rs_store *s, size_t len) {
    writer_state *w = &s->writer;
    struct channel *c = w->channel;
    if (w->queued >= s->options.queue_depth || w->queued_bytes > s->options.queue_bytes - len)
        return NULL;
    unsigned tail = c->head + c->processing + c->pending;
    if (c->pending) {
        channel_block *b = &c->blocks[(tail - 1) % c->count];
        if (b->top - b->count * sizeof(request) >= sizeof(request) + len)
            return b;
    }
    if (c->processing + c->pending == c->count)
        return NULL;
    c->pending++;
    return &c->blocks[tail % c->count];
}

rs_result rsi_channel_send(rs_store *s, request req, const void *payload) {
    if (!s || (req.len && !payload))
        return RS_INVALID;
    if (req.len > s->format.max_value || req.len > s->options.queue_bytes)
        return RS_LIMIT;
    writer_state *w = &s->writer;
    if (req.len)
        rs_test_point("put-lock-start");
    pthread_mutex_lock(&s->control);
    if (req.len)
        rs_test_point("put-lock-end");
    channel_block *b;
    while (!(b = reserve(s, req.len))) {
        w->waits++;
        rs_test_point("queue-wait");
        pthread_cond_wait(&w->space, &s->control);
        rs_test_point("queue-resume");
    }
    /* Descriptors grow up, raw bytes grow down. Never retain caller data. */
    if (req.len) {
        b->top -= req.len;
        rs_test_point("enqueue-copy-start");
        memcpy((uint8_t *)b->items + b->top, payload, req.len);
        rs_test_point("enqueue-copy-end");
    }
    b->bytes += req.len;
    b->items[b->count++] = req;
    w->queued++;
    w->queued_bytes += req.len;
    if (b->count == 1)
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
    struct channel *c = w->channel;
    pthread_mutex_lock(&s->control);
    while (!c->pending && !w->stop) {
        if (!deadline)
            pthread_cond_wait(&w->ready, &s->control);
        else if (pthread_cond_timedwait(&w->ready, &s->control, deadline) == ETIMEDOUT)
            break;
    }
    view->count = c->processing = c->pending;
    c->pending = 0;
    for (unsigned i = 0; i < view->count; i++)
        view->blocks[i] = &c->blocks[(c->head + i) % c->count];
    bool run = view->count || !w->stop;
    pthread_mutex_unlock(&s->control);
    return run;
}

void rsi_channel_release(rs_store *s, const channel_view *view) {
    writer_state *w = &s->writer;
    struct channel *c = w->channel;
    pthread_mutex_lock(&s->control);
    for (unsigned i = 0; i < view->count; i++) {
        channel_block *b = view->blocks[i];
        for (size_t k = 0; k < b->count; k++) {
            reply *ack = b->items[k].ack;
            if (ack) {
                ack->done = true;
                pthread_cond_signal(&ack->ready);
            }
        }
        w->queued -= b->count;
        w->queued_bytes -= b->bytes;
        b->count = b->bytes = 0;
        b->top = c->stride;
    }
    c->head = (c->head + c->processing) % c->count;
    c->processing = 0;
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

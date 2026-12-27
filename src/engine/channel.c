#include "base/deadline.h"
#include "engine/channel.h"
#include "base/codec.h"
#include "base/budget.h"
#include <errno.h>
#include <assert.h>

/* Requests occupy contiguous, aligned spans. If an append wraps, the
 * oldest range ends at wrap and the newer range starts at zero. Only
 * release advances head, so a Producer cannot reuse in-flight bytes. */
rs_result rsi_channel_init(rs_store *s) {
    atomic_init(&s->writer.blocked, 0);
    atomic_init(&s->writer.commit_groups, 0);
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

/* Keep small copies under control to avoid a second lock acquisition.
 * Only unfinished copies need a marker. Each producer owns its marker
 * until it unlinks it, even if later producers finish first. */
enum { PARALLEL_COPY_BYTES = 64u << 10 };
typedef struct pending_copy {
    struct pending_copy *prev, *next;
    size_t offset;
} pending_copy;

static size_t readable(const writer_state *w) {
    if (!w->first_copy)
        return w->queued_bytes;
    size_t stop = w->first_copy->offset;
    if (stop >= w->head)
        return stop - w->head;
    assert(w->wrap);
    return w->wrap - w->head + stop;
}

static void copy_payload(request *slot, const void *payload, size_t len) {
    rs_test_point("enqueue-copy-start");
    memcpy(slot + 1, payload, len);
    rs_test_point("enqueue-copy-end");
}

/* One marker covers the entire reserved span, even when it contains
 * multiple ordinary WRITE records. No bytes are readable until finish. */
static void begin_copy(rs_store *s, pending_copy *copy, request *slot) {
    writer_state *w = &s->writer;
    *copy = (pending_copy){.prev = w->last_copy, .offset = (size_t)((uint8_t *)slot - w->ring)};
    if (copy->prev)
        copy->prev->next = copy;
    else
        w->first_copy = copy;
    w->last_copy = copy;
    pthread_mutex_unlock(&s->control);
}

static void copy_large(request *slot, const void *payload, size_t len) {
    copy_payload(slot, payload, len);
    /* Both Put forms have a free argument.
     * Publish the checksum and bytes together when unlinking the marker. */
    if (slot->op == WRITE || slot->op == WRITE_SUBMIT) {
        rs_test_point("enqueue-crc-start");
        slot->payload_crc = rsi_crc(slot + 1, len);
        rs_test_point("enqueue-crc-end");
        slot->op = slot->op == WRITE ? WRITE_CRC : WRITE_SUBMIT_CRC;
    }
}

static void finish_copy(rs_store *s, pending_copy *copy) {
    writer_state *w = &s->writer;
    rs_test_point("put-lock-start");
    pthread_mutex_lock(&s->control);
    rs_test_point("put-lock-end");
    if (copy->next)
        copy->next->prev = copy->prev;
    else
        w->last_copy = copy->prev;
    if (copy->prev)
        copy->prev->next = copy->next;
    else {
        w->first_copy = copy->next;
        if (w->parked)
            pthread_cond_signal(&w->ready);
    }
}

/* Called with control held. A wrap is always before the whole span. */
static request *reserve_wait(rs_store *s, size_t cost, size_t count) {
    writer_state *w = &s->writer;
    request *slot = reserve(s, cost);
    if (!slot) {
        /* A wake can return fewer bytes than requested. Keep the waiter
         * visible to the Writer's lock-free hint until reservation succeeds. */
        size_t blocked = atomic_load_explicit(&w->blocked, memory_order_relaxed);
        if (!blocked || cost > w->largest_wait)
            w->largest_wait = cost;
        atomic_store_explicit(&w->blocked, blocked + 1, memory_order_relaxed);
        do {
            w->waits++;
            rs_test_point("queue-wait");
            pthread_cond_wait(&w->space, &s->control);
            rs_test_point("queue-resume");
        } while (!(slot = reserve(s, cost)));
        blocked = atomic_load_explicit(&w->blocked, memory_order_relaxed);
        atomic_store_explicit(&w->blocked, blocked - 1, memory_order_relaxed);
    }
    w->queued_bytes += cost;
    w->queued += count;
    return slot;
}

rs_result rsi_channel_send(rs_store *s, request req, const void *payload) {
    if (!s || (req.len && !payload))
        return RS_INVALID;
    if (req.op == MOVE && (!req.ack || req.len || !req.move))
        return RS_INVALID;
    uint64_t cost = rsi_request_bytes(req.len);
    if (req.len > s->format.max_value || cost > s->options.queue_bytes)
        return RS_LIMIT;
    writer_state *w = &s->writer;
    if (req.op == SUBMIT)
        rs_test_point("submit-lock-start");
    else if (req.len)
        rs_test_point("put-lock-start");
    pthread_mutex_lock(&s->control);
    if (req.op == SUBMIT)
        rs_test_point("submit-lock-end");
    else if (req.len)
        rs_test_point("put-lock-end");
    request *slot = reserve_wait(s, (size_t)cost, 1);
    *slot = req;
    if (req.len >= PARALLEL_COPY_BYTES) {
        pending_copy copy;
        begin_copy(s, &copy, slot);
        copy_large(slot, payload, req.len);
        finish_copy(s, &copy);
    } else {
        if (req.len)
            copy_payload(slot, payload, req.len);
        if (w->queued == 1)
            pthread_cond_signal(&w->ready);
    }
    pthread_mutex_unlock(&s->control);
    return RS_OK;
}

rs_result rsi_channel_putv(rs_store *s, rs_batch *b, const rs_put_item *items, size_t count) {
    /* Validate before reserving. Once the tail advances there is no rollback. */
    size_t cost = 0;
    if (count > s->options.queue_bytes / sizeof(request))
        return RS_LIMIT;
    for (size_t i = 0; i < count; i++) {
        const rs_put_item *item = items + i;
        if (!item->id || (item->len && !item->data))
            return RS_INVALID;
        if (item->len > s->format.max_value)
            return RS_LIMIT;
        uint64_t span = rsi_request_bytes((uint32_t)item->len);
        if (span > s->options.queue_bytes - cost)
            return RS_LIMIT;
        cost += (size_t)span;
    }

    rs_test_point("put-lock-start");
    pthread_mutex_lock(&s->control);
    rs_test_point("put-lock-end");
    request *slot = reserve_wait(s, cost, count);
    pending_copy copy;
    if (cost >= PARALLEL_COPY_BYTES)
        begin_copy(s, &copy, slot);
    for (size_t i = 0; i < count; i++) {
        const rs_put_item *item = items + i;
        uint32_t len = (uint32_t)item->len;
        *slot = (request){.op = WRITE, .batch = b, .id = item->id, .len = len};
        if (len >= PARALLEL_COPY_BYTES)
            copy_large(slot, item->data, len);
        else if (len)
            copy_payload(slot, item->data, len);
        slot = (request *)((uint8_t *)slot + rsi_request_bytes(len));
    }
    if (cost >= PARALLEL_COPY_BYTES)
        finish_copy(s, &copy);
    else if (s->writer.queued == count)
        pthread_cond_signal(&s->writer.ready);
    pthread_mutex_unlock(&s->control);
    return RS_OK;
}

void rsi_channel_wait(reply_gate *gate, size_t count) {
    rs_test_point("reply-before-wait");
    pthread_mutex_lock(&gate->mutex);
    gate->target = count;
    while (gate->completed < count)
        pthread_cond_wait(&gate->ready, &gate->mutex);
    gate->completed = gate->target = 0;
    pthread_mutex_unlock(&gate->mutex);
}

/* Walk the frozen extent without reading a moving producer tail. */
const request *rsi_channel_next(channel_view *v) {
    if (v->used == v->available)
        return NULL;
    if (v->cursor == v->wrap)
        v->cursor = 0;
    const request *j = (const request *)(v->ring + v->cursor);
    size_t cost = (size_t)rsi_request_bytes(j->len);
    v->cursor += cost;
    v->used += cost;
    v->count++;
    return j;
}

/* Detach before unlocking. The owner may immediately recycle the entire
 * group, or return and discard a stack reply. Never touch either again. */
void rsi_channel_notify(reply *acks) {
    while (acks) {
        reply_gate *gate = acks->gate;
        acks = acks->next;
        pthread_mutex_lock(&gate->mutex);
        if (++gate->completed == gate->target) {
            rs_test_point("reply-signal-start");
            pthread_cond_signal(&gate->ready);
            rs_test_point("reply-signal-end");
        }
        pthread_mutex_unlock(&gate->mutex);
        rs_test_point("reply-released");
    }
}

/* Return only bytes whose last use is complete. The view keeps its
 * original end, including when producers wrap again behind the Writer. */
static void retire_locked(writer_state *w, channel_view *view) {
    assert(view->used && view->used <= view->available);
    w->queued -= view->count;
    w->queued_bytes -= view->used;
    if (w->wrap && view->used >= w->wrap - w->head) {
        /* Crossing has already reset cursor in next(). An exact fit
         * instead needs to start the remaining range at offset zero. */
        if (view->cursor == w->wrap)
            view->cursor = 0;
        w->wrap = view->wrap = 0;
    }
    w->head = view->cursor;
    size_t bytes = view->used;
    view->available -= bytes;
    view->used = view->count = 0;
    if (!w->queued)
        w->head = w->tail = 0;
    size_t blocked = atomic_load_explicit(&w->blocked, memory_order_relaxed);
    if (!blocked)
        return;
    /* Bound mid-drain wakeups by newly returned space. The last
     * release always wakes everyone, including mixed-size waiters. */
    assert(w->largest_wait);
    size_t wakes = bytes / w->largest_wait;
    if (!view->available || wakes >= blocked)
        pthread_cond_broadcast(&w->space);
    else
        for (size_t i = 0; i < wakes; i++)
            pthread_cond_signal(&w->space);
}

void rsi_channel_reclaim(rs_store *s, channel_view *view) {
    assert(view->used < view->available);
    pthread_mutex_lock(&s->control);
    retire_locked(&s->writer, view);
    pthread_mutex_unlock(&s->control);
    rs_test_point("channel-reclaimed");
}

static void release_locked(writer_state *w, channel_view *view) {
    reply *acks = view->acks;
    view->acks = NULL;
    assert(view->used == view->available);
    if (view->used)
        retire_locked(w, view);
    rsi_channel_notify(acks);
}

bool rsi_channel_busy(rs_store *s) {
    pthread_mutex_lock(&s->control);
    bool busy = s->writer.queued_bytes > s->options.queue_bytes / 2;
    pthread_mutex_unlock(&s->control);
    return busy;
}

bool rsi_channel_idle_locked(const rs_store *s) {
    return s->writer.parked && !s->writer.queued && !s->writer.stop;
}

void rsi_channel_wake_locked(rs_store *s) {
    if (s->writer.parked)
        pthread_cond_signal(&s->writer.ready);
}

/* False means shutdown. An empty view means the append timer expired or a sync completed. */
bool rsi_channel_advance(rs_store *s, channel_view *view, const struct timespec *deadline) {
    writer_state *w = &s->writer;
    pthread_mutex_lock(&s->control);
    release_locked(w, view);
    while (!readable(w) && !w->stop && !rsi_flusher_ready_locked(s)) {
        w->parked = true;
        if (!deadline)
            pthread_cond_wait(&w->ready, &s->control);
        else if (rsi_wait_until(&w->ready, &s->control, deadline) == ETIMEDOUT)
            break;
    }
    w->parked = false;
    size_t bytes = readable(w);
    /* A reservation can split either range. Retire a wrap only when
     * this snapshot actually crosses it or ends exactly at it. */
    *view = (channel_view){.ring = w->ring,
                           .cursor = w->head,
                           .wrap = w->wrap && bytes > w->wrap - w->head ? w->wrap : 0,
                           .available = bytes,
                           .completion = rsi_flusher_ready_locked(s)};
    if (view->completion)
        view->result = rsi_flusher_collect_locked(s);
    bool run = w->queued || !w->stop;
    pthread_mutex_unlock(&s->control);
    return run;
}

void rsi_channel_release(rs_store *s, channel_view *view) {
    pthread_mutex_lock(&s->control);
    release_locked(&s->writer, view);
    *view = (channel_view){0};
    pthread_mutex_unlock(&s->control);
}

/* A synchronous caller owns its response until the writer detaches it.
 * No pointer into a caller's stack is retained by an asynchronous request. */
rs_result rsi_channel_call(rs_store *s, request req, const void *data, rs_batch **out,
                           uint64_t *value) {
    reply_gate gate = REPLY_GATE_INIT;
    reply ack = {.gate = &gate};
    req.ack = &ack;
    rs_result e = rsi_channel_send(s, req, data);
    if (!e) {
        rsi_channel_wait(&gate, 1);
        e = ack.rc;
    }
    pthread_cond_destroy(&gate.ready);
    pthread_mutex_destroy(&gate.mutex);
    if (out)
        *out = ack.batch;
    if (!e && value)
        *value = ack.value;
    return e;
}

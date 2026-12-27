#ifndef RIDSTORE_PRIVATE_CHANNEL_H
#define RIDSTORE_PRIVATE_CHANNEL_H
#include "engine/internal.h"
#include "storage/flusher.h"

typedef enum {
    BEGIN,
    BEGIN_RELOCATION,
    ALLOCATE,
    WRITE,
    WRITE_CRC, /* Internal ready form of WRITE. */
    DELETE_ID,
    EXPECT,
    MOVE,
    BARRIER,
    CANCEL,
    SUBMIT
} operation;

/* Only synchronous calls borrow a reply, kept alive until acknowledgement,
 * possibly across many drains. All other input lives inside the ring. */
typedef struct reply {
    struct reply *next;
    pthread_mutex_t mutex;
    pthread_cond_t ready;
    bool done;
    rs_result rc;
    rs_batch *batch;
    uint64_t value;
} reply;
#define REPLY_INIT {.mutex = PTHREAD_MUTEX_INITIALIZER, .ready = PTHREAD_COND_INITIALIZER}

typedef struct {
    rs_batch *batch;
    reply *ack;
    uint64_t id;
    union {
        uint64_t arg;
        uint32_t payload_crc;
    };
    uint32_t len;
    operation op;
} request;

/* A drain covers the ready FIFO prefix at take, including both
 * ranges if it has already wrapped. Producers can extend only the suffix. */
typedef struct {
    const uint8_t *ring;
    size_t cursor, wrap;
    size_t available, used, count;
    reply *acks;
    bool completion; /* result is valid only for this snapshot. */
    flush_result result;
} channel_view;

static inline uint64_t rsi_request_bytes(uint32_t len) {
    const uint64_t mask = _Alignof(request) - 1;
    return sizeof(request) + (((uint64_t)len + mask) & ~mask);
}

const request *rsi_channel_next(channel_view *view);
rs_result rsi_channel_init(rs_store *s);
void rsi_channel_destroy(rs_store *s);
/* Synchronous FIFO call. The Writer must detach replies before waking callers. */
rs_result rsi_channel_call(rs_store *s, request req, const void *data, rs_batch **out,
                           uint64_t *value);
rs_result rsi_channel_send(rs_store *s, request req, const void *payload);
/* Start with a zeroed view. Each advance returns the previous range and
 * replies before waiting for and taking the next snapshot under one lock. */
bool rsi_channel_advance(rs_store *s, channel_view *view, const struct timespec *deadline);
/* Consumes the entire chain. Each caller may return immediately. */
void rsi_channel_notify(reply *acks);
/* Invalidate the consumed prefix, retaining all replies and the unread suffix. */
void rsi_channel_reclaim(rs_store *s, channel_view *view);
/* The hint only controls early reuse. A missed waiter is always notified
 * at drain end. The stride limits handoffs, never the size of a drain. */
static inline void rsi_channel_consumed(rs_store *s, channel_view *view) {
    if (view->used >= s->options.queue_bytes / 4 && view->used < view->available &&
        atomic_load_explicit(&s->writer.blocked, memory_order_relaxed))
        rsi_channel_reclaim(s, view);
}
void rsi_channel_release(rs_store *s, channel_view *view);
#endif

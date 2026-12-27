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
    SUBMIT,
    WRITE_SUBMIT,
    WRITE_SUBMIT_CRC
} operation;

/* One owner waits for all replies. target is zero while an async group
 * accepts submissions. A synchronous call starts with a target of one. */
typedef struct {
    pthread_mutex_t mutex;
    pthread_cond_t ready;
    size_t completed, target;
} reply_gate;
#define REPLY_GATE_INIT \
    {.mutex = PTHREAD_MUTEX_INITIALIZER, .ready = PTHREAD_COND_INITIALIZER, .target = 1}

typedef struct reply {
    struct reply *next;
    reply_gate *gate;
    rs_result rc;
    rs_batch *batch;
    uint64_t value;
} reply;

void rsi_channel_wait(reply_gate *gate, size_t count);

/* Only maintenance may lend a buffer, through a blocking MOVE. Writer
 * copies into the log before replying. No pointer survives the reply. */
typedef struct {
    uint64_t expected;
    const void *data;
    uint32_t len;
} relocation_input;

typedef struct {
    rs_batch *batch;
    reply *ack;
    uint64_t id;
    union {
        uint64_t arg;
        uint32_t payload_crc;
        const relocation_input *move; /* MOVE has zero inline length. */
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
/* Admission only. A supplied reply must live through rsi_channel_wait. */
rs_result rsi_channel_send(rs_store *s, request req, const void *payload);
rs_result rsi_channel_putv(rs_store *s, rs_batch *b, const rs_put_item *items, size_t count);
/* Start with a zeroed view. Each advance returns the previous range and
 * replies before waiting for and taking the next snapshot under one lock. */
bool rsi_channel_advance(rs_store *s, channel_view *view, const struct timespec *deadline);
/* Sample backpressure without holding state. */
bool rsi_channel_busy(rs_store *s);
/* Control held. Only Channel interprets in-flight reservations and parking. */
bool rsi_channel_idle_locked(const rs_store *s);
void rsi_channel_wake_locked(rs_store *s);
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

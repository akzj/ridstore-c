#ifndef RIDSTORE_PRIVATE_CHANNEL_H
#define RIDSTORE_PRIVATE_CHANNEL_H
#include "engine/internal.h"

typedef enum {
    BEGIN,
    BEGIN_RELOCATION,
    ALLOCATE,
    WRITE,
    DELETE_ID,
    EXPECT,
    MOVE,
    BARRIER,
    CANCEL,
    SUBMIT
} operation;

/* Only synchronous calls borrow a reply, kept alive until the entire drain
 * has finished. All other input lives inside the transferred blocks. */
typedef struct {
    pthread_cond_t ready;
    bool done;
    rs_result rc;
    rs_batch *batch;
    uint64_t value;
} reply;

typedef struct {
    rs_batch *batch;
    reply *ack;
    uint64_t id, arg;
    uint32_t len;
    operation op;
} request;

typedef struct {
    request *items;
    size_t count, bytes, top;
} channel_block;

enum { CHANNEL_BLOCKS = 16 };
typedef struct {
    channel_block *blocks[CHANNEL_BLOCKS];
    unsigned count;
} channel_view;

rs_result rsi_channel_init(rs_store *s);
void rsi_channel_destroy(rs_store *s);
/* Synchronous FIFO call. The Writer releases the whole drain before return. */
rs_result rsi_channel_call(rs_store *s, request req, const void *data, rs_batch **out,
                           uint64_t *value);
rs_result rsi_channel_send(rs_store *s, request req, const void *payload);
bool rsi_channel_take(rs_store *s, channel_view *view, const struct timespec *deadline);
void rsi_channel_release(rs_store *s, const channel_view *view);
#endif

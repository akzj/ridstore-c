#ifndef RSI_TXN_STATE_H
#define RSI_TXN_STATE_H
#include "base/common.h"
#include <pthread.h>

/* Leaf mutex. Protects checkout, the local pool, all[] and ids.bid. Runtime writes
 * to ids.bid_high require both the state write lock and this mutex. */
typedef struct {
    pthread_mutex_t mutex;
    rs_batch *pool;
    rs_batch *all[RIDSTORE_MAX_BATCHES];
    size_t allocated, checkouts;
    /* Writer publishes cleaned handles. Checkout takes the whole list. */
    _Atomic(rs_batch *) returned;
    size_t returns; /* Writer only, under the state lock. */
} batch_registry;

/* Only commit.c interprets the encoded runs. The Writer owns the sync barrier. */
typedef struct {
    uint8_t *commit_buf;
    uint64_t staged_ids[COMMIT_GROUP_LIMIT];
    uint32_t ends[COMMIT_GROUP_LIMIT + 1];
    unsigned staged;
} commit_state;

typedef struct {
    uint64_t rid, bid, rid_high, bid_high;
} id_allocator;
#endif

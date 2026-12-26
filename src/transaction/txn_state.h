#ifndef RSI_TXN_STATE_H
#define RSI_TXN_STATE_H
#include "base/common.h"
enum { COMMIT_GROUP_LIMIT = 128 };

/* Checkout takes the state write lock or the read lock plus control.
 * Status reads the registry under both locks. */
typedef struct {
    rs_batch *pool;
    rs_batch *open[RIDSTORE_MAX_BATCHES];
    size_t count;
} batch_registry;

/* Only commit.c interprets the encoded runs. The Writer owns the sync barrier. */
typedef struct {
    uint8_t *commit_buf;
    uint32_t *prior_segments;
    uint64_t staged_ids[COMMIT_GROUP_LIMIT];
    uint32_t ends[COMMIT_GROUP_LIMIT + 1];
    unsigned staged;
} commit_state;

typedef struct {
    uint64_t rid, bid, rid_high, bid_high;
} id_allocator;
#endif

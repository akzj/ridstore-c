#ifndef RSI_MAPPING_STATE_H
#define RSI_MAPPING_STATE_H
#include "base/common.h"
#include "base/budget.h"
#if defined(RSI_RADIX)
#define RSI_FORMAT_TAG "RIDRDX"
#elif defined(RSI_LSM)
#define RSI_FORMAT_TAG "RIDLSM"
#else
#define RSI_FORMAT_TAG "RIDLOG"
#endif
typedef struct {
    uint64_t id, addr;
} entry;
typedef struct {
    entry *items;
    size_t slots, used;
} delta_table;

typedef struct {
    uint64_t generation, covered, cut, reserved_rid, reserved_bid, live;
    int fd;
#if defined(RSI_RADIX) || defined(RSI_LSM)
    struct run_set *set;
    uint64_t extra_leaves;
#else
    struct mapping *owner;
    uint64_t last_id, *first;
    uint8_t *checksums; /* LE page CRCs in the same allocation as first. */
#endif
    uint32_t pages;
} backend_state;

/* Stable address from initialization to destroy. The caller owns the fd,
 * UUID bytes, budget and serialization. Backends borrow this context. */
typedef struct mapping {
    int dir;
    const uint8_t *uuid;
    memory_budget *budget;
    backend_state base;
    delta_table active, frozen;
    uint64_t seq;
    rs_result cleanup_error; /* Old files still within the current recovery window. */
    struct cache_page *cache;
    size_t cache_slots;
    _Atomic uint64_t mapping_hits, mapping_misses;
} mapping;
#endif

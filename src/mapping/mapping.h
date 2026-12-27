#ifndef RSI_MAPPING_H
#define RSI_MAPPING_H
#include "mapping/backend.h"
/* Borrow dir and uuid through destroy. A new instance starts at generation zero.
 * To reopen, supply the durable root metadata before rsi_backend_open.
 * No internal locks. Serialize mutations and keep the mapping address stable. */
void rsi_mapping_init(mapping *m, int dir, const uint8_t uuid[16], memory_budget *budget);
void rsi_mapping_destroy(mapping *m);
/* True includes a tombstone. Never reads persistent pages. */
bool rsi_mapping_overlay(const mapping *m, uint64_t id, uint64_t *addr);
rs_result rsi_mapping_count(const mapping *m, uint64_t *out);
rs_result rsi_mapping_get(const mapping *m, uint64_t id, uint64_t *addr);
/* Reserve before Commit. Apply consumes validated LE (RID,address) pairs.
 * Address zero shadows all older values. Apply cannot allocate or perform IO. */
rs_result rsi_mapping_reserve(mapping *m, size_t extra, uint32_t limit);
void rsi_mapping_apply(mapping *m, const uint8_t *items, uint32_t len);
/* Startup only. Replay may reclaim optional backend allocations. */
rs_result rsi_mapping_replay(mapping *m, const uint8_t *items, uint32_t len, uint32_t limit);

/* Zero-init next with cut, reserved_rid and reserved_bid. Prepare before draining the log. Freeze
 * under exclusive access, then build with the root and frozen table pinned. Publish only after
 * CURRENT is durable. Prepare cleans up on error. After success publish or discard once. After
 * freeze a failure requires reopen. */
typedef struct {
    backend_state next;
    entry *sorted;
    uint64_t bytes;
} map_candidate;
/* Exclusive access, before a new build or after workers stop. */
rs_result rsi_mapping_retry_cleanup(mapping *m);
rs_result rsi_mapping_prepare(mapping *m, map_candidate *c);
void rsi_mapping_freeze(mapping *m);
rs_result rsi_mapping_build(mapping *m, map_candidate *c, uint32_t retire);
void rsi_mapping_discard(map_candidate *c);
void rsi_mapping_publish(mapping *m, map_candidate *c);
#endif

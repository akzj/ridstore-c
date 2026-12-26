#ifndef RIDSTORE_PRIVATE_MAPPING_H
#define RIDSTORE_PRIVATE_MAPPING_H
#include "internal.h"
void rsi_sorted_delta(const delta_table *frozen, entry *out);

/* Lookup returns OK and address zero for absence, propagating read errors.
 * Reserve before appending a Commit. Apply never allocates, waits or does IO. */
rs_result rsi_mapping_get(rs_store *s, uint64_t id, uint64_t *addr);
rs_result rsi_mapping_reserve(rs_store *s, size_t extra);
void rsi_mapping_apply(rs_store *s, const uint8_t *items, uint32_t len, const uint32_t *prior);
/* Replay defers accounting until all runs have merged. */
rs_result rsi_mapping_recount_delta(rs_store *s);
#endif

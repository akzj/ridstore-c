#ifndef RSI_DELTA_H
#define RSI_DELTA_H
#include "mapping/mapping_state.h"
/* Linear probing, zero key denotes an unused slot. Deleted keys keep their slot. */
static inline entry *rsi_delta_slot(entry *map, size_t slots, uint64_t id) {
    size_t i = (id * UINT64_C(11400714819323198485)) & (slots - 1);
    while (map[i].id && map[i].id != id)
        i = (i + 1) & (slots - 1);
    return map + i;
}

rs_result rsi_delta_reserve(memory_budget *budget, delta_table *table, size_t extra);
void rsi_sorted_delta(const delta_table *frozen, entry *out);
#endif

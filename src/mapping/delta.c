#include "mapping/delta.h"
#include <stdlib.h>
rs_result rsi_delta_reserve(memory_budget *budget, delta_table *table, size_t extra) {
    size_t cap = table->slots ? table->slots : 64;
    if (extra > SIZE_MAX - table->used)
        return RS_LIMIT;
    while (cap / 2 < table->used + extra) {
        if (cap > SIZE_MAX / 2 / sizeof(entry))
            return RS_LIMIT;
        cap *= 2;
    }
    if (cap == table->slots)
        return RS_OK;
    entry *map = rsi_alloc(budget, cap, sizeof *map);
    if (!map)
        return RS_NOMEM;
    for (size_t i = 0; i < table->slots; i++) {
        entry v = table->items[i];
        if (v.id)
            *rsi_delta_slot(map, cap, v.id) = v;
    }
    rsi_free(table->items);
    table->items = map;
    table->slots = cap;
    return RS_OK;
}
static int order(const void *x, const void *y) {
    uint64_t a = ((const entry *)x)->id, b = ((const entry *)y)->id;
    return (a > b) - (a < b);
}
void rsi_sorted_delta(const delta_table *frozen, entry *out) {
    size_t n = 0;
    for (size_t i = 0; i < frozen->slots; i++)
        if (frozen->items[i].id)
            out[n++] = frozen->items[i];
    qsort(out, n, sizeof *out, order);
}

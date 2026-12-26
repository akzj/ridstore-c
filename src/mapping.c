#include "internal.h"
#include "mapping.h"
#include <stdlib.h>
#include "budget.h"
#include "codec.h"
#include "backend.h"
#include "segment.h"

/* Linear probing, zero key denotes an unused slot. Deleted keys keep their slot. */
static entry *find(entry *map, size_t slots, uint64_t id) {
    size_t i = (id * UINT64_C(11400714819323198485)) & (slots - 1);
    while (map[i].id && map[i].id != id)
        i = (i + 1) & (slots - 1);
    return map + i;
}
rs_result rsi_mapping_get(rs_store *s, uint64_t id, uint64_t *out) {
    if (s->failed)
        return RS_IO;
    entry *v =
        s->index.active.slots ? find(s->index.active.items, s->index.active.slots, id) : NULL;
    if ((!v || !v->id) && s->index.frozen.slots)
        v = find(s->index.frozen.items, s->index.frozen.slots, id);
    if (v && v->id) {
        *out = v->addr;
        return RS_OK;
    }
    return rsi_backend_lookup(&s->base, id, out);
}
rs_result rsi_mapping_reserve(rs_store *s, size_t extra) {
    if (extra > s->format.delta_limit)
        return RS_LIMIT;
    size_t cap = s->index.active.slots ? s->index.active.slots : 64;
    if (extra > SIZE_MAX - s->index.active.used)
        return RS_LIMIT;
    while (cap / 2 < s->index.active.used + extra) {
        if (cap > SIZE_MAX / 2 / sizeof(entry))
            return RS_LIMIT;
        cap *= 2;
    }
    if (cap == s->index.active.slots)
        return RS_OK;
    entry *map = rsi_alloc(s, cap, sizeof *map);
    if (!map)
        return RS_NOMEM;
    for (size_t i = 0; i < s->index.active.slots; i++) {
        entry v = s->index.active.items[i];
        if (v.id)
            *find(map, cap, v.id) = v;
    }
    rsi_free(s->index.active.items);
    s->index.active.items = map;
    s->index.active.slots = cap;
    return RS_OK;
}
static void replace_reference(rs_store *s, uint32_t old, uint32_t next) {
    if (old == next)
        return;
    if (old) {
        segment_entry *seg = rsi_segment_find(&s->segments, old);
        seg->live--;
        seg->measured = 0;
    }
    if (next) {
        segment_entry *seg = rsi_segment_find(&s->segments, next);
        seg->live++;
        seg->measured = 0;
    }
}

void rsi_mapping_apply(rs_store *s, const uint8_t *p, uint32_t n, const uint32_t *prior) {
    for (uint32_t i = 0; i < n; i += 16) {
        uint64_t id = rsi_u64(p + i);
        entry *v = find(s->index.active.items, s->index.active.slots, id);
        if (!v->id)
            s->index.active.used++;
        *v = (entry){id, rsi_u64(p + i + 8)};
        if (prior)
            replace_reference(s, prior[i / 16], v->addr >> 32);
    }
    s->index.seq++;
}

/* Both snapshot and replay addresses have been validated. Account for
 * each distinct replayed key once, even after repeated overwrites. */
rs_result rsi_mapping_recount_delta(rs_store *s) {
    for (size_t i = 0; i < s->index.active.slots; i++) {
        entry v = s->index.active.items[i];
        if (!v.id)
            continue;
        uint64_t old;
        rs_result e = rsi_backend_lookup(&s->base, v.id, &old);
        if (e)
            return e;
        replace_reference(s, old >> 32, v.addr >> 32);
    }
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

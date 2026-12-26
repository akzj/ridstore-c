#include "mapping/runs.h"
typedef struct cache_page {
    atomic_bool busy;
    uint64_t gen;
    uint32_t number;
    uint8_t data[PAGE];
} cache_page;
void rsi_cache_init(mapping *s, size_t bytes) {
    size_t n = bytes / sizeof(cache_page);
    if (!n)
        return;
    s->cache = rsi_alloc(s->budget, n, sizeof(cache_page));
    if (!s->cache)
        return;
    s->cache_slots = n;
    for (size_t i = 0; i < n; i++)
        atomic_init(&s->cache[i].busy, false);
}

/* Immutable generation numbers are unique within a store. Contention
 * bypasses the slot. Never hold it across an I/O or a checksum. */
rs_result rsi_cached_block(const run *r, uint32_t i, uint8_t *buf) {
    mapping *s = r->owner;

    cache_page *p = &s->cache[(r->gen * UINT64_C(11400714819323198485) + i) % s->cache_slots];
    if (!atomic_exchange(&p->busy, true)) {
        bool hit = p->gen == r->gen && p->number == i;
        if (hit)
            memcpy(buf, p->data, PAGE);
        atomic_store(&p->busy, false);
        if (hit) {
            atomic_fetch_add(&s->mapping_hits, 1);
            return RS_OK;
        }
    }
    atomic_fetch_add(&s->mapping_misses, 1);
    rs_result e = read_block(r, i, buf);
    if (!e && !atomic_exchange(&p->busy, true)) {
        p->gen = r->gen;
        p->number = i;
        memcpy(p->data, buf, PAGE);
        atomic_store(&p->busy, false);
    }
    return e;
}

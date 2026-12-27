#include "mapping/backend.h"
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
    s->cache = rsi_alloc_class(s->budget, MEMORY_CLIENT, n, sizeof(cache_page));
    if (!s->cache)
        return;
    s->cache_slots = n;
    for (size_t i = 0; i < n; i++)
        atomic_init(&s->cache[i].busy, false);
}

/* Immutable generation numbers are unique within a store. Contention
 * bypasses the slot. Never hold it across an I/O or a checksum. */
static cache_page *slot(mapping *s, uint64_t gen, uint32_t i) {
    return &s->cache[(gen * UINT64_C(11400714819323198485) + i) % s->cache_slots];
}
bool rsi_cache_acquire(mapping *s, uint64_t gen, uint32_t i, page_view *view) {
    cache_page *p = slot(s, gen, i);
    if (!atomic_exchange(&p->busy, true)) {
        if (p->gen == gen && p->number == i) {
            *view = (page_view){p->data, p};
            return true;
        }
        atomic_store(&p->busy, false);
    } else
        rs_test_point("cache-busy");
    atomic_fetch_add(&s->mapping_misses, 1);
    return false;
}
void rsi_cache_release(mapping *s, page_view view) {
    atomic_store(&view.slot->busy, false);
    atomic_fetch_add(&s->mapping_hits, 1);
}
void rsi_cache_put(mapping *s, uint64_t gen, uint32_t i, const uint8_t *buf) {
    cache_page *p = slot(s, gen, i);
    if (!atomic_exchange(&p->busy, true)) {
        if (p->gen && (p->gen != gen || p->number != i))
            rs_test_point("cache-evict");
        p->gen = gen;
        p->number = i;
        memcpy(p->data, buf, PAGE);
        atomic_store(&p->busy, false);
    }
}

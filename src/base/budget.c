#include "base/budget.h"
#include <stdlib.h>
typedef union {
    max_align_t align;
    struct {
        memory_budget *owner;
        size_t bytes;
    } allocation;
} block;

bool rsi_budget_reserve_buffer(memory_budget *s, size_t bytes) {
    size_t free_bytes = s->limit - atomic_load(&s->bytes);
    if (s->reserve > free_bytes)
        return false;
    free_bytes -= s->reserve;
    if (free_bytes < sizeof(block) || bytes > free_bytes - sizeof(block))
        return false;
    s->reserve += bytes + sizeof(block);
    return true;
}

/* Charge the peak while resizing, not only the net difference. */
void *rsi_alloc_class(memory_budget *s, memory_class kind, size_t count, size_t width) {
    if (!width || count > (SIZE_MAX - sizeof(block)) / width)
        return NULL;
    size_t n = sizeof(block) + count * width;
    size_t limit = s->limit;
    if (kind == MEMORY_CLIENT) {
        if (s->reserve >= limit)
            return NULL;
        limit -= s->reserve;
    }
    size_t used = atomic_load(&s->bytes);
    do {
        if (used > limit || n > limit - used)
            return NULL;
    } while (!atomic_compare_exchange_weak(&s->bytes, &used, used + n));
#ifdef RSI_MEASURE_HEAP
    size_t peak = atomic_load(&s->peak);
    while (peak < used + n && !atomic_compare_exchange_weak(&s->peak, &peak, used + n)) {
    }
#endif
    block *b = calloc(1, n);
    if (!b) {
        atomic_fetch_sub(&s->bytes, n);
        return NULL;
    }
    b->allocation.owner = s;
    b->allocation.bytes = n;
    return b + 1;
}
void rsi_free(void *p) {
    if (!p)
        return;
    block *b = (block *)p - 1;
    atomic_fetch_sub(&b->allocation.owner->bytes, b->allocation.bytes);
    free(b);
}
void *rsi_grow_class(memory_budget *s, memory_class kind, void *old, size_t n) {
    void *p = rsi_alloc_class(s, kind, 1, n);
    if (p && old) {
        size_t prior = (((block *)old) - 1)->allocation.bytes - sizeof(block);
        memcpy(p, old, prior < n ? prior : n);
        rsi_free(old);
    }
    return p;
}

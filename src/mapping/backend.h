#ifndef RIDSTORE_BACKEND_H
#define RIDSTORE_BACKEND_H
#include "mapping/mapping_state.h"
typedef rs_result (*visit_ref)(void *, uint64_t, uint64_t);
enum { PAGE = 4096, ITEMS = 255, PREFIX = 64, SNAPSHOT_BATCH_PAGES = 16 };
typedef struct {
    int dir;
    const uint8_t *uuid;
    const backend_state *base;
    const delta_table *frozen;
    /* Reject this segment in new output. GC proves logical absence
     * before building. Retained runs may contain shadowed addresses. */
    uint32_t retire;
    bool batch_output;
    mapping *owner; /* budget only while building without the state lock */
} backend_input;
/* The builder owns this optional buffer and may drop it before completion. */
static inline uint8_t *rsi_output_buffer(const backend_input *in) {
    if (!in->batch_output)
        return NULL;
    return rsi_alloc_class(in->owner->budget, MEMORY_CLIENT, SNAPSHOT_BATCH_PAGES, PAGE);
}
static inline uint64_t rsi_backend_bytes(const backend_state *base, uint64_t changes) {
#ifdef RSI_LSM
    /* A dense page can split into two sparse pages during a merge. */
    return (2ull * base->pages + (changes + ITEMS - 1) / ITEMS) * PAGE;
#elif defined(RSI_RADIX)
    return (base->pages + base->extra_leaves + changes) * PAGE;
#else
    return (base->pages + (changes + ITEMS - 1) / ITEMS) * PAGE;
#endif
}
void rsi_cache_init(mapping *s, size_t bytes);
/* Only immutable, validated pages may enter the point lookup cache. */
/* A hit borrows an exclusive slot for one bounded in-memory lookup.
 * Consume it before releasing the pinned root or performing other I/O. */
typedef struct {
    const uint8_t *data;
    struct cache_page *slot;
} page_view;
bool rsi_cache_acquire(mapping *s, uint64_t gen, uint32_t page, page_view *view);
void rsi_cache_release(mapping *s, page_view view);
void rsi_cache_put(mapping *s, uint64_t gen, uint32_t page, const uint8_t *buf);
void rsi_backend_name(char path[32], uint64_t generation);
rs_result rsi_backend_open(mapping *s, visit_ref visit, void *ctx);
rs_result rsi_backend_lookup(const backend_state *base, uint64_t id, uint64_t *addr);
rs_result rsi_backend_walk(const mapping *s, visit_ref visit, void *ctx);
/* Prepare before freezing. Build may only read immutable inputs and must
 * make all output durable. CURRENT names the version before readers see it. */
rs_result rsi_backend_prepare(mapping *s, backend_state *next, uint64_t bytes);
rs_result rsi_backend_build(const backend_input *in, entry *delta, backend_state *out);
/* Drop handles on any failure. Only obsolete versions may be unlinked. */
void rsi_backend_close(backend_state *base);
/* Before readers start, release optional lookup data under memory pressure. */
#ifdef RSI_LSM
bool rsi_backend_trim(backend_state *base);
#else
static inline bool rsi_backend_trim(backend_state *base) {
    (void)base;
    return false;
}
#endif
rs_result rsi_backend_retire(mapping *s, backend_state *old);
rs_result rsi_backend_cleanup(mapping *s);
#endif

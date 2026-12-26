#ifndef RIDSTORE_BACKEND_H
#define RIDSTORE_BACKEND_H
#include "internal.h"
enum { PAGE = 4096, ITEMS = 255, PREFIX = 64, SNAPSHOT_BATCH_PAGES = 16 };
typedef struct {
    int dir;
    const uint8_t *uuid;
    const backend_state *base;
    const delta_table *frozen;
    uint32_t retire;
    uint8_t *output;
    rs_store *owner; /* budget only while building without the state lock */
} backend_input;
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
#if defined(RSI_RADIX) || defined(RSI_LSM)
void rsi_cache_init(rs_store *s);
#endif
void rsi_backend_name(char path[32], uint64_t generation);
rs_result rsi_backend_open(rs_store *s);
rs_result rsi_backend_lookup(const backend_state *base, uint64_t id, uint64_t *addr);
rs_result rsi_backend_verify(rs_store *s);
/* Prepare before freezing. Build may only read immutable inputs and must
 * make all output durable. CURRENT names the version before readers see it. */
rs_result rsi_backend_prepare(rs_store *s, backend_state *next, uint64_t bytes);
rs_result rsi_backend_build(const backend_input *in, entry *delta, backend_state *out);
/* Drop handles on any failure. Only obsolete versions may be unlinked. */
void rsi_backend_close(backend_state *base);
void rsi_backend_retire(rs_store *s, backend_state *old);
rs_result rsi_backend_cleanup(rs_store *s);
#endif

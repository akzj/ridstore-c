#include "internal.h"
#include "budget.h"
#include "snapshot.h"
#include "codec.h"

#include <stdlib.h>
#include <sys/statvfs.h>

typedef union {
    max_align_t align;
    struct {
        rs_store *owner;
        size_t bytes;
    } allocation;
} block;

/* Charge the peak while resizing, not only the net difference. */
void *rsi_alloc(rs_store *s, size_t count, size_t width) {
    if (!width || count > (SIZE_MAX - sizeof(block)) / width)
        return NULL;
    size_t n = sizeof(block) + count * width;
    size_t used = atomic_load(&s->budget.bytes);
    do {
        if (used > s->budget.limit || n > s->budget.limit - used)
            return NULL;
    } while (!atomic_compare_exchange_weak(&s->budget.bytes, &used, used + n));
    block *b = calloc(1, n);
    if (!b) {
        atomic_fetch_sub(&s->budget.bytes, n);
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
    atomic_fetch_sub(&b->allocation.owner->budget.bytes, b->allocation.bytes);
    free(b);
}
void *rsi_grow(rs_store *s, void *old, size_t n) {
    void *p = rsi_alloc(s, 1, n);
    if (p && old) {
        size_t prior = (((block *)old) - 1)->allocation.bytes - sizeof(block);
        memcpy(p, old, prior < n ? prior : n);
        rsi_free(old);
    }
    return p;
}

/* A conservative admission check, never an assumption that a later write
 * must succeed. Commit and Abort can use the reserved headroom. */
rs_result rsi_space(rs_store *s, bool maintenance, uint64_t bytes) {
    struct statvfs st;
    if (fstatvfs(s->dir, &st))
        return RS_IO;
    uint64_t unit = st.f_frsize ? st.f_frsize : st.f_bsize;
    if (!unit)
        return RS_IO;
    uint64_t available = st.f_bavail > UINT64_MAX / unit ? UINT64_MAX : st.f_bavail * unit;
    uint64_t keep = maintenance ? 0 : s->budget.reserve;
    if (available < keep || available - keep < bytes)
        return RS_NO_SPACE;
    return RS_OK;
}

rs_result rsi_admit_put(rs_store *s, bool relocation, uint32_t len) {
    uint64_t pages =
        s->base.pages +
        (s->index.active.used + s->index.frozen.used + s->format.max_changes + ITEMS - 1) / ITEMS;
    return rsi_space(s, relocation,
                     rsi_span(PUT, (uint32_t)len) + s->log.buffered + PAGE * pages +
                         4ull * s->log.seg + 8192 + 16ull * s->format.max_changes);
}

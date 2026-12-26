#include "internal.h"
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
void *rs_alloc(rs_store *s, size_t count, size_t width) {
    if (!width || count > (SIZE_MAX - sizeof(block)) / width)
        return NULL;
    size_t n = sizeof(block) + count * width;
    size_t used = atomic_load(&s->memory);
    do {
        if (used > s->memory_limit || n > s->memory_limit - used)
            return NULL;
    } while (!atomic_compare_exchange_weak(&s->memory, &used, used + n));
    block *b = calloc(1, n);
    if (!b) {
        atomic_fetch_sub(&s->memory, n);
        return NULL;
    }
    b->allocation.owner = s;
    b->allocation.bytes = n;
    return b + 1;
}
void rs_free(void *p) {
    if (!p)
        return;
    block *b = (block *)p - 1;
    atomic_fetch_sub(&b->allocation.owner->memory, b->allocation.bytes);
    free(b);
}
void *rs_grow(rs_store *s, void *old, size_t n) {
    void *p = rs_alloc(s, 1, n);
    if (p && old) {
        size_t prior = (((block *)old) - 1)->allocation.bytes - sizeof(block);
        memcpy(p, old, prior < n ? prior : n);
        rs_free(old);
    }
    return p;
}

/* A conservative admission check, never an assumption that a later write
 * must succeed. Commit and Abort can use the reserved headroom. */
rs_result rs_space(rs_store *s, bool maintenance, uint64_t bytes) {
    struct statvfs st;
    if (fstatvfs(s->dir, &st))
        return RS_IO;
    uint64_t unit = st.f_frsize ? st.f_frsize : st.f_bsize;
    if (!unit)
        return RS_IO;
    uint64_t available = st.f_bavail > UINT64_MAX / unit ? UINT64_MAX : st.f_bavail * unit;
    uint64_t keep = maintenance ? 0 : s->reserve;
    if (available < keep || available - keep < bytes)
        return RS_NO_SPACE;
    return RS_OK;
}

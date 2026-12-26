#include "internal.h"
#include "budget.h"
#include "backend.h"
#include "codec.h"
#include "manifest.h"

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
#ifdef RSI_MEASURE_HEAP
    size_t peak = atomic_load(&s->budget.peak);
    while (peak < used + n && !atomic_compare_exchange_weak(&s->budget.peak, &peak, used + n)) {
    }
#endif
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
static rs_result check_space(rs_store *s, uint64_t keep, uint64_t need, uint64_t *usable) {
    struct statvfs st;
    rs_test_point("space-start");
    int rc = fstatvfs(s->dir, &st);
    rs_test_point("space-end");
    if (rc)
        return RS_IO;
    uint64_t unit = st.f_frsize ? st.f_frsize : st.f_bsize;
    if (!unit)
        return RS_IO;
    uint64_t available = st.f_bavail > UINT64_MAX / unit ? UINT64_MAX : st.f_bavail * unit;
    s->budget.available = available;
    if (available < keep || available - keep < need) {
        s->budget.rejections++;
        return RS_NO_SPACE;
    }
    *usable = available - keep;
    return RS_OK;
}

rs_result rsi_space(rs_store *s, bool maintenance, uint64_t bytes) {
    uint64_t unused;
    return check_space(s, maintenance ? 0 : s->budget.reserve, bytes, &unused);
}

rs_result rsi_admit_put(rs_store *s, space_sample *sample, bool relocation, uint32_t len) {
    uint64_t changes = s->index.active.used + s->index.frozen.used + s->format.max_changes;
    uint64_t need = rsi_span(PUT, len) + s->log.buffered + rsi_backend_bytes(&s->base, changes) +
                    rsi_manifest_payload(s->log.seg, s->segments.count) + 8192 +
                    16ull * s->format.max_changes;
    if (relocation) {
        sample->remaining = 0;
        uint64_t unused;
        return check_space(s, s->options.gc_reserve_bytes, need, &unused);
    }

    /* Buffered bytes are charged on every Put. Any write, rotation or snapshot
     * installation invalidates the estimate. A concurrent builder can consume
     * space independently, so sample each Put while it runs. */
    if (sample->remaining && !s->maintenance.building && sample->writes == s->log.writes &&
        sample->segment == s->log.seg && sample->generation == s->base.generation &&
        need <= sample->ceiling) {
        sample->remaining--;
        return RS_OK;
    }
    sample->remaining = 0;
    uint64_t usable;
    rs_result e = check_space(s, s->budget.reserve, need, &usable);
    if (e)
        return e;
    /* The margin controls reuse only. Low-space decisions always use a fresh reading. */
    const uint64_t margin = 1u << 20;
    if (!s->maintenance.building && usable - need >= margin)
        *sample = (space_sample){.ceiling = usable - margin,
                                 .writes = s->log.writes,
                                 .generation = s->base.generation,
                                 .segment = s->log.seg,
                                 .remaining = 127};
    return RS_OK;
}

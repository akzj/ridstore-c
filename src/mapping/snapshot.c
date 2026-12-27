#include "mapping/snapshot.h"
#include "base/codec.h"
#include "base/io.h"
#include "base/budget.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

void rsi_backend_name(char p[32], uint64_t gen) {
    snprintf(p, 32, "map-%016llx", (unsigned long long)gen);
}
/* Keep the expected page checksums beside the sparse RID directory. This
 * lets a clone inherit the checksums of untouched pages without rereading them. */
rs_result rsi_snapshot_directory(mapping *s, backend_state *base, size_t pages) {
    if (!pages)
        return RS_OK;
    base->owner = s;
    base->first = rsi_alloc(s->budget, pages, sizeof(uint64_t) + 4);
    if (!base->first)
        return RS_NOMEM;
    base->checksums = (uint8_t *)(base->first + pages);
    return RS_OK;
}

static rs_result validate_page(const backend_state *base, uint32_t i, uint8_t *p, bool known) {
    uint32_t sum = rsi_u32(p + 12), count = rsi_u32(p + 8);
    rsi_set32(p + 12, 0);
    if (!count || count > ITEMS || (i + 1 < base->pages && count != ITEMS) || rsi_u64(p) != i ||
        (known && sum != rsi_u32(base->checksums + 4ull * i)) || sum != rsi_crc(p, PAGE))
        return RS_CORRUPT;
    rsi_set32(p + 12, sum);
    return RS_OK;
}
static rs_result read_page(const backend_state *base, uint32_t i, uint8_t *p) {
    rs_result e = rsi_transfer(base->fd, p, PAGE, PREFIX + (off_t)i * PAGE, false);
    return e ? e : validate_page(base, i, p, true);
}
static entry at(const uint8_t *page, uint32_t i) {
    const uint8_t *p = page + 16 + i * 16;
    return (entry){rsi_u64(p), rsi_u64(p + 8)};
}

rs_result rsi_backend_open(mapping *s, visit_ref visit, void *ctx) {
    if (!s->base.generation)
        return RS_OK;
    char path[32];
    rsi_backend_name(path, s->base.generation);
    s->base.fd = openat(s->dir, path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (s->base.fd < 0)
        return errno == ENOENT ? RS_CORRUPT : RS_IO;
    uint8_t h[PREFIX];
    rs_result e = rsi_transfer(s->base.fd, h, PREFIX, 0, false);
    if (e)
        return e;
    struct stat st;
    if (fstat(s->base.fd, &st))
        return RS_IO;
    s->base.pages = rsi_u32(h + 48);
    if (memcmp(h, "RIDMAP01", 8) || memcmp(h + 8, s->uuid, 16) ||
        rsi_u64(h + 24) != s->base.generation || rsi_u64(h + 32) != s->base.covered ||
        rsi_u32(h + 60) != rsi_crc(h, 60) || st.st_size != PREFIX + (off_t)s->base.pages * PAGE)
        return RS_CORRUPT;
    /* Legacy RIDMAP01 headers have eight zero bytes at offsets 52..59. */
    if (rsi_u64(h + 52) && memcmp(h + 52, "CRC1", 4))
        return RS_CORRUPT;
    e = rsi_snapshot_directory(s, &s->base, s->base.pages);
    if (e)
        return e;
    uint64_t prev = 0;

    for (uint32_t i = 0; i < s->base.pages; i++) {
        uint8_t p[PAGE];
        e = rsi_transfer(s->base.fd, p, PAGE, PREFIX + (off_t)i * PAGE, false);
        if (!e)
            e = validate_page(&s->base, i, p, false);
        if (e)
            return e;
        memcpy(s->base.checksums + 4ull * i, p + 12, 4);
        s->base.first[i] = rsi_u64(p + 16);
        for (uint32_t j = 0; j < rsi_u32(p + 8); j++) {
            entry v = at(p, j);
            if (v.id <= prev || v.id > s->base.reserved_rid || !v.addr || v.addr >= s->base.cut)
                return RS_CORRUPT;
            prev = v.id;
            if (visit && (e = visit(ctx, v.id, v.addr)))
                return e;
            s->base.live++;
        }
    }
    if (rsi_u64(h + 52) && rsi_u32(h + 56) != rsi_crc(s->base.checksums, 4ull * s->base.pages))
        return RS_CORRUPT;
    s->base.last_id = prev;
    return s->base.live == rsi_u64(h + 40) ? RS_OK : RS_CORRUPT;
}

static rs_result lookup_page(const uint8_t *p, bool dense, uint64_t offset, uint64_t id,
                             uint64_t *addr) {
    if (dense) {
        entry v = at(p, offset % ITEMS);
        if (v.id != id)
            return RS_CORRUPT;
        *addr = v.addr;
        return RS_OK;
    }
    uint32_t lo = 0, hi = rsi_u32(p + 8);
    while (lo < hi) {
        uint32_t m = (lo + hi) / 2;
        entry v = at(p, m);
        if (v.id == id) {
            *addr = v.addr;
            break;
        }
        if (v.id < id)
            lo = m + 1;
        else
            hi = m;
    }
    return RS_OK;
}

rs_result rsi_backend_lookup(const backend_state *base, uint64_t id, uint64_t *addr) {
    *addr = 0;
    if (!base->pages || id > base->last_id || id < base->first[0])
        return RS_OK;
    /* A strictly increasing run with exactly this many keys has no gaps.
     * Arithmetic locates the slot, but the complete page is still verified. */
    uint64_t offset = id - base->first[0];
    bool dense = base->last_id - base->first[0] == base->live - 1;
    uint32_t page = offset / ITEMS;
    if (!dense) {
        uint32_t lo = 0, hi = base->pages;
        while (lo < hi) {
            uint32_t m = lo + (hi - lo) / 2;
            if (base->first[m] <= id)
                lo = m + 1;
            else
                hi = m;
        }
        page = lo - 1;
    }
    uint8_t p[PAGE];
    /* A discarded candidate can share its generation with a later
     * retry. Only a published root may populate or consult the cache. */
    mapping *owner = base->owner;
    bool cached = owner && base == &owner->base && owner->cache;
    page_view view;
    if (cached && rsi_cache_acquire(owner, base->generation, page, &view)) {
        rs_result e = lookup_page(view.data, dense, offset, id, addr);
        rsi_cache_release(owner, view);
        return e;
    }
    rs_test_point("snapshot-lookup-page");
    rs_result e = read_page(base, page, p);
    if (e)
        return e;
    if (cached)
        rsi_cache_put(owner, base->generation, page, p);
    return lookup_page(p, dense, offset, id, addr);
}

typedef struct {
    int fd;
    uint32_t pages, n;
    uint64_t *first, total, last_id;
    uint8_t *buffer, *page, *checksums;
    uint32_t capacity, pending;
    bool cloned;
} builder;

/* Flush whole pages before publishing the header, including a short final group. */
static rs_result flush_pages(builder *b) {
    if (!b->pending)
        return RS_OK;
    off_t offset = PREFIX + (off_t)(b->pages - b->pending) * PAGE;
    rs_result e = rsi_transfer(b->fd, b->buffer, b->pending * PAGE, offset, true);
    b->pending = 0;
    return e;
}

static rs_result emit_page(builder *b) {
    if (!b->n)
        return RS_OK;
    rsi_set64(b->page, b->pages);
    rsi_set32(b->page + 8, b->n);
    rsi_set32(b->page + 12, rsi_crc(b->page, PAGE));
    memcpy(b->checksums + 4ull * b->pages, b->page + 12, 4);
    b->last_id = at(b->page, b->n - 1).id;
    b->first[b->pages] = rsi_u64(b->page + 16);
    rs_test_point("snapshot-page");
    b->pages++;
    b->n = 0;
    rs_result e = ++b->pending == b->capacity ? flush_pages(b) : RS_OK;
    b->page = b->buffer + b->pending * PAGE;
    memset(b->page, 0, PAGE);
    return e;
}

/* Retirement must prove that even the inherited output has no reference
 * to the source. Read the clone itself and check against the old directory. */
static rs_result check_retirement(const backend_state *base, builder *b, uint32_t end,
                                  uint32_t retire) {
    /* The preceding flush releases the whole output buffer. Its capacity
     * falls back to one page when the optional scratch allocation failed. */
    uint8_t target[4];
    rsi_set32(target, retire);
    for (uint32_t first = b->pages; first < end;) {
        uint32_t n = end - first;
        if (n > b->capacity)
            n = b->capacity;
        rs_result e = rsi_transfer(b->fd, b->buffer, n * PAGE, PREFIX + (off_t)first * PAGE, false);
        if (e)
            return e;
        for (uint32_t i = 0; i < n; i++) {
            uint8_t *p = b->buffer + i * PAGE;
            e = validate_page(base, first + i, p, true);
            if (e)
                return e;
            uint32_t count = rsi_u32(p + 8);
            for (uint32_t j = 0; j < count; j++)
                /* Compare the on-disk high word without unaligned integer loads. */
                if (!memcmp(p + 16 + j * 16 + 12, target, sizeof target))
                    return RS_BUSY;
        }
        first += n;
    }
    return RS_OK;
}

/* Called only at a common page boundary, before consuming any source entry.
 * The next first key also bounds holes where a late RID might be inserted. */
static rs_result reuse_pages(const backend_input *in, builder *b, const entry *next) {
    const backend_state *base = in->base;
    uint32_t end = b->pages;
    while (end < base->pages &&
           (!next || (end + 1 < base->pages && next->id >= base->first[end + 1])))
        end++;
    if (end == b->pages)
        return RS_OK;
    rs_result e = flush_pages(b);
    if (!e && in->retire) {
        rs_test_point("retire-check-start");
        e = check_retirement(base, b, end, in->retire);
        rs_test_point("retire-check-end");
    }
    if (e)
        return e;
    b->page = b->buffer;
    memset(b->page, 0, PAGE);
    memcpy(b->first + b->pages, base->first + b->pages, (end - b->pages) * sizeof *b->first);
    memcpy(b->checksums + 4ull * b->pages, base->checksums + 4ull * b->pages,
           4ull * (end - b->pages));
    b->total = end == base->pages ? base->live : (uint64_t)end * ITEMS;
    /* A deleted suffix may make an inherited interior page the new last. */
    b->last_id = end == base->pages ? base->last_id : 0;
    b->pages = end;
    return RS_OK;
}

static rs_result merge(const backend_input *in, builder *b, entry *delta) {
    uint8_t p[PAGE];
    uint32_t page = 0, i = 0, n = 0;
    size_t k = 0;
    while (page < in->base->pages || i < n || k < in->frozen->used) {
        if (i == n && page < in->base->pages) {
            if (b->cloned && !b->n && b->pages == page) {
                const entry *next = k < in->frozen->used ? delta + k : NULL;
                rs_result e = reuse_pages(in, b, next);
                if (e)
                    return e;
                if (page != b->pages) {
                    page = b->pages;
                    continue;
                }
            }
            rs_result e = read_page(in->base, page++, p);
            if (e)
                return e;
            i = 0;
            n = rsi_u32(p + 8);
        }
        entry v = i < n ? at(p, i) : (entry){0};
        if (k < in->frozen->used && (!v.id || delta[k].id <= v.id)) {
            if (v.id == delta[k].id)
                i++;
            v = delta[k++];
        } else
            i++;
        if (!v.addr)
            continue;
        if (in->retire && (v.addr >> 32) == in->retire)
            return RS_BUSY;
        uint8_t *dst = b->page + 16 + 16 * b->n;
        rsi_set64(dst, v.id);
        rsi_set64(dst + 8, v.addr);
        b->total++;
        if (++b->n == ITEMS) {
            rs_result e = emit_page(b);
            if (e)
                return e;
        }
    }
    rs_result e = emit_page(b);
    if (!e && b->pages && !b->last_id) {
        e = read_page(in->base, b->pages - 1, p);
        if (!e)
            b->last_id = at(p, rsi_u32(p + 8) - 1).id;
    }
    return e;
}

/* Early deletions can shift most of the file. Prefer sequential output
 * for those and dense or scattered updates. */
static int clone_source(const backend_input *in, const entry *delta, size_t count) {
    const backend_state *base = in->base;
    if (base->pages < SNAPSHOT_BATCH_PAGES)
        return -1;
    /* Sparse random writes can be much slower than sequential output.
     * Estimate contiguous changed runs from the immutable page directory. */
    uint32_t page = 0, previous = 0, runs = 0, touched = 0;
    for (size_t i = 0; i < count; i++) {
        while (page + 1 < base->pages && base->first[page + 1] <= delta[i].id)
            page++;
        if (!delta[i].addr && page < base->pages / 2)
            return -1;
        if (!i || page != previous)
            touched++;
        if (!i || page > previous + 1)
            runs++;
        previous = page;
    }
    if (touched > base->pages / 8 || runs > 1 + base->pages / 128)
        return -1;
    return base->fd;
}

rs_result rsi_backend_build(const backend_input *in, entry *delta, backend_state *out) {
    uint8_t single[PAGE];
    builder b = {.fd = -1,
                 .first = out->first,
                 .checksums = out->checksums,
                 .buffer = in->output ? in->output : single,
                 .capacity = in->output ? SNAPSHOT_BATCH_PAGES : 1};
    b.page = b.buffer;
    memset(b.page, 0, PAGE);
    rs_result e = RS_OK;
    size_t k = in->frozen->used;
    char path[32];
    rsi_backend_name(path, out->generation);
    if (!e && unlinkat(in->dir, path, 0) && errno != ENOENT)
        e = RS_IO;
    if (in->retire)
        rs_test_point("retire-output-start");
    if (!e)
        e = rsi_create_output(in->dir, path, clone_source(in, delta, k), &b.fd, &b.cloned);
    if (!e && b.cloned) {
        struct stat st;
        if (fstat(b.fd, &st))
            e = RS_IO;
        else if (st.st_size != PREFIX + (off_t)in->base->pages * PAGE)
            e = RS_CORRUPT;
        else
            rs_test_point("snapshot-cloned");
    }
    if (in->retire)
        rs_test_point("retire-output-ready");
    if (!e)
        e = merge(in, &b, delta);
    if (!e)
        e = flush_pages(&b);
    if (!e && b.cloned && b.pages < in->base->pages) {
        if (rs_test_fail("snapshot-truncate") || ftruncate(b.fd, PREFIX + (off_t)b.pages * PAGE))
            e = RS_IO;
        else
            rs_test_point("snapshot-truncated");
    }
    if (!e) {
        uint8_t h[PREFIX] = {0};
        memcpy(h, "RIDMAP01", 8);
        memcpy(h + 8, in->uuid, 16);
        rsi_set64(h + 24, out->generation);
        rsi_set64(h + 32, out->covered);
        rsi_set64(h + 40, b.total);
        rsi_set32(h + 48, b.pages);
        memcpy(h + 52, "CRC1", 4);
        rsi_set32(h + 56, rsi_crc(b.checksums, 4ull * b.pages));
        rsi_set32(h + 60, rsi_crc(h, 60));
        e = rsi_transfer(b.fd, h, PREFIX, 0, true);
    }
    if (in->retire)
        rs_test_point("retire-sync-start");
    if (!e)
        e = rsi_flush(b.fd);
    if (!e)
        e = rsi_flush(in->dir);

    if (in->retire)
        rs_test_point("retire-sync-end");
    out->fd = b.fd;
    out->pages = b.pages;
    out->live = b.total;
    out->last_id = b.last_id;
    return e;
}
rs_result rsi_backend_walk(const mapping *s, visit_ref visit, void *ctx) {
    for (uint32_t i = 0; i < s->base.pages; i++) {
        uint8_t page[PAGE];
        rs_result e = read_page(&s->base, i, page);
        if (e)
            return e;
        for (uint32_t j = 0; j < rsi_u32(page + 8); j++) {
            entry v = at(page, j);
            e = visit(ctx, v.id, v.addr);
            if (e)
                return e;
        }
    }
    return RS_OK;
}

rs_result rsi_backend_prepare(mapping *s, backend_state *next, uint64_t bytes) {
    if (bytes / PAGE > UINT32_MAX)
        return RS_LIMIT;
    return rsi_snapshot_directory(s, next, bytes / PAGE);
}
void rsi_backend_close(backend_state *base) {
    if (base->fd >= 0)
        close(base->fd);
    rsi_free(base->first);
}
void rsi_backend_retire(mapping *s, backend_state *old) {
    rsi_backend_close(old);
    if (old->generation) {
        char path[32];
        rsi_backend_name(path, old->generation);
        unlinkat(s->dir, path, 0);
    }
}
rs_result rsi_backend_cleanup(mapping *s) {
    char path[32];
    if (s->base.generation > 1) {
        snprintf(path, sizeof path, "map-%016llx", (unsigned long long)(s->base.generation - 1));
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    if (s->base.generation < UINT64_MAX) {
        snprintf(path, sizeof path, "map-%016llx", (unsigned long long)(s->base.generation + 1));
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    return RS_OK;
}

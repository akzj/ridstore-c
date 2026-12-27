#include "mapping/runs.h"

/* Sparse high digits in the directory, low digit indexes a complete leaf.
 * Radix 510 leaves exactly 16 bytes for the prefix, shape and CRC. */
enum { FANOUT = (PAGE - 16) / 8 };
static uint64_t prefix(uint64_t id) {
    return (id - 1) / FANOUT;
}
static unsigned slot(uint64_t id) {
    return (id - 1) % FANOUT;
}
static uint8_t *address(uint8_t *p, unsigned n) {
    return p + 16 + 8 * n;
}
rs_result rsi_run_validate(const uint8_t *p, uint64_t *last, uint64_t high) {
    uint64_t key = rsi_u64(p);
    if (!high || key > prefix(high) || key + 1 <= *last)
        return RS_CORRUPT;
    uint32_t shape = rsi_u32(p + 8), extra = shape >> 16;
    if (extra) {
        unsigned n = shape & 65535;
        if (extra > 15 || n > ITEMS || key + extra > prefix(high))
            return RS_CORRUPT;
        uint64_t prev = 0;
        for (unsigned i = 0; i < n; i++) {
            uint64_t id = rsi_u64(p + 16 + i * 16);
            if (id <= prev || id > high || prefix(id) < key || prefix(id) > key + extra ||
                !rsi_u64(p + 24 + i * 16))
                return RS_CORRUPT;
            prev = id;
        }
        *last = key + extra + 1;
        return RS_OK;
    }
    if (shape != FANOUT)
        return RS_CORRUPT;
    *last = key + 1;
    if (key == prefix(high)) {
        for (unsigned i = slot(high) + 1; i < FANOUT; i++)
            if (rsi_u64(p + 16 + 8 * i))
                return RS_CORRUPT;
    }
    return RS_OK;
}
static uint32_t locate(const run *r, uint64_t key) {
    if (r->pages && key >= r->index[0].key) {
        uint64_t n = key - r->index[0].key;
        if (n < r->pages && r->index[n].key == key)
            return (uint32_t)n;
    }
    return lower(r, key);
}
static const run *find_leaf(const run_set *set, uint64_t key, uint32_t *page) {
    for (unsigned i = 0; set && i < set->n + set->partial; i++) {
        const run *r = &set->files[i];
        uint32_t j = locate(r, key);
        if (j && (j == r->pages || r->index[j].key != key))
            j--;
        if (j >= r->pages || key - r->index[j].key > r->index[j].extra)
            continue;
        *page = j;
        return r;
    }
    return NULL;
}
/* Builders need an entire writable leaf, even when its source is packed. */
static rs_result leaf(const run_set *set, uint64_t key, uint8_t *p) {
    uint32_t j;
    const run *r = find_leaf(set, key, &j);
    if (r) {
        if (!r->index[j].extra)
            return read_block(r, j, p);
        uint8_t packed[PAGE];
        rs_result e = read_block(r, j, packed);
        if (e)
            return e;
        memset(p, 0, PAGE);
        rsi_set64(p, key);
        rsi_set32(p + 8, FANOUT);
        for (unsigned k = 0; k < (rsi_u32(packed + 8) & 65535); k++) {
            uint64_t id = rsi_u64(packed + 16 + 16 * k);
            if (prefix(id) == key)
                rsi_set64(address(p, slot(id)), rsi_u64(packed + 24 + 16 * k));
        }
        return RS_OK;
    }
    memset(p, 0, PAGE);
    rsi_set64(p, key);
    rsi_set32(p + 8, FANOUT);
    return RS_OK;
}
static uint64_t lookup_page(const uint8_t *p, uint64_t id, bool packed) {
    if (!packed)
        return rsi_u64(p + 16 + 8 * slot(id));
    uint32_t lo = 0, hi = rsi_u32(p + 8) & 65535;
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        const uint8_t *pair = p + 16 + 16 * mid;
        uint64_t key = rsi_u64(pair);
        if (key == id)
            return rsi_u64(pair + 8);
        if (key < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    /* Even an empty prefix in this leaf masks all older versions. */
    return 0;
}
rs_result rsi_backend_lookup(const backend_state *b, uint64_t id, uint64_t *addr) {
    *addr = 0;
    if (!b->set || id > b->reserved_rid)
        return RS_OK;
    uint32_t j;
    const run *r = find_leaf(b->set, prefix(id), &j);
    if (!r)
        return RS_OK;
    uint8_t buf[PAGE];
    page_view view;
    rs_result e = point_block(r, j, buf, &view);
    if (e)
        return e;
    *addr = lookup_page(view.data, id, r->index[j].extra != 0);
    if (view.slot)
        rsi_cache_release(r->owner, view);
    return RS_OK;
}
/* Pack only consecutive complete sparse leaves. Even empty prefixes
 * explicitly shadow older generations within the covered interval. */
typedef struct {
    uint8_t page[PAGE];
    unsigned leaves, count;
} packer;
static rs_result flush_sparse(run_writer *w, packer *a) {
    if (!a->leaves)
        return RS_OK;
    if (a->leaves == 1) {
        uint8_t dense[PAGE] = {0};
        rsi_set64(dense, rsi_u64(a->page));
        rsi_set32(dense + 8, FANOUT);
        for (unsigned i = 0; i < a->count; i++)
            rsi_set64(address(dense, slot(rsi_u64(a->page + 16 + i * 16))),
                      rsi_u64(a->page + 24 + i * 16));
        a->leaves = a->count = 0;
        return emit_block(w, dense);
    }
    rsi_set32(a->page + 8, ((a->leaves - 1) << 16) | a->count);
    a->leaves = a->count = 0;
    return emit_block(w, a->page);
}
/* Check the complete replacement leaf, including inherited siblings.
 * Only a full merge may drop an empty prefix. */
static rs_result append_leaf(run_writer *w, packer *a, uint8_t *p, uint32_t retire,
                             bool keep_empty) {
    uint64_t key = rsi_u64(p);
    unsigned n = 0;
    for (unsigned i = 0; i < FANOUT; i++) {
        uint64_t addr = rsi_u64(address(p, i));
        if (retire && (addr >> 32) == retire)
            return RS_BUSY;
        n += addr != 0;
    }
    if (!n && !keep_empty)
        return RS_OK;
    if (a->leaves &&
        (a->count + n > ITEMS || a->leaves == 16 || rsi_u64(a->page) + a->leaves != key)) {
        rs_result e = flush_sparse(w, a);
        if (e)
            return e;
    }
    if (n > ITEMS)
        return emit_block(w, p);
    if (!a->leaves) {
        memset(a->page, 0, PAGE);
        rsi_set64(a->page, key);
    }
    a->leaves++;
    for (unsigned i = 0; i < FANOUT; i++) {
        uint64_t addr = rsi_u64(address(p, i));
        if (!addr)
            continue;
        rsi_set64(a->page + 16 + a->count * 16, key * FANOUT + i + 1);
        rsi_set64(a->page + 24 + a->count * 16, addr);
        a->count++;
    }
    return RS_OK;
}
/* Visit each prefix once, preferring the newest complete leaf. */
static rs_result walk(const run_set *set, const entry *delta, size_t n, run_writer *w,
                      visit_ref visit, void *ctx, uint32_t retire) {
    packer a = {0};
    uint32_t at[MAX_RUNS] = {0}, offset[MAX_RUNS] = {0};
    size_t k = 0;
    for (;;) {
        uint64_t key = k < n ? prefix(delta[k].id) : UINT64_MAX;
        for (unsigned i = 0; set && i < set->n; i++) {
            const run *r = &set->files[i];
            if (at[i] < r->pages && r->index[at[i]].key + offset[i] < key)
                key = r->index[at[i]].key + offset[i];
        }
        if (key == UINT64_MAX)
            return flush_sparse(w, &a);
        uint8_t p[PAGE];
        rs_result e = leaf(set, key, p);
        if (e)
            return e;
        for (unsigned i = 0; set && i < set->n; i++) {
            const run *r = &set->files[i];
            if (at[i] < r->pages && r->index[at[i]].key + offset[i] == key &&
                ++offset[i] > r->index[at[i]].extra) {
                offset[i] = 0;
                at[i]++;
            }
        }
        while (k < n && prefix(delta[k].id) == key) {
            rsi_set64(address(p, slot(delta[k].id)), delta[k].addr);
            k++;
        }
        if (w) {
            e = append_leaf(w, &a, p, retire, set && set->partial);
            if (e)
                return e;
        } else if (visit) {
            for (unsigned i = 0; i < FANOUT; i++) {
                uint64_t addr = rsi_u64(address(p, i));
                if (addr && (e = visit(ctx, key * FANOUT + i + 1, addr)))
                    return e;
            }
        }
    }
}
rs_result rsi_run_walk(const run_set *set, visit_ref visit, void *ctx) {
    return walk(set, NULL, 0, NULL, visit, ctx, 0);
}
rs_result rsi_run_build(const backend_input *in, const entry *delta, run_writer *w, bool merge) {
    packer a = {0};
    size_t n = in->frozen->used;
    if (merge)
        return walk(in->base->set, delta, n, w, NULL, NULL, in->retire);
    for (size_t i = 0; i < n;) {
        uint64_t key = prefix(delta[i].id);
        uint8_t p[PAGE];
        rs_result e = leaf(in->base->set, key, p);
        if (e)
            return e;
        do {
            rsi_set64(address(p, slot(delta[i].id)), delta[i].addr);
            i++;
        } while (i < n && prefix(delta[i].id) == key);
        /* An empty leaf masks every older version until a full merge. */
        if ((e = append_leaf(w, &a, p, in->retire, true)))
            return e;
    }
    return flush_sparse(w, &a);
}

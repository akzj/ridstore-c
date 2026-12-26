#include "runs.h"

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
    if (!high || key > prefix(high) || key + 1 <= *last || rsi_u32(p + 8) != FANOUT)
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
static rs_result leaf(const run_set *set, uint64_t key, uint8_t *p) {
    for (unsigned i = 0; set && i < set->n; i++) {
        const run *r = &set->files[i];
        uint32_t j = locate(r, key);
        if (j < r->pages && r->index[j].key == key)
            return read_block(r, j, p);
    }
    memset(p, 0, PAGE);
    rsi_set64(p, key);
    rsi_set32(p + 8, FANOUT);
    return RS_OK;
}
rs_result rsi_backend_lookup(const backend_state *b, uint64_t id, uint64_t *addr) {
    if (!b->set || id > b->reserved_rid) {
        *addr = 0;
        return RS_OK;
    }
    uint8_t p[PAGE];
    rs_result e = leaf(b->set, prefix(id), p);
    if (!e)
        *addr = rsi_u64(address(p, slot(id)));
    return e;
}
/* Visit each prefix once, preferring the newest complete leaf. */
static rs_result walk(const run_set *set, const entry *delta, size_t n, run_writer *w,
                      visit_ref visit, void *ctx, uint32_t retire) {
    uint32_t at[MAX_RUNS] = {0};
    size_t k = 0;
    for (;;) {
        uint64_t key = k < n ? prefix(delta[k].id) : UINT64_MAX;
        for (unsigned i = 0; set && i < set->n; i++) {
            const run *r = &set->files[i];
            if (at[i] < r->pages && r->index[at[i]].key < key)
                key = r->index[at[i]].key;
        }
        if (key == UINT64_MAX)
            return RS_OK;
        uint8_t p[PAGE];
        rs_result e = leaf(set, key, p);
        if (e)
            return e;
        for (unsigned i = 0; set && i < set->n; i++) {
            const run *r = &set->files[i];
            if (at[i] < r->pages && r->index[at[i]].key == key)
                at[i]++;
        }
        while (k < n && prefix(delta[k].id) == key) {
            rsi_set64(address(p, slot(delta[k].id)), delta[k].addr);
            k++;
        }
        bool any = false;
        for (unsigned i = 0; i < FANOUT; i++) {
            uint64_t a = rsi_u64(address(p, i));
            if (!a)
                continue;
            any = true;
            if (retire && (a >> 32) == retire)
                return RS_BUSY;
            if (visit && (e = visit(ctx, key * FANOUT + i + 1, a)))
                return e;
        }
        if (w && any && (e = emit_block(w, p)))
            return e;
    }
}
rs_result rsi_run_walk(const run_set *set, visit_ref visit, void *ctx) {
    return walk(set, NULL, 0, NULL, visit, ctx, 0);
}
rs_result rsi_run_build(const backend_input *in, const entry *delta, run_writer *w, bool merge) {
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
        if ((e = emit_block(w, p)))
            return e;
    }
    return RS_OK;
}

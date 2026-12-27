#include "mapping/runs.h"

/* A dense block has no holes. Zero is an explicit deletion in either
 * encoding. Only a merge covering every older table can omit a tombstone. */
#define DENSE UINT32_C(0x80000000)
enum { DENSE_ITEMS = (PAGE - 16) / 8 };
static uint32_t count(const uint8_t *p) {
    return rsi_u32(p + 8) & ~DENSE;
}
static entry at(const uint8_t *p, uint32_t i) {
    if (rsi_u32(p + 8) & DENSE)
        return (entry){rsi_u64(p) + i, rsi_u64(p + 16 + i * 8)};
    return (entry){rsi_u64(p + 16 + i * 16), rsi_u64(p + 24 + i * 16)};
}
rs_result rsi_run_validate(const uint8_t *p, uint64_t *last, uint64_t high) {
    uint32_t n = count(p);
    if (!n || n > ((rsi_u32(p + 8) & DENSE) ? DENSE_ITEMS : ITEMS) || rsi_u64(p) != at(p, 0).id)
        return RS_CORRUPT;
    for (uint32_t i = 0; i < n; i++) {
        entry v = at(p, i);
        if (v.id <= *last || v.id > high)
            return RS_CORRUPT;
        *last = v.id;
    }
    return RS_OK;
}

/* One optional 256-byte Bloom filter per incremental page, at most
 * 64 KiB per run. A missing filter always falls back to a verified read. */
enum { WORDS = 32 };
void rsi_filter_init(mapping *s, run *r, uint32_t pages) {
    if (pages >= 2 && pages <= 256)
        r->filters = rsi_alloc_class(s->budget, MEMORY_CLIENT, pages, WORDS * sizeof(uint64_t));
}
bool rsi_backend_trim(backend_state *base) {
    bool released = false;
    for (unsigned i = 0; base->set && i < base->set->n; i++) {
        run *r = &base->set->files[i];
        if (r->filters) {
            rsi_free(r->filters);
            r->filters = NULL;
            released = true;
        }
    }
    return released;
}
static bool bloom(uint64_t *bits, uint64_t id, bool insert) {
    uint64_t h = id * UINT64_C(11400714819323198485);
    h ^= h >> 31;
    h *= UINT64_C(0x94d049bb133111eb);
    for (unsigned i = 0; i < 5; i++, h >>= 11) {
        uint64_t *word = bits + ((h >> 6) & 31);
        uint64_t mask = UINT64_C(1) << (h & 63);
        if (insert)
            *word |= mask;
        else if (!(*word & mask))
            return false;
    }
    return true;
}
void rsi_filter_add(run *r, uint32_t page, const uint8_t *p) {
    if (!r->filters)
        return;
    uint32_t n = count(p);
    for (uint32_t i = 0; i < n; i++)
        bloom(r->filters + page * WORDS, at(p, i).id, true);
}

/* Return true for a tombstone as well. Only a missing key can fall
 * through to older runs. */
static bool lookup_page(const uint8_t *p, uint64_t id, uint64_t *addr) {
    uint32_t lo = 0, hi = count(p);
    if (rsi_u32(p + 8) & DENSE) {
        uint64_t off = id - rsi_u64(p);
        if (off >= hi)
            return false;
        *addr = at(p, (uint32_t)off).addr;
        return true;
    }
    while (lo < hi) {
        uint32_t m = lo + (hi - lo) / 2;
        entry v = at(p, m);
        if (v.id == id) {
            *addr = v.addr;
            return true;
        }
        if (v.id < id)
            lo = m + 1;
        else
            hi = m;
    }
    return false;
}

rs_result rsi_backend_lookup(const backend_state *base, uint64_t id, uint64_t *addr) {
    const run_set *set = base->set;
    *addr = 0;
    for (unsigned j = 0; set && j < set->n; j++) {
        const run *r = &set->files[j];
        if (!r->pages || id > r->last || id < r->index[0].key)
            continue;
        uint32_t i = lower(r, id);
        if (i == r->pages || r->index[i].key != id)
            i--;
        if (r->filters && !bloom(r->filters + i * WORDS, id, false))
            continue;
        uint8_t buf[PAGE];
        page_view view;
        rs_result e = point_block(r, i, buf, &view);
        if (e)
            return e;
        bool found = lookup_page(view.data, id, addr);
        if (view.slot)
            rsi_cache_release(r->owner, view);
        if (found)
            return RS_OK;
    }
    return RS_OK;
}

typedef struct {
    run_writer *w;
    entry buffer[DENSE_ITEMS];
    unsigned n;
    bool dense;
    uint32_t retire;
} output;
static rs_result emit(output *o) {
    if (!o->n)
        return RS_OK;
    uint8_t p[PAGE] = {0};
    rsi_set64(p, o->buffer[0].id);
    rsi_set32(p + 8, o->n | (o->dense ? DENSE : 0));
    for (unsigned i = 0; i < o->n; i++) {
        entry v = o->buffer[i];
        if (o->dense)
            rsi_set64(p + 16 + 8 * i, v.addr);
        else {
            rsi_set64(p + 16 + 16 * i, v.id);
            rsi_set64(p + 24 + 16 * i, v.addr);
        }
    }
    rsi_filter_add(o->w->dest, o->w->dest->pages, p);
    o->w->dest->last = o->buffer[o->n - 1].id;
    o->n = 0;
    return emit_block(o->w, p);
}
static rs_result append(void *ctx, uint64_t id, uint64_t addr) {
    output *o = ctx;
    if (o->retire && (addr >> 32) == o->retire)
        return RS_BUSY;
    if (o->n && id != o->buffer[o->n - 1].id + 1) {
        if (o->n >= ITEMS) {
            rs_result e = emit(o);
            if (e)
                return e;
        }
        o->dense = false;
    }
    if (!o->n)
        o->dense = true;
    o->buffer[o->n++] = (entry){id, addr};
    return o->n == (o->dense ? DENSE_ITEMS : ITEMS) ? emit(o) : RS_OK;
}
typedef struct {
    const run *r;
    uint8_t p[PAGE];
    uint32_t page, slot, n;
    entry current;
} cursor;
static rs_result advance(cursor *c) {
    if (c->slot == c->n) {
        if (c->page == c->r->pages) {
            c->current = (entry){0};
            return RS_OK;
        }
        rs_result e = read_block(c->r, c->page++, c->p);
        if (e)
            return e;
        c->slot = 0;
        c->n = count(c->p);
    }
    c->current = at(c->p, c->slot++);
    return RS_OK;
}

/* Bounded k-way merge. Delta wins ties, followed by newest file first.
 * Consume all copies before emitting the winning logical value. */
static rs_result merge_all(const run_set *set, const entry *delta, size_t n, visit_ref visit,
                           void *ctx) {
    cursor cursors[MAX_RUNS];
    unsigned runs = set ? set->n : 0;
    for (unsigned i = 0; i < runs; i++) {
        cursor *c = &cursors[i];
        c->r = &set->files[i];
        c->page = c->slot = c->n = 0;
        rs_result e = advance(c);
        if (e)
            return e;
    }
    size_t k = 0;
    for (;;) {
        /* Drain the leading cursor until another source can compete.
         * Equality stops the fast path so every duplicate is consumed. */
        entry winner = k < n ? delta[k] : (entry){0};
        unsigned source = runs;
        for (unsigned i = 0; i < runs; i++) {
            entry v = cursors[i].current;
            if (v.id && (!winner.id || v.id < winner.id)) {
                winner = v;
                source = i;
            }
        }
        if (!winner.id)
            return RS_OK;
        uint64_t limit = source != runs && k < n ? delta[k].id : 0;
        for (unsigned i = 0; i < runs; i++) {
            if (i == source)
                continue;
            if (cursors[i].current.id == winner.id) {
                rs_result e = advance(&cursors[i]);
                if (e)
                    return e;
            }
            uint64_t next = cursors[i].current.id;
            if (next && (!limit || next < limit))
                limit = next;
        }
        do {
            if (winner.addr || (set && set->partial)) {
                rs_result e = visit(ctx, winner.id, winner.addr);
                if (e)
                    return e;
            }
            if (source == runs) {
                k++;
                winner = k < n ? delta[k] : (entry){0};
            } else {
                rs_result e = advance(&cursors[source]);
                if (e)
                    return e;
                winner = cursors[source].current;
            }
        } while (winner.id && (!limit || winner.id < limit));
    }
}
rs_result rsi_run_walk(const run_set *set, visit_ref visit, void *ctx) {
    return merge_all(set, NULL, 0, visit, ctx);
}
rs_result rsi_run_build(const backend_input *in, const entry *delta, run_writer *w, bool merge) {
    output o = {.w = w, .retire = in->retire};
    size_t n = in->frozen->used;
    rs_result e = RS_OK;
    if (!merge)
        rsi_filter_init(w->owner, w->dest, (uint32_t)((n + ITEMS - 1) / ITEMS));
    if (merge && in->base->set && in->base->set->partial) {
        /* A dense input page can become two sparse output pages. */
        uint64_t bound = (n + ITEMS - 1) / ITEMS;
        for (unsigned i = 0; i < in->base->set->n; i++)
            bound += 2ull * in->base->set->files[i].pages;
        if (bound <= 256)
            rsi_filter_init(w->owner, w->dest, (uint32_t)bound);
    }
    if (merge)
        e = merge_all(in->base->set, delta, n, append, &o);
    else
        for (size_t i = 0; !e && i < n; i++)
            e = append(&o, delta[i].id, delta[i].addr);
    return e ? e : emit(&o);
}

#include "mapping/mapping.h"
#include "mapping/delta.h"
#include "base/codec.h"

void rsi_mapping_init(mapping *m, int dir, const uint8_t uuid[16], memory_budget *budget) {
    *m = (mapping){.dir = dir, .uuid = uuid, .budget = budget, .base.fd = -1};
    atomic_init(&m->mapping_hits, 0);
    atomic_init(&m->mapping_misses, 0);
}
void rsi_mapping_destroy(mapping *m) {
    rsi_backend_close(&m->base);
    rsi_free(m->cache);
    rsi_free(m->active.items);
    rsi_free(m->frozen.items);
}
rs_result rsi_mapping_reserve(mapping *m, size_t extra, uint32_t limit) {
    return extra > limit ? RS_LIMIT : rsi_delta_reserve(m->budget, &m->active, extra);
}
bool rsi_mapping_overlay(const mapping *s, uint64_t id, uint64_t *out) {
    entry *v = s->active.slots ? rsi_delta_slot(s->active.items, s->active.slots, id) : NULL;
    if ((!v || !v->id) && s->frozen.slots)
        v = rsi_delta_slot(s->frozen.items, s->frozen.slots, id);
    if (v && v->id) {
        *out = v->addr;
        return true;
    }
    return false;
}
rs_result rsi_mapping_get(const mapping *s, uint64_t id, uint64_t *out) {
    if (rsi_mapping_overlay(s, id, out))
        return RS_OK;
    return rsi_backend_lookup(&s->base, id, out);
}
void rsi_mapping_apply(mapping *s, const uint8_t *p, uint32_t n) {
    for (uint32_t i = 0; i < n; i += 16) {
        uint64_t id = rsi_u64(p + i);
        entry *v = rsi_delta_slot(s->active.items, s->active.slots, id);
        if (!v->id)
            s->active.used++;
        *v = (entry){id, rsi_u64(p + i + 8)};
    }
    s->seq++;
}

rs_result rsi_mapping_replay(mapping *m, const uint8_t *items, uint32_t len, uint32_t limit) {
    /* A crash during checkpoint construction can leave two deltas. */
    size_t extra = len / CHANGE_BYTES;
    if (!len || len % CHANGE_BYTES || m->active.used + extra > 2ull * limit)
        return RS_CORRUPT;
    size_t slots = m->active.slots;
    rs_result e = rsi_mapping_reserve(m, extra, limit);
    if (e == RS_NOMEM && rsi_backend_trim(&m->base))
        e = rsi_mapping_reserve(m, extra, limit);
    if (e)
        return e;
    rsi_mapping_apply(m, items, len);
    /* Growth can succeed by borrowing space reserved for the future
     * Writer buffers. Give that space back before starting workers. */
    if (slots != m->active.slots &&
        m->budget->limit - atomic_load(&m->budget->bytes) < m->budget->reserve)
        rsi_backend_trim(&m->base);
    return RS_OK;
}

/* Never let a failed unlink age past the backend's bounded recovery
 * window. The installed root still identifies every retained generation. */
rs_result rsi_mapping_retry_cleanup(mapping *m) {
    if (m->cleanup_error)
        m->cleanup_error = rsi_backend_cleanup(m);
    return m->cleanup_error;
}

rs_result rsi_mapping_prepare(mapping *m, map_candidate *c) {
    rs_result e = rsi_mapping_retry_cleanup(m);
    if (e)
        return e;
    if (m->base.generation == UINT64_MAX)
        return RS_LIMIT;
    c->next.fd = -1;
    c->next.generation = m->base.generation + 1;
    c->next.covered = m->seq;
    c->bytes = rsi_backend_bytes(&m->base, m->active.used);
    e = rsi_backend_prepare(m, &c->next, c->bytes);
    if (e)
        return e;
    c->sorted = rsi_alloc(m->budget, m->active.used + 1, sizeof(entry));
    if (!c->sorted) {
        rsi_backend_close(&c->next);
        return RS_NOMEM;
    }
    return RS_OK;
}
void rsi_mapping_freeze(mapping *m) {
    m->frozen = m->active;
    m->active = (delta_table){0};
}
rs_result rsi_mapping_build(mapping *m, map_candidate *c, uint32_t retire) {
    backend_input in = {.dir = m->dir,
                        .uuid = m->uuid,
                        .base = &m->base,
                        .frozen = &m->frozen,
                        .retire = retire,
                        .batch_output = c->bytes >= SNAPSHOT_BATCH_PAGES * PAGE,
                        .owner = m};
    rsi_sorted_delta(in.frozen, c->sorted);
    rs_result e = rsi_backend_build(&in, c->sorted, &c->next);
    rsi_free(c->sorted);
    c->sorted = NULL;
    return e;
}
void rsi_mapping_discard(map_candidate *c) {
    rsi_backend_close(&c->next);
    rsi_free(c->sorted);
}
void rsi_mapping_publish(mapping *m, map_candidate *c) {
    backend_state old = m->base;
    m->base = c->next;
    m->cleanup_error = rsi_backend_retire(m, &old);
    rsi_free(m->frozen.items);
    m->frozen = (delta_table){0};
}

typedef struct {
    const mapping *map;
    uint64_t count;
} live_count;
static rs_result count_base(void *ctx, uint64_t id, uint64_t addr) {
    (void)addr;
    live_count *c = ctx;
    uint64_t shadow;
    if (!rsi_mapping_overlay(c->map, id, &shadow))
        c->count++;
    return RS_OK;
}

/* Count each published RID in its newest layer only. No allocations or
 * point reads on behalf of normal commits or status polling. */
rs_result rsi_mapping_count(const mapping *m, uint64_t *out) {
    live_count c = {.map = m};
    rs_result e = rsi_backend_walk(m, count_base, &c);
    if (e)
        return e;
    for (size_t i = 0; i < m->frozen.slots; i++) {
        entry v = m->frozen.items[i];
        if (v.addr && (!m->active.slots ||
                       !rsi_delta_slot(m->active.items, m->active.slots, v.id)->id))
            c.count++;
    }
    for (size_t i = 0; i < m->active.slots; i++)
        if (m->active.items[i].addr)
            c.count++;
    *out = c.count;
    return RS_OK;
}

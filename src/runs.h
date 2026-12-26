#ifndef RIDSTORE_RUNS_H
#define RIDSTORE_RUNS_H
#include "backend.h"
#include "codec.h"
#include "io.h"
#include "budget.h"

/* Immutable chain, newest first. A generation names its immediate ancestor.
 * A complete merge starts a new chain. All handles belong to one root. */
enum { MAX_RUNS = 8 };
typedef struct {
    uint64_t key;
    uint32_t crc;
} fence;
typedef struct {
    int fd;
    uint32_t pages, header_crc;
    uint64_t gen, covered, last;
    fence *index;
#ifdef RSI_LSM
    uint64_t *filters;
#endif
} run;
typedef struct run_set {
    unsigned n;
    bool borrowed;
    run files[MAX_RUNS];
} run_set;
static inline uint32_t lower(const run *r, uint64_t key) {
    uint32_t l = 0, h = r->pages;
    while (l < h) {
        uint32_t m = l + (h - l) / 2;
        if (r->index[m].key < key)
            l = m + 1;
        else
            h = m;
    }
    return l;
}
static inline rs_result read_block(const run *r, uint32_t i, uint8_t *buf) {
    rs_test_point("snapshot-lookup-page");
    rs_result e = rsi_transfer(r->fd, buf, PAGE, PREFIX + (off_t)i * PAGE, false);
    if (e)
        return e;
    uint32_t crc = rsi_u32(buf + 12);
    rsi_set32(buf + 12, 0);
    if (crc != r->index[i].crc || crc != rsi_crc(buf, PAGE) || rsi_u64(buf) != r->index[i].key)
        return RS_CORRUPT;
    return RS_OK;
}
typedef struct {
    rs_store *owner;
    run *dest;
    size_t capacity;
    uint8_t *buf;
    unsigned pending;
} run_writer;
static inline rs_result flush_run(run_writer *w) {
    if (!w->pending)
        return RS_OK;
    rs_result e = rsi_transfer(w->dest->fd, w->buf, w->pending * PAGE,
                               PREFIX + (off_t)(w->dest->pages - w->pending) * PAGE, true);
    w->pending = 0;
    return e;
}
static inline rs_result emit_block(run_writer *w, uint8_t *buf) {
    run *r = w->dest;
    if (r->pages == UINT32_MAX)
        return RS_LIMIT;
    if (r->pages == w->capacity) {
        size_t cap = w->capacity ? 2 * w->capacity : 4;
        if (cap <= w->capacity || cap > SIZE_MAX / sizeof(fence))
            return RS_LIMIT;
        fence *index = rsi_grow(w->owner, r->index, cap * sizeof(fence));
        if (!index)
            return RS_NOMEM;
        w->capacity = cap;
        r->index = index;
    }
    rsi_set32(buf + 12, 0);
    uint32_t crc = rsi_crc(buf, PAGE);
    rsi_set32(buf + 12, crc);
    r->index[r->pages] = (fence){rsi_u64(buf), crc};
    rs_test_point("snapshot-page");
    if (!w->buf)
        return rsi_transfer(r->fd, buf, PAGE, PREFIX + (off_t)r->pages++ * PAGE, true);
    memcpy(w->buf + w->pending * PAGE, buf, PAGE);
    r->pages++;
    return ++w->pending == SNAPSHOT_BATCH_PAGES ? flush_run(w) : RS_OK;
}
typedef rs_result (*visit_ref)(void *, uint64_t, uint64_t);
#ifdef RSI_LSM
void rsi_filter_init(rs_store *s, run *r, uint32_t pages);
void rsi_filter_add(run *r, uint32_t page, const uint8_t *p);
#endif
rs_result rsi_run_walk(const run_set *set, visit_ref visit, void *ctx);
rs_result rsi_run_build(const backend_input *in, const entry *delta, run_writer *w, bool merge);
rs_result rsi_run_validate(const uint8_t *p, uint64_t *last, uint64_t high);
#endif

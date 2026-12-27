#include "mapping/files.h"
#include "mapping/runs.h"
#include "base/codec.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

void rsi_backend_name(char p[32], uint64_t gen) {
    snprintf(p, 32, "map-%016llx", (unsigned long long)gen);
}
rs_result rsi_backend_prepare(mapping *s, backend_state *next, uint64_t bytes) {
    (void)bytes;
    next->set = rsi_alloc(s->budget, 1, sizeof(run_set));
    return next->set ? RS_OK : RS_NOMEM;
}
void rsi_backend_close(backend_state *b) {
    if (!b->set)
        return;
    unsigned owned = b->set->borrowed ? 1 : b->set->n;
    for (unsigned i = 0; i < owned; i++) {
        run *r = &b->set->files[i];
        if (r->fd >= 0)
            close(r->fd);
        rsi_free(r->index);
#ifdef RSI_LSM
        rsi_free(r->filters);
#endif
    }
    rsi_free(b->set);
    b->set = NULL;
}
rs_result rsi_backend_retire(mapping *s, backend_state *old) {
    s->base.set->borrowed = false;
    if (!old->set)
        return RS_OK;
    /* The retained suffix has moved to the new root. Free only replaced files. */
    old->set->n -= s->base.set->n - 1;
    rs_result e = RS_OK;
    for (unsigned i = 0; i < old->set->n; i++) {
        if (rsi_remove_generation(s->dir, old->set->files[i].gen))
            e = RS_IO;
        rs_test_point("merge-unlink");
    }
    rsi_backend_close(old);
    return e;
}
rs_result rsi_backend_cleanup(mapping *s) {
    uint64_t gen = s->base.generation;
    /* An interrupted full merge can leave a distant retained base.
     * Protect the exact verified chain, including nonadjacent parents. */
    for (unsigned i = 0; i <= MAX_DISTANCE + MAX_RUNS; i++) {
        if ((!i && gen == UINT64_MAX) || (i && gen <= i))
            continue;
        uint64_t candidate = i ? gen - i : gen + 1;
        bool keep = false;
        for (unsigned k = 0; s->base.set && k < s->base.set->n; k++)
            if (s->base.set->files[k].gen == candidate)
                keep = true;
        if (keep)
            continue;
        if (rsi_remove_generation(s->dir, candidate))
            return RS_IO;
    }
    return RS_OK;
}

typedef struct {
    mapping *s;
    visit_ref visit;
    void *ctx;
    uint64_t prev;
} visitor;
static rs_result inspect(void *opaque, uint64_t id, uint64_t addr) {
    visitor *v = opaque;
    backend_state *base = &v->s->base;
    if (!id || id <= v->prev || id > base->reserved_rid || !addr || addr >= base->cut)
        return RS_CORRUPT;
    v->prev = id;
    base->live++;
    return v->visit ? v->visit(v->ctx, id, addr) : RS_OK;
}
rs_result rsi_backend_walk(const mapping *s, visit_ref visit, void *ctx) {
    return s->base.set ? rsi_run_walk(s->base.set, visit, ctx) : RS_OK;
}
/* Bind the ordered page CRCs into the generation header. */
static uint32_t index_crc(const run *r) {
    uint8_t pair[8] = {0};
    for (uint32_t i = 0; i < r->pages; i++) {
        rsi_set32(pair + 4, r->index[i].crc);
        rsi_set32(pair, rsi_crc(pair, 8));
    }
    return rsi_u32(pair);
}
static rs_result load_header(mapping *s, run *r, uint64_t gen, uint32_t expected, bool head,
                             uint32_t *distance, uint32_t *parent, uint8_t h[PREFIX]) {
    char path[32];
    rsi_backend_name(path, gen);
    r->fd = openat(s->dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (r->fd < 0)
        return errno == ENOENT ? RS_CORRUPT : RS_IO;
    rs_result e = rsi_transfer(r->fd, h, PREFIX, 0, false);
    if (e)
        return e;
    struct stat st;
    if (fstat(r->fd, &st))
        return RS_IO;
    r->owner = s;
    r->gen = gen;
    r->covered = rsi_u64(h + 32);
    r->pages = rsi_u32(h + 40);
    r->header_crc = rsi_u32(h + 60);
    *parent = rsi_u32(h + 52);
    *distance = rsi_u32(h + 48);
    bool known = !memcmp(h, RSI_FORMAT_TAG "01", 8);
#ifdef RSI_RADIX
    known = known || !memcmp(h, RSI_FORMAT_TAG "02", 8);
#endif
    if (!known || memcmp(h + 8, s->uuid, 16) || rsi_u64(h + 24) != gen ||
        r->header_crc != rsi_crc(h, 60) ||
        (head ? r->covered != s->base.covered : expected != r->header_crc) ||
        *distance > MAX_DISTANCE || (*distance >= gen) || (!*distance && *parent) ||
        st.st_size != PREFIX + (off_t)r->pages * PAGE)
        return RS_CORRUPT;
    if (r->pages) {
        r->index = rsi_alloc(s->budget, r->pages, sizeof(fence));
        if (!r->index)
            return RS_NOMEM;
    }
    return RS_OK;
}

static rs_result load_pages(mapping *s, run *r, const uint8_t h[PREFIX]) {
#ifdef RSI_LSM
    if (rsi_u32(h + 48))
        rsi_filter_init(s, r, r->pages);
#endif
    uint64_t last = 0;
    for (uint32_t i = 0; i < r->pages; i++) {
        uint8_t p[PAGE];
        rs_result e = rsi_transfer(r->fd, p, PAGE, PREFIX + (off_t)i * PAGE, false);
        if (e)
            return e;
        uint32_t crc = rsi_u32(p + 12);
        rsi_set32(p + 12, 0);
        if (crc != rsi_crc(p, PAGE) || rsi_run_validate(p, &last, s->base.reserved_rid))
            return RS_CORRUPT;
        r->index[i] = make_fence(p, crc);
        r->extra_leaves += r->index[i].extra;
#ifdef RSI_LSM
        rsi_filter_add(r, i, p);
#endif
    }
    if ((h[7] == '2') != (r->extra_leaves != 0))
        return RS_CORRUPT;
    r->last = last;
    return index_crc(r) == rsi_u32(h + 44) ? RS_OK : RS_CORRUPT;
}
rs_result rsi_backend_open(mapping *s, visit_ref visit, void *ctx) {
    backend_state *b = &s->base;
    if (!b->generation)
        return RS_OK;
    rs_result e = rsi_backend_prepare(s, b, 0);
    if (e)
        return e;
    run_set *set = b->set;
    uint32_t distance = 1;
    uint64_t gen = b->generation;
    uint32_t parent = 0;
    /* Reserve every required directory before the newest run can claim
     * optional filter memory. Keep the validated headers for the page pass. */
    uint8_t headers[MAX_RUNS][PREFIX];
    while (distance) {
        unsigned i = set->n;
        if (i >= MAX_RUNS)
            return RS_CORRUPT;
        run *r = &set->files[set->n++];
        e = load_header(s, r, gen, parent, !i, &distance, &parent, headers[i]);
        if (e)
            return e;
        if ((i && r->covered > set->files[i - 1].covered) || r->pages > UINT32_MAX - b->pages)
            return RS_CORRUPT;
        gen -= distance;
        if (b->generation - gen > MAX_DISTANCE + MAX_RUNS - 1)
            return RS_CORRUPT;
        b->pages += r->pages;
    }
    for (unsigned i = 0; i < set->n; i++) {
        run *r = &set->files[i];
        e = load_pages(s, r, headers[i]);
        if (e)
            return e;
        b->extra_leaves += r->extra_leaves;
    }
    visitor v = {s, visit, ctx, 0};
    return rsi_run_walk(set, inspect, &v);
}

rs_result rsi_backend_build(const backend_input *in, entry *delta, backend_state *out) {
    run_set *set = out->set;
    const run_set *old = in->base->set;
    bool merge = !old || old->n == MAX_RUNS;
    char path[32];
    rsi_backend_name(path, out->generation);
    if (unlinkat(in->dir, path, 0) && errno != ENOENT)
        return RS_IO;
    run *r = &set->files[set->n++];
    r->fd = openat(in->dir, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (r->fd < 0)
        return RS_IO;
    r->owner = in->owner;
    r->gen = out->generation;
    r->covered = out->covered;
    run_writer w = {.owner = in->owner, .dest = r, .buf = rsi_output_buffer(in)};
    /* Leave a large cold base in place. The temporary input enumerates
     * only newer runs, but Radix can still fetch untouched base siblings. */
    backend_input input = *in;
    backend_state view = *in->base;
    run_set recent;
    const run *keep = NULL;
    if (merge && old) {
        const run *base = &old->files[old->n - 1];
        if (base->pages >= 8 && (view.pages - base->pages) * 2ull < base->pages &&
            out->generation - base->gen <= MAX_DISTANCE) {
            keep = base;
            recent = *old;
            recent.partial = true;
            recent.n--;
            view.set = &recent;
            input.base = &view;
        }
    }
    rs_result e = rsi_run_build(&input, delta, &w, merge);
    if (!e)
        e = flush_run(&w);
    rsi_free(w.buf);
    if (e)
        return e;
    uint8_t h[PREFIX] = {0};
    memcpy(h, RSI_FORMAT_TAG "01", 8);
    if (r->extra_leaves)
        h[7] = '2';
    out->extra_leaves = r->extra_leaves;
    memcpy(h + 8, in->uuid, 16);
    rsi_set64(h + 24, r->gen);
    rsi_set64(h + 32, r->covered);
    rsi_set32(h + 40, r->pages);
    rsi_set32(h + 44, index_crc(r));
    out->pages = r->pages;
    unsigned retained = keep ? 1 : merge ? 0 : old->n;
    const run *suffix = keep ? keep : retained ? old->files : NULL;
    if (retained) {
        for (unsigned i = 0; i < retained; i++) {
            if (suffix[i].pages > UINT32_MAX - out->pages)
                return RS_LIMIT;
            out->pages += suffix[i].pages;
            out->extra_leaves += suffix[i].extra_leaves;
        }
        rsi_set32(h + 48, (uint32_t)(out->generation - suffix->gen));
        rsi_set32(h + 52, suffix->header_crc);
    }
    r->header_crc = rsi_crc(h, 60);
    rsi_set32(h + 60, r->header_crc);
    e = rsi_transfer(r->fd, h, PREFIX, 0, true);
    if (!e)
        e = rsi_flush(r->fd);
    if (!e)
        e = rsi_flush(in->dir);
    if (e)
        return e;
    if (retained) {
        /* Candidate borrows old descriptors until install. */
        memcpy(set->files + 1, suffix, retained * sizeof(run));
        set->n += retained;
        set->borrowed = true;
    }
    return RS_OK;
}

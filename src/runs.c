#include "runs.h"
#include "log.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

void rsi_cache_init(rs_store *s) {
    size_t n = s->options.mapping_cache_bytes / sizeof(cache_page);
    if (!n)
        return;
    s->cache = rsi_alloc(s, n, sizeof(cache_page));
    if (!s->cache)
        return;
    s->cache_slots = n;
    for (size_t i = 0; i < n; i++)
        atomic_init(&s->cache[i].busy, false);
}

void rsi_backend_name(char p[32], uint64_t gen) {
    snprintf(p, 32, "map-%016llx", (unsigned long long)gen);
}
rs_result rsi_backend_prepare(rs_store *s, backend_state *next, uint64_t bytes) {
    (void)bytes;
    next->set = rsi_alloc(s, 1, sizeof(run_set));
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
static void remove_generation(int dir, uint64_t gen) {
    char path[32];
    rsi_backend_name(path, gen);
    unlinkat(dir, path, 0);
}
void rsi_backend_retire(rs_store *s, backend_state *old) {
    s->base.set->borrowed = false;
    if (!old->set)
        return;
    /* The retained suffix has moved to the new root. Free only replaced files. */
    old->set->n -= s->base.set->n - 1;
    for (unsigned i = 0; i < old->set->n; i++) {
        remove_generation(s->dir, old->set->files[i].gen);
        rs_test_point("merge-unlink");
    }
    rsi_backend_close(old);
}
rs_result rsi_backend_cleanup(rs_store *s) {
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
        char path[32];
        rsi_backend_name(path, candidate);
        if (unlinkat(s->dir, path, 0) && errno != ENOENT)
            return RS_IO;
    }
    return RS_OK;
}

typedef struct {
    rs_store *s;
    bool verify;
    uint64_t prev;
} visitor;
static rs_result inspect(void *opaque, uint64_t id, uint64_t addr) {
    visitor *v = opaque;
    rs_store *s = v->s;
    if (!id || id <= v->prev || id > s->base.reserved_rid || addr >= s->base.cut)
        return RS_CORRUPT;
    v->prev = id;
    uint32_t seg = addr >> 32, off = (uint32_t)addr;
    segment_entry *slot = rsi_segment_find(&s->segments, seg);
    if (!slot || off < SEG_HEADER || off % 8 || (seg < s->log.seg && off >= slot->end))
        return RS_CORRUPT;
    if (v->verify)
        return rsi_log_verify_put(s, addr, id, 0);
    if (slot->live == UINT32_MAX)
        return RS_CORRUPT;
    slot->live++;
    s->base.live++;
    return RS_OK;
}
rs_result rsi_backend_verify(rs_store *s) {
    if (!s->base.set)
        return RS_OK;
    visitor v = {s, true, 0};
    return rsi_run_walk(s->base.set, inspect, &v);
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
static rs_result load_run(rs_store *s, run *r, uint64_t gen, uint32_t expected, bool head,
                          uint32_t *distance, uint32_t *parent) {
    char path[32];
    rsi_backend_name(path, gen);
    r->fd = openat(s->dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (r->fd < 0)
        return errno == ENOENT ? RS_CORRUPT : RS_IO;
    uint8_t h[PREFIX];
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
    if (!known || memcmp(h + 8, s->format.uuid, 16) || rsi_u64(h + 24) != gen ||
        r->header_crc != rsi_crc(h, 60) ||
        (head ? r->covered != s->base.covered : expected != r->header_crc) ||
        *distance > MAX_DISTANCE || (*distance >= gen) || (!*distance && *parent) ||
        st.st_size != PREFIX + (off_t)r->pages * PAGE)
        return RS_CORRUPT;
    if (r->pages) {
        r->index = rsi_alloc(s, r->pages, sizeof(fence));
        if (!r->index)
            return RS_NOMEM;
    }
#ifdef RSI_LSM
    if (*distance)
        rsi_filter_init(s, r, r->pages);
#endif
    uint64_t last = 0;
    for (uint32_t i = 0; i < r->pages; i++) {
        uint8_t p[PAGE];
        e = rsi_transfer(r->fd, p, PAGE, PREFIX + (off_t)i * PAGE, false);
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
rs_result rsi_backend_open(rs_store *s) {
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
    while (distance) {
        unsigned i = set->n;
        if (i >= MAX_RUNS)
            return RS_CORRUPT;
        run *r = &set->files[set->n++];
        e = load_run(s, r, gen, parent, !i, &distance, &parent);
        if (e)
            return e;
        if ((i && r->covered > set->files[i - 1].covered) || r->pages > UINT32_MAX - b->pages)
            return RS_CORRUPT;
        gen -= distance;
        if (b->generation - gen > MAX_DISTANCE + MAX_RUNS - 1)
            return RS_CORRUPT;
        b->pages += r->pages;
        b->extra_leaves += r->extra_leaves;
    }
    visitor v = {s, false, 0};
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
    run_writer w = {.owner = in->owner, .dest = r, .buf = in->output};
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

#include "internal.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

enum { PAGE = 4096, ITEMS = 255, PREFIX = 64 };
static void filename(char p[32], uint64_t gen) {
    snprintf(p, 32, "map-%016llx", (unsigned long long)gen);
}
static rs_result read_page(rs_store *s, uint32_t i, uint8_t *p) {
    rs_result e = transfer(s->snap, p, PAGE, PREFIX + (off_t)i * PAGE, false);
    if (e)
        return e;
    uint32_t sum = u32(p + 12), count = u32(p + 8);
    set32(p + 12, 0);
    if (!count || count > ITEMS || (i + 1 < s->pages && count != ITEMS) || u64(p) != i ||
        sum != crc(p, PAGE))
        return RS_CORRUPT;
    return RS_OK;
}
static entry at(uint8_t *page, uint32_t i) {
    uint8_t *p = page + 16 + i * 16;
    return (entry){u64(p), u64(p + 8)};
}

rs_result snapshot_open(rs_store *s) {
    if (!s->generation)
        return RS_OK;
    char path[32];
    filename(path, s->generation);
    s->snap = openat(s->dir, path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (s->snap < 0)
        return errno == ENOENT ? RS_CORRUPT : RS_IO;
    uint8_t h[PREFIX];
    rs_result e = transfer(s->snap, h, PREFIX, 0, false);
    if (e)
        return e;
    struct stat st;
    if (fstat(s->snap, &st))
        return RS_IO;
    s->pages = u32(h + 48);
    if (memcmp(h, "RIDMAP01", 8) || memcmp(h + 8, s->uuid, 16) || u64(h + 24) != s->generation ||
        u64(h + 32) != s->covered || u32(h + 60) != crc(h, 60) ||
        st.st_size != PREFIX + (off_t)s->pages * PAGE)
        return RS_CORRUPT;
    s->first = rs_alloc(s, s->pages, sizeof(uint64_t));
    if (s->pages && !s->first)
        return RS_NOMEM;
    uint64_t prev = 0;
    for (uint32_t i = 0; i < s->pages; i++) {
        uint8_t p[PAGE];
        e = read_page(s, i, p);
        if (e)
            return e;
        s->first[i] = u64(p + 16);
        for (uint32_t j = 0; j < u32(p + 8); j++) {
            entry v = at(p, j);
            uint32_t seg = (uint32_t)(v.addr >> 32), off = (uint32_t)v.addr;
            if (v.id <= prev || v.id > s->rid_high || !seg || v.addr >= s->cut ||
                off < SEG_HEADER || off % 8 || (seg < s->seg && off >= s->ends[seg - 1]))
                return RS_CORRUPT;
            prev = v.id;
            s->live++;
        }
    }
    return s->live == u64(h + 40) ? RS_OK : RS_CORRUPT;
}

rs_result snapshot_lookup(rs_store *s, uint64_t id, uint64_t *addr) {
    *addr = 0;
    uint32_t lo = 0, hi = s->pages;
    while (lo < hi) {
        uint32_t m = lo + (hi - lo) / 2;
        if (s->first[m] <= id)
            lo = m + 1;
        else
            hi = m;
    }
    if (!lo)
        return RS_OK;
    uint8_t p[PAGE];
    rs_result e = read_page(s, lo - 1, p);
    if (e)
        return e;
    lo = 0;
    hi = u32(p + 8);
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

static int order(const void *x, const void *y) {
    uint64_t a = ((const entry *)x)->id, b = ((const entry *)y)->id;
    return (a > b) - (a < b);
}
typedef struct {
    int fd;
    uint32_t pages, n;
    uint64_t *first, total;
    uint8_t page[PAGE];
} builder;

static rs_result emit_page(builder *b) {
    if (!b->n)
        return RS_OK;
    set64(b->page, b->pages);
    set32(b->page + 8, b->n);
    set32(b->page + 12, crc(b->page, PAGE));
    b->first[b->pages] = u64(b->page + 16);
    rs_result e = transfer(b->fd, b->page, PAGE, PREFIX + (off_t)b->pages * PAGE, true);
    b->pages++;
    b->n = 0;
    memset(b->page, 0, PAGE);
    return e;
}
static rs_result merge(rs_store *s, builder *b, entry *delta, uint32_t retire) {
    uint8_t p[PAGE];
    uint32_t page = 0, i = 0, n = 0;
    size_t k = 0;
    while (page < s->pages || i < n || k < s->frozen_used) {
        if (i == n && page < s->pages) {
            rs_result e = read_page(s, page++, p);
            if (e)
                return e;
            i = 0;
            n = u32(p + 8);
        }
        entry v = i < n ? at(p, i) : (entry){0};
        if (k < s->frozen_used && (!v.id || delta[k].id <= v.id)) {
            if (v.id == delta[k].id)
                i++;
            v = delta[k++];
        } else
            i++;
        if (!v.addr)
            continue;
        if (retire && (v.addr >> 32) == retire)
            return RS_BUSY;
        uint8_t *dst = b->page + 16 + 16 * b->n;
        set64(dst, v.id);
        set64(dst + 8, v.addr);
        b->total++;
        if (++b->n == ITEMS) {
            rs_result e = emit_page(b);
            if (e)
                return e;
        }
    }
    return emit_page(b);
}

/* Enter and return holding the state write lock. Never wait for a builder
 * with this lock held: it needs the lock to install the new manifest. */
void wait_for_snapshot(rs_store *s) {
    while (s->building && !s->failed) {
        pthread_mutex_lock(&s->queue);
        pthread_rwlock_unlock(&s->lock);
        while (s->building)
            pthread_cond_wait(&s->thaw, &s->queue);
        pthread_mutex_unlock(&s->queue);
        pthread_rwlock_wrlock(&s->lock);
        if (s->failed)
            return;
    }
}
rs_result checkpoint(rs_store *s, uint32_t retire) {
    wait_for_snapshot(s);
    if (s->failed)
        return RS_IO;
    if (s->generation == UINT64_MAX)
        return RS_LIMIT;
    uint64_t max_pages = s->pages + (s->used + ITEMS - 1) / ITEMS;
    if (max_pages > UINT32_MAX)
        return RS_LIMIT;
    rs_result e = rs_space(s, true, PREFIX + max_pages * PAGE + 4ull * s->seg + 4096);
    if (e)
        return e;
    builder b = {.fd = -1};
    b.first = rs_alloc(s, max_pages + 1, sizeof(uint64_t));
    entry *delta = rs_alloc(s, s->used + 1, sizeof(entry));
    if (!b.first || !delta) {
        rs_free(b.first);
        rs_free(delta);
        return RS_NOMEM;
    }
    if (drain(s, true)) {
        rs_free(b.first);
        rs_free(delta);
        return RS_IO;
    }
    const uint64_t cut = address(s->seg, s->end), covered = s->seq;
    const uint64_t rid = s->rid_high, bid = s->bid_high;
    s->frozen = s->map;
    s->frozen_slots = s->slots;
    s->frozen_used = s->used;
    s->map = NULL;
    s->slots = 0;
    s->used = 0;
    pthread_mutex_lock(&s->queue);
    s->building = true;
    pthread_mutex_unlock(&s->queue);
    pthread_rwlock_unlock(&s->lock);
    rs_test_point("frozen");
    size_t k = 0;
    for (size_t i = 0; i < s->frozen_slots; i++)
        if (s->frozen[i].id)
            delta[k++] = s->frozen[i];
    qsort(delta, k, sizeof *delta, order);
    char path[32], old[32];
    filename(path, s->generation + 1);
    filename(old, s->generation);

    if (!e && unlinkat(s->dir, path, 0) && errno != ENOENT)
        e = RS_IO;
    if (!e) {
        b.fd = openat(s->dir, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (b.fd < 0)
            e = RS_IO;
    }
    if (!e)
        e = merge(s, &b, delta, retire);
    rs_free(delta);
    if (!e) {
        uint8_t h[PREFIX] = {0};
        memcpy(h, "RIDMAP01", 8);
        memcpy(h + 8, s->uuid, 16);
        set64(h + 24, s->generation + 1);
        set64(h + 32, covered);
        set64(h + 40, b.total);
        set32(h + 48, b.pages);
        set32(h + 60, crc(h, 60));
        e = transfer(b.fd, h, PREFIX, 0, true);
    }
    if (!e)
        e = flush(b.fd);
    if (!e)
        e = flush(s->dir);
    pthread_rwlock_wrlock(&s->lock);
    pthread_mutex_lock(&s->queue);
    s->building = false;
    pthread_cond_broadcast(&s->thaw);
    pthread_mutex_unlock(&s->queue);
    if (s->failed)
        e = RS_IO;
    if (!e) {
        s->cut = cut;
        s->covered = covered;
        s->base_rid = rid;
        s->base_bid = bid;
        s->generation++;
        if (retire)
            s->ends[retire - 1] = 0;
        e = install(s);
        if (e)
            s->failed = true;
    }
    if (e) {
        if (b.fd >= 0)
            close(b.fd);
        rs_free(b.first);
        /* A frozen layer may still be needed for reads. Fail closed and
         * let replay reconstruct both layers from the last valid cut. */
        s->failed = true;
        return e;
    }
    if (s->snap >= 0) {
        close(s->snap);
        unlinkat(s->dir, old, 0);
    }
    s->snap = b.fd;
    rs_free(s->first);
    s->pages = b.pages;
    s->first = b.first;
    s->live = b.total;
    rs_free(s->frozen);
    s->frozen = NULL;
    s->frozen_used = s->frozen_slots = 0;
    s->checkpoints++;
    if (retire)
        s->reclaimed++;
    if (retire) {
        snprintf(path, sizeof path, "seg-%08x", retire);
        rs_test_point("before-unlink");
        if (unlinkat(s->dir, path, 0) || flush(s->dir))
            return RS_IO;
    }
    return RS_OK;
}

rs_result snapshot_verify(rs_store *s) {
    for (uint32_t i = 0; i < s->pages; i++) {
        uint8_t page[PAGE];
        rs_result e = read_page(s, i, page);
        if (e)
            return e;
        for (uint32_t j = 0; j < u32(page + 8); j++) {
            entry v = at(page, j);
            e = read_put(s, v.addr, v.id, 0, NULL, NULL);
            if (e)
                return e;
        }
    }
    return RS_OK;
}

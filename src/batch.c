#include "internal.h"
#include "batch.h"
#include "history.h"
#include "segment.h"
#include "log.h"
#include "commit.h"
#include "budget.h"
#include <stdlib.h>

typedef struct {
    uint32_t *slots;
    size_t capacity, indexed;
} batch_index;
struct rs_batch {
    batch_index writes, guards;
    rs_store *s;
    uint64_t id;
    size_t count, capacity, slot;
    mutation *items;
    entry *conditions;
    size_t checks, check_capacity;
    rs_batch *next;
    bool relocation, future_delete;
    rs_result error;
};

rs_store *rsi_batch_store(const rs_batch *b) {
    return b ? b->s : NULL;
}
rs_result rsi_batch_error(const rs_batch *b) {
    return b->error;
}
void rsi_batch_fail(rs_batch *b, rs_result error) {
    if (!b->error)
        b->error = error;
}
size_t rsi_batch_size(const rs_batch *b) {
    return b->count;
}
void rsi_batch_dispose(rs_store *s) {
    while (s->batches.pool) {
        rs_batch *b = s->batches.pool;
        s->batches.pool = b->next;
        rsi_free(b->items);
        rsi_free(b->conditions);
        rsi_free(b);
    }
}
static rs_result issue(rs_store *s, bool batch, uint32_t count, uint64_t *out) {
    if (s->failed)
        return RS_IO;
    uint64_t *v = batch ? &s->ids.bid : &s->ids.rid;
    uint64_t *high = batch ? &s->ids.bid_high : &s->ids.rid_high;
    uint64_t available = *high - *v;
    if (count > available) {
        /* One durable high-water mark even when a range crosses several windows. */
        uint64_t extend = (count - available + 1023) & ~UINT64_C(1023);
        if (*high > UINT64_MAX - extend)
            return RS_LIMIT;
        record r = {RESERVE, 0, s->ids.rid_high, s->ids.bid_high};
        if (batch)
            r.arg += extend;
        else
            r.batch += extend;
        rs_result e = rsi_append(s, r, NULL, true, NULL);
        if (e)
            return e;
        *high += extend;
    }
    *out = *v + 1;
    *v += count;
    return RS_OK;
}

static void checkout(rs_store *s, rs_batch *b, uint64_t id, bool relocation) {
    b->s = s;
    b->id = id;
    b->count = 0;
    b->checks = 0;
    b->error = RS_OK;
    b->relocation = relocation;
    b->future_delete = false;

    b->next = NULL;
    b->slot = s->batches.count++;
    s->batches.open[b->slot] = b;
}

/* Readers may overlap checkout. The shared lock excludes the Writer, and
 * control serializes producers with each other and the channel FIFO. */
bool rsi_batch_try_begin(rs_store *s, rs_batch **out) {
    if (pthread_rwlock_tryrdlock(&s->lock))
        return false;
    rs_batch *b = NULL;
    if (!pthread_mutex_trylock(&s->control)) {
        if (!s->writer.queued && !s->failed && s->batches.pool &&
            s->batches.count < RIDSTORE_MAX_BATCHES && s->ids.bid < s->ids.bid_high) {
            b = s->batches.pool;
            s->batches.pool = b->next;
            checkout(s, b, ++s->ids.bid, false);
        }
        pthread_mutex_unlock(&s->control);
    }
    pthread_rwlock_unlock(&s->lock);
    if (b)
        *out = b;
    return b != NULL;
}

rs_result rsi_batch_begin(rs_store *s, rs_batch **out, bool relocation) {
    if (!s || !out)
        return RS_INVALID;
    *out = NULL;
    if (s->batches.count >= RIDSTORE_MAX_BATCHES)
        return RS_BUSY;
    rs_batch *b = s->batches.pool;
    if (b)
        s->batches.pool = b->next;
    else
        b = rsi_alloc(s, 1, sizeof *b);
    if (!b)
        return RS_NOMEM;
    uint64_t id;
    rs_result e = issue(s, true, 1, &id);
    if (e) {
        rsi_free(b->items);
        rsi_free(b->conditions);
        rsi_free(b);
        return e;
    }
    checkout(s, b, id, relocation);
    *out = b;
    return RS_OK;
}

/* Both arrays have an entry as their first member. Use one-based offsets,
 * never pointers into resizable arrays. Index only when dense lookup misses. */
static uint64_t key_at(const void *base, size_t width, size_t i) {
    return ((const entry *)((const unsigned char *)base + i * width))->id;
}
static size_t bucket(uint64_t id, size_t mask) {
    id ^= id >> 33;
    id *= UINT64_C(0xff51afd7ed558ccd);
    return (id ^ (id >> 33)) & mask;
}
static size_t lookup(rs_store *s, batch_index *idx, const void *base, size_t width, size_t n,
                     uint64_t id) {
    if (!n)
        return n;
    uint64_t pos = id - key_at(base, width, 0);
    if (pos < n && key_at(base, width, pos) == id)
        return pos;
    if (n >= 64 && n < UINT32_MAX && n < SIZE_MAX / 4) {
        if (idx->capacity / 2 < n) {
            size_t cap = 128;
            while (cap / 2 < n)
                cap *= 2;
            uint32_t *slots = rsi_alloc(s, cap, sizeof *slots);
            if (!slots)
                goto linear;
            rsi_free(idx->slots);
            *idx = (batch_index){slots, cap, 0};
        }
        size_t mask = idx->capacity - 1;
        while (idx->indexed < n) {
            size_t i = bucket(key_at(base, width, idx->indexed), mask);
            while (idx->slots[i])
                i = (i + 1) & mask;
            idx->slots[i] = (uint32_t)++idx->indexed;
        }
        size_t i = bucket(id, mask);
        while (idx->slots[i]) {
            size_t k = idx->slots[i] - 1;
            if (key_at(base, width, k) == id)
                return k;
            i = (i + 1) & mask;
        }
        return n;
    }
linear:
    for (size_t i = 0; i < n; i++)
        if (key_at(base, width, i) == id)
            return i;
    return n;
}
static rs_result reserve_items(rs_batch *b, uint32_t count) {
    if (count > b->s->format.max_changes - b->count)
        return RS_LIMIT;
    size_t need = b->count + count;
    if (need > b->capacity) {
        size_t n = b->capacity ? 2 * b->capacity : 8;
        if (n < need)
            n = need;
        if (n > b->s->format.max_changes)
            n = b->s->format.max_changes;
        if (n > SIZE_MAX / sizeof(mutation))
            return RS_NOMEM;
        mutation *p = rsi_grow(b->s, b->items, n * sizeof *p);
        if (!p)
            return RS_NOMEM;
        b->items = p;
        b->capacity = n;
    }
    return RS_OK;
}
rs_result rsi_batch_allocate(rs_batch *b, uint32_t count, uint64_t *first) {
    /* Delete may name a reserved but unissued ID. Never encode two mutations
     * for the same RID in a commit. */
    if (b->future_delete) {
        uint64_t last = b->s->ids.rid;
        for (size_t i = 0; i < b->count; i++) {
            uint64_t id = b->items[i].change.id;
            if (id > last && id - last <= count)
                return RS_CONFLICT;
        }
    }
    rs_result e = reserve_items(b, count);
    if (!e)
        e = issue(b->s, false, count, first);
    if (e)
        return e;
    for (uint32_t i = 0; i < count; i++)
        b->items[b->count++] = (mutation){.allocated = true, .change.id = *first + i};
    return RS_OK;
}
static rs_result change(rs_batch *b, uint64_t id, const void *data, size_t len, bool del,
                        space_sample *sample) {
    if (!b || !id || (len && !data))
        return RS_INVALID;
    rs_store *s = b->s;
    if (s->failed)
        return RS_IO;
    if (len > s->format.max_value)
        return RS_LIMIT;
    size_t k = lookup(s, &b->writes, b->items, sizeof(mutation), b->count, id);
    mutation *m = k == b->count ? NULL : b->items + k;
    if (!m) {
        if (id > s->ids.rid_high)
            return RS_NOT_FOUND;
        if (!del) {
            uint64_t addr;
            rs_result status = rsi_commit_lookup(s, id, &addr);
            if (status || !addr)
                return status ? status : RS_NOT_FOUND;
        }
        rs_result e = reserve_items(b, 1);
        if (e)
            return e;
    }
    uint64_t a = 0;
    if (!del) {
        rs_result admission = rsi_admit_put(s, sample, b->relocation, (uint32_t)len);
        if (admission)
            return admission;
        rs_result e = rsi_append(s, (record){PUT, (uint32_t)len, b->id, id}, data, false, &a);
        if (e)
            return e;
        rsi_pending_acquire(s, a);
    }
    if (!m) {
        m = b->items + b->count++;
        *m = (mutation){.change.id = id};
    }
    if (del && id > s->ids.rid)
        b->future_delete = true;
    rsi_pending_release(s, m->change.addr);
    m->changed = true;
    m->change.addr = a;
    return RS_OK;
}
rs_result rsi_batch_put(rs_batch *b, uint64_t id, const void *p, size_t n,
                        struct space_sample *sample) {
    return change(b, id, p, n, false, sample);
}
rs_result rsi_batch_delete(rs_batch *b, uint64_t id) {
    return change(b, id, NULL, 0, true, NULL);
}
rs_result rsi_batch_expect(rs_batch *b, uint64_t id, uint64_t a) {
    size_t k = lookup(b->s, &b->guards, b->conditions, sizeof(entry), b->checks, id);
    if (k < b->checks)
        return b->conditions[k].addr == a ? RS_OK : RS_INVALID;
    /* GC uses internal conditions for individual copies, independently of the user limit. */
    size_t limit = b->relocation ? b->s->format.max_changes : RIDSTORE_MAX_BATCH_CONDITIONS;
    if (b->checks >= limit)
        return RS_LIMIT;
    if (b->checks == b->check_capacity) {
        size_t n = b->checks ? b->checks * 2 : 8;
        if (n > limit)
            n = limit;
        if (n > SIZE_MAX / sizeof(entry))
            return RS_NOMEM;
        entry *p = rsi_grow(b->s, b->conditions, n * sizeof(entry));
        if (!p)
            return RS_NOMEM;
        b->conditions = p;
        b->check_capacity = n;
    }
    b->conditions[b->checks++] = (entry){id, a};
    return RS_OK;
}

size_t rsi_batch_count(const rs_store *s) {
    return s->batches.count;
}
static void recycle(rs_batch *b) {
    for (size_t i = 0; i < b->count; i++)
        rsi_pending_release(b->s, b->items[i].change.addr);
    rsi_free(b->writes.slots);
    rsi_free(b->guards.slots);
    b->writes = (batch_index){0};
    b->guards = (batch_index){0};
    rs_store *s = b->s;
    rs_batch *last = s->batches.open[--s->batches.count];
    s->batches.open[b->slot] = last;
    last->slot = b->slot;
    s->batches.open[s->batches.count] = NULL;
    if (b->capacity > 64) {
        rsi_free(b->items);
        b->items = NULL;
        b->capacity = 0;
    }
    if (b->check_capacity > 64) {
        rsi_free(b->conditions);
        b->conditions = NULL;
        b->check_capacity = 0;
    }
    b->next = b->s->batches.pool;
    b->s->batches.pool = b;
}
void rsi_batch_finish(rs_batch *b, rs_result result) {
    /* Successful submissions remain pending until publication. A sync
     * failure requires replay, so it must not become a definite abort. */
    if (result != RS_OK && result != RS_UNKNOWN)
        rsi_remember(b->s, b->id, 0);
    recycle(b);
}
rs_result rsi_batch_abort(rs_batch *b) {
    if (!b)
        return RS_INVALID;
    rs_result e = rsi_append(b->s, (record){ABORT, 0, b->id, 0}, NULL, false, NULL);
    rsi_remember(b->s, b->id, 0);
    recycle(b);
    return e;
}
rs_result rsi_batch_stage(rs_batch *b, uint64_t *seq) {
    rs_store *s = b->s;
    commit_input in = {.id = b->id,
                       .items = b->items,
                       .count = b->count,
                       .conditions = b->conditions,
                       .checks = b->checks,
                       .relocation = b->relocation};
    return rsi_commit_stage(s, &in, seq);
}
uint64_t rs_batch_id(const rs_batch *b) {
    return b ? b->id : 0;
}

rs_result rs_batch_status(rs_store *s, uint64_t id, rs_batch_info *out) {
    if (!s || !id || !out)
        return RS_INVALID;
    pthread_rwlock_rdlock(&s->lock);
    pthread_mutex_lock(&s->control);
    rs_result e = s->failed ? RS_IO : id > s->ids.bid ? RS_NOT_FOUND : RS_OK;
    bool open = false;
    for (size_t i = 0; i < s->batches.count; i++)
        if (s->batches.open[i]->id == id) {
            open = true;
            break;
        }
    pthread_mutex_unlock(&s->control);
    if (!e) {
        if (open || rsi_commit_pending(s, id))
            *out = (rs_batch_info){.state = RS_BATCH_OPEN};
        else
            *out = rsi_history_lookup(s, id);
    }
    pthread_rwlock_unlock(&s->lock);
    return e;
}

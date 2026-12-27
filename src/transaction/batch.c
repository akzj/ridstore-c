#include "storage/admission.h"
#include "transaction/allocator.h"
#include "engine/internal.h"
#include "transaction/batch.h"
#include "transaction/history.h"
#include "storage/segment.h"
#include "storage/log.h"
#include "transaction/commit.h"
#include "base/budget.h"
#include <stdlib.h>

typedef struct {
    uint32_t *slots;
    size_t capacity, indexed;
} batch_index;
struct rs_batch {
    batch_index writes, guards;
    rs_store *s;
    uint64_t id;
    size_t count, capacity;
    mutation *items;
    entry *conditions;
    size_t checks, check_capacity;
    rs_batch *next;
    bool relocation;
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
rs_result rsi_batch_init(rs_store *s) {
    atomic_init(&s->batches.returned, NULL);
    return pthread_mutex_init(&s->batches.mutex, NULL) ? RS_IO : RS_OK;
}
void rsi_batch_dispose(rs_store *s) {
    pthread_mutex_destroy(&s->batches.mutex);
    for (size_t i = 0; i < s->batches.allocated; i++) {
        rs_batch *b = s->batches.all[i];
        rsi_free(b->items);
        rsi_free(b->conditions);
        rsi_free(b);
    }
}
static void checkout(rs_store *s, rs_batch *b, uint64_t id, bool relocation) {
    b->s = s;
    b->id = id;
    b->count = 0;
    b->checks = 0;
    b->error = RS_OK;
    b->relocation = relocation;
    b->next = NULL;
    s->batches.checkouts++;
}

/* BEGIN_LOCAL never acquires state or control. A queued retry can find
 * a window already opened by another request in the same drain. */
rs_result rsi_batch_begin(rs_store *s, rs_batch **out, begin_mode mode) {
    *out = NULL;
    batch_registry *reg = &s->batches;
    rs_test_point("batch-lock-start");
    pthread_mutex_lock(&reg->mutex);
    rs_test_point("batch-lock-end");
    rs_result e = RS_OK;
    if (rsi_failed(s)) {
        e = RS_IO;
        goto done;
    }
    /* The mutex serializes consumers. Detach only when the local pool
     * runs dry, before checking the handle limit or allocating. */
    if (!reg->pool)
        reg->pool = atomic_exchange_explicit(&reg->returned, NULL, memory_order_acquire);
    if (!reg->pool && reg->allocated == RIDSTORE_MAX_BATCHES) {
        e = RS_BUSY;
        goto done;
    }
    if (s->ids.bid == s->ids.bid_high) {
        if (mode == BEGIN_LOCAL)
            goto done;
        /* Only the Writer can refill. Until publication no caller can
         * consume a slot, even when rotation temporarily drops state. */
        pthread_mutex_unlock(&reg->mutex);
        uint64_t high;
        e = rsi_reserve_bids(s, mode == BEGIN_GC, &high);
        pthread_mutex_lock(&reg->mutex);
        if (e)
            goto done;
        s->ids.bid_high = high;
    }
    rs_batch *b = reg->pool;
    if (b) {
        reg->pool = b->next;
    } else {
        memory_class kind = mode == BEGIN_GC ? MEMORY_CORE : MEMORY_CLIENT;
        b = rsi_alloc_class(&s->budget, kind, 1, sizeof *b);
        if (!b) {
            e = RS_NOMEM;
            goto done;
        }
        reg->all[reg->allocated++] = b;
    }
    checkout(s, b, ++s->ids.bid, mode == BEGIN_GC);
    *out = b;
done:
    pthread_mutex_unlock(&reg->mutex);
    return e;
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
            uint32_t *slots = rsi_alloc_class(&s->budget, MEMORY_CLIENT, cap, sizeof *slots);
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
static void *grow_batch(rs_batch *b, void *old, size_t size) {
    memory_class kind = b->relocation ? MEMORY_CORE : MEMORY_CLIENT;
    return rsi_grow_class(&b->s->budget, kind, old, size);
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
        mutation *p = grow_batch(b, b->items, n * sizeof *p);
        if (!p)
            return RS_NOMEM;
        b->items = p;
        b->capacity = n;
    }
    return RS_OK;
}
rs_result rsi_batch_allocate(rs_batch *b, uint32_t count, uint64_t *first) {
    rs_result e = reserve_items(b, count);
    if (!e)
        e = rsi_issue_rids(b->s, count, first);
    if (e)
        return e;
    for (uint32_t i = 0; i < count; i++)
        b->items[b->count++] = (mutation){.change.id = *first + i};
    return RS_OK;
}
static rs_result change(rs_batch *b, uint64_t id, record_payload data, size_t len, bool del,
                        space_sample *sample) {
    if (!b || !id || (len && !data.bytes))
        return RS_INVALID;
    rs_store *s = b->s;
    if (rsi_failed(s))
        return RS_IO;
    if (len > s->format.max_value)
        return RS_LIMIT;
    size_t k = lookup(s, &b->writes, b->items, sizeof(mutation), b->count, id);
    mutation *m = k == b->count ? NULL : b->items + k;
    if (!m) {
        /* Reservations are durable ahead of issuance. Do not let a blind
         * write claim a future allocation in the current process. */
        if (id > s->ids.rid)
            return RS_NOT_FOUND;
        rs_result e = reserve_items(b, 1);
        if (e)
            return e;
    }
    uint64_t put_bytes = del ? 0 : rsi_span(PUT, (uint32_t)len);
    rs_result admission = rsi_admit_change(s, sample, b->relocation, put_bytes);
    if (admission)
        return admission;
    uint64_t a = 0;
    if (!del) {
        rs_result e = rsi_append(s, (record){PUT, (uint32_t)len, b->id, id}, data, false, &a);
        if (e)
            return e;
        rsi_pending_acquire(&s->segments, a);
    }
    if (!m) {
        m = b->items + b->count++;
        *m = (mutation){.change.id = id};
    }
    rsi_pending_release(&s->segments, m->change.addr);
    m->changed = true;
    m->change.addr = a;
    return RS_OK;
}
rs_result rsi_batch_put(rs_batch *b, uint64_t id, record_payload p, size_t n,
                        struct space_sample *sample) {
    return change(b, id, p, n, false, sample);
}
rs_result rsi_batch_delete(rs_batch *b, uint64_t id, space_sample *sample) {
    return change(b, id, (record_payload){0}, 0, true, sample);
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
        entry *p = grow_batch(b, b->conditions, n * sizeof(entry));
        if (!p)
            return RS_NOMEM;
        b->conditions = p;
        b->check_capacity = n;
    }
    b->conditions[b->checks++] = (entry){id, a};
    return RS_OK;
}

size_t rsi_batch_count(rs_store *s) {
    pthread_mutex_lock(&s->batches.mutex);
    /* Each counter has a single lock domain. Unsigned subtraction stays
     * exact across wrap because the number outstanding is bounded. */
    size_t count = s->batches.checkouts - s->batches.returns;
    pthread_mutex_unlock(&s->batches.mutex);
    return count;
}
static void recycle(rs_batch *b) {
    for (size_t i = 0; i < b->count; i++)
        rsi_pending_release(&b->s->segments, b->items[i].change.addr);
    rsi_free(b->writes.slots);
    rsi_free(b->guards.slots);
    b->writes = (batch_index){0};
    b->guards = (batch_index){0};
    rs_store *s = b->s;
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
    /* Only the Writer pushes. A checkout may detach the entire list
     * between load and CAS, but cannot push an old head back. Never
     * dereference the observed head or touch b after publishing it. */
    batch_registry *reg = &s->batches;
    rs_test_point("batch-return-start");
    b->id = 0;
    reg->returns++;
    rs_batch *head = atomic_load_explicit(&reg->returned, memory_order_relaxed);
    rs_test_point("batch-return-loaded");
    do {
        b->next = head;
    } while (!atomic_compare_exchange_weak_explicit(&reg->returned, &head, b,
                                                    memory_order_release, memory_order_relaxed));
    rs_test_point("batch-returned");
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
    /* A denied first MOVE has no staged address and no external owner.
     * Retrying it must not fill the log with internal Abort markers. */
    if (b->relocation && !b->count) {
        recycle(b);
        return RS_OK;
    }
    rs_result e = rsi_failed(b->s) ? RS_IO : rsi_admit_control(b->s, b->relocation, ABORT);
    if (!e)
        e = rsi_append(b->s, (record){ABORT, 0, b->id, 0}, (record_payload){0}, false, NULL);
    /* A missing Abort marker cannot publish a Put. Always release the batch. */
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
    pthread_mutex_lock(&s->batches.mutex);
    rs_result e = rsi_failed(s) ? RS_IO : id > s->ids.bid ? RS_NOT_FOUND : RS_OK;
    bool open = false;
    for (size_t i = 0; i < s->batches.allocated; i++)
        if (s->batches.all[i]->id == id) {
            open = true;
            break;
        }
    pthread_mutex_unlock(&s->batches.mutex);
    if (!e) {
        if (open || rsi_commit_pending(s, id))
            *out = (rs_batch_info){.state = RS_BATCH_OPEN};
        else
            *out = rsi_history_lookup(s, id);
    }
    pthread_rwlock_unlock(&s->lock);
    return e;
}

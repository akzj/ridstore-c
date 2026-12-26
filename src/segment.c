#include "segment.h"
#include "budget.h"
#include "io.h"
#include "codec.h"
#include <errno.h>
#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

/* High 32 bits identify the segment, low 32 bits count readers. A hit
 * takes a reference only if the slot still names the requested segment.
 * A zero tag blocks new pins while old readers finish retirement. */
typedef struct segment_slot {
    _Atomic uint64_t pins;
    atomic_bool recent;
    int fd;
    uint32_t id; /* Under the cache mutex, retained through retirement. */
} segment_slot;

static uint64_t tag(uint32_t id) {
    return (uint64_t)id << 32;
}

rs_result rsi_segments_init(rs_store *s) {
    segment_directory *d = &s->segments;
    if (pthread_mutex_init(&d->mutex, NULL))
        return RS_IO;
    if (pthread_cond_init(&d->available, NULL)) {
        pthread_mutex_destroy(&d->mutex);
        return RS_IO;
    }
    atomic_init(&d->hits, 0);
    atomic_init(&d->notify, false);
    if (!s->verify) {
        d->slots = rsi_alloc(s, s->options.max_open_segments, sizeof(segment_slot));
        if (!d->slots) {
            pthread_cond_destroy(&d->available);
            pthread_mutex_destroy(&d->mutex);
            return RS_NOMEM;
        }
        d->limit = s->options.max_open_segments;
        for (uint32_t i = 0; i < d->limit; i++) {
            atomic_init(&d->slots[i].pins, 0);
            atomic_init(&d->slots[i].recent, false);
        }
    }
    return RS_OK;
}

void rsi_segments_destroy(rs_store *s) {
    segment_directory *d = &s->segments;
    for (uint32_t i = 0; i < d->limit; i++)
        if (d->slots[i].id)
            close(d->slots[i].fd);
    rsi_free(d->slots);
    rsi_free(d->entries);
    pthread_cond_destroy(&d->available);
    pthread_mutex_destroy(&d->mutex);
}

rs_result rsi_segments_reserve(rs_store *s, uint32_t count) {
    segment_directory *d = &s->segments;
    if (count <= d->capacity)
        return RS_OK;
    size_t capacity = count;
    if (d->capacity && d->capacity <= UINT32_MAX / 2 && capacity < d->capacity * 2)
        capacity = d->capacity * 2;
    if (capacity > SIZE_MAX / sizeof *d->entries)
        return RS_NOMEM;
    segment_entry *p = rsi_alloc(s, capacity, sizeof *p);
    if (!p)
        return RS_NOMEM;
    /* Growth is exclusive under the state lock. Initialize each atomic
     * explicitly rather than copying its object representation. */
    for (size_t i = 0; i < capacity; i++) {
        uint32_t handle = 0;
        if (i < d->count) {
            p[i].id = d->entries[i].id;
            p[i].end = d->entries[i].end;
            p[i].measured = d->entries[i].measured;
            p[i].pending = d->entries[i].pending;
            p[i].live = d->entries[i].live;
            handle = atomic_load_explicit(&d->entries[i].handle, memory_order_relaxed);
        }
        atomic_init(&p[i].handle, handle);
    }
    rsi_free(d->entries);
    d->entries = p;
    d->capacity = capacity;
    return RS_OK;
}

void rsi_pending_acquire(rs_store *s, uint64_t addr) {
    segment_entry *seg = &s->segments.entries[s->segments.count - 1];
    assert(seg->id == (addr >> 32));
    (void)addr;
    seg->pending++;
}
void rsi_pending_release(rs_store *s, uint64_t a) {
    if (!a)
        return;
    segment_entry *seg = rsi_segment_find(&s->segments, a >> 32);
    assert(seg && seg->pending);
    seg->pending--;
}
void rsi_segment_append(segment_directory *d, uint32_t id, uint32_t end) {
    segment_entry *entry = &d->entries[d->count++];
    entry->id = id;
    entry->end = end;
    entry->measured = 0;
    entry->pending = 0;
    entry->live = 0;
    atomic_store(&entry->handle, 0);
}

segment_entry *rsi_segment_find(segment_directory *d, uint32_t id) {
    uint32_t lo = 0, hi = d->count;
    /* Direct hit for a contiguous suffix, including the active segment. */
    if (hi) {
        uint32_t distance = d->entries[hi - 1].id - id;
        if (distance < hi && d->entries[hi - 1 - distance].id == id)
            return &d->entries[hi - 1 - distance];
    }
    while (lo < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (d->entries[mid].id == id)
            return &d->entries[mid];
        if (d->entries[mid].id < id)
            lo = mid + 1;
        else
            hi = mid;
    }
    return NULL;
}

static rs_result describe(rs_store *s, uint64_t addr, record_pin *out, segment_entry **found) {
    uint32_t id = addr >> 32, off = (uint32_t)addr;
    if (!id || id > s->log.seg || off < SEG_HEADER || off % 8)
        return RS_CORRUPT;
    segment_entry *entry = rsi_segment_find(&s->segments, id);
    if (!entry)
        return RS_CORRUPT;
    if (found)
        *found = entry;
    /* Read-ahead must stop before the writer's unflushed tail. */
    uint32_t end = id == s->log.seg ? s->log.end - (uint32_t)s->log.buffered : entry->end;
    if (off > end || end - off < HEADER)
        return RS_CORRUPT;
    *out = (record_pin){.fd = -1, .end = end, .addr = addr};
    return RS_OK;
}

static int open_segment(rs_store *s, uint32_t id) {
    char path[32];
    rsi_segment_name(path, id);
    return openat(s->dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
}
rs_result rsi_segment_open(rs_store *s, uint64_t addr, record_pin *out) {
    rs_result e = describe(s, addr, out, NULL);
    if (e)
        return e;
    out->fd = open_segment(s, addr >> 32);
    return out->fd < 0 ? RS_IO : RS_OK;
}

/* Only the mutex owner can change fd or id. First invalidate the tag
 * and establish that there are no readers. A delayed pin may still be
 * examining the atomic fields, so never clear the entire slot. */
static void discard(segment_directory *d, segment_slot *slot) {
    close(slot->fd);
    slot->id = 0;
    d->open--;
}

static segment_slot *victim(segment_directory *d) {
    for (uint64_t n = 0; n < 2ull * d->limit; n++) {
        segment_slot *slot = d->slots + d->hand;
        if (++d->hand == d->limit)
            d->hand = 0;
        if (!slot->id)
            return slot;
        uint64_t idle = tag(slot->id);
        if (atomic_load(&slot->pins) != idle || atomic_exchange(&slot->recent, false))
            continue;
        if (!atomic_compare_exchange_strong(&slot->pins, &idle, 0))
            continue;
        atomic_store(&rsi_segment_find(d, slot->id)->handle, 0);
        discard(d, slot);
        d->evictions++;
        return slot;
    }
    return NULL;
}

static bool try_pin(segment_directory *d, segment_entry *entry, record_pin *out) {
    uint32_t id = entry->id;
    uint32_t handle = atomic_load(&entry->handle);
    if (!handle)
        return false;
    segment_slot *slot = &d->slots[handle - 1];
    uint64_t state = atomic_load(&slot->pins);
    rs_test_point("before-pin-cas");
    while (state >> 32 == id && (uint32_t)state != UINT32_MAX) {
        if (atomic_compare_exchange_weak(&slot->pins, &state, state + 1)) {
            atomic_store_explicit(&slot->recent, true, memory_order_relaxed);
            atomic_fetch_add_explicit(&d->hits, 1, memory_order_relaxed);
            out->slot = slot;
            out->fd = slot->fd;
            return true;
        }
    }
    return false;
}

/* Cache mutex held. Recheck after waiting for a competing fill. */
static rs_result fill_slot(rs_store *s, segment_entry *entry, record_pin *out, uint64_t *epoch) {
    uint32_t id = entry->id;
    segment_directory *d = &s->segments;
    if (try_pin(d, entry, out))
        return RS_OK;
    if (atomic_load(&entry->handle))
        return RS_LIMIT; /* Reader counter saturated. Never create a second slot. */
    segment_slot *slot = victim(d);
    if (!slot) {
        /* Arm notifications before rechecking. A racing last unpin
         * either makes a slot available or observes the flag. */
        atomic_store(&d->notify, true);
        slot = victim(d);
    }
    if (!slot) {
        *epoch = d->epoch;
        return RS_BUSY;
    }
    int fd = open_segment(s, id);
    if (fd < 0)
        return RS_IO;
    slot->fd = fd;
    slot->id = id;
    atomic_store(&slot->recent, true);
    atomic_store(&slot->pins, tag(id) + 1);
    atomic_store(&entry->handle, (uint32_t)(slot - d->slots) + 1);
    d->open++;
    d->misses++;
    out->slot = slot;
    out->fd = fd;
    return RS_OK;
}

rs_result rsi_segment_pin(rs_store *s, uint64_t addr, record_pin *out, uint64_t *epoch) {
    segment_entry *entry;
    rs_result e = describe(s, addr, out, &entry);
    if (e)
        return e;
    segment_directory *d = &s->segments;
    if (!d->slots)
        return RS_INVALID;
    if (try_pin(d, entry, out))
        return RS_OK;
    pthread_mutex_lock(&d->mutex);
    e = fill_slot(s, entry, out, epoch);
    pthread_mutex_unlock(&d->mutex);
    return e;
}

rs_result rsi_segment_wait(rs_store *s, uint64_t epoch, const struct timespec *deadline) {
    segment_directory *d = &s->segments;
    pthread_mutex_lock(&d->mutex);
    d->waits++;
    int rc = 0;
    while (epoch == d->epoch && !rc)
        rc = pthread_cond_timedwait(&d->available, &d->mutex, deadline);
    pthread_mutex_unlock(&d->mutex);
    return rc == ETIMEDOUT ? RS_BUSY : rc ? RS_IO : RS_OK;
}

void rsi_segment_unpin(rs_store *s, record_pin *pin) {
    segment_directory *d = &s->segments;
    segment_slot *slot = pin->slot;
    uint64_t before = atomic_fetch_sub(&slot->pins, 1);
    if ((uint32_t)before != 1)
        return;
    /* For a live segment we no longer own the slot. Only a zero tag
     * transfers the final close to this reader. */
    if (before != 1 && !atomic_load(&d->notify))
        return;
    pthread_mutex_lock(&d->mutex);
    if (before == 1)
        discard(d, slot);
    if (atomic_exchange(&d->notify, false)) {
        d->epoch++;
        pthread_cond_broadcast(&d->available);
    }
    pthread_mutex_unlock(&d->mutex);
}

void rsi_segment_retire(rs_store *s, uint32_t id) {
    segment_directory *d = &s->segments;
    pthread_mutex_lock(&d->mutex);
    segment_entry *entry = rsi_segment_find(d, id);
    uint32_t handle = atomic_exchange(&entry->handle, 0);
    if (handle) {
        segment_slot *slot = &d->slots[handle - 1];
        uint64_t prior = atomic_fetch_and(&slot->pins, UINT32_MAX);
        if (!(uint32_t)prior)
            discard(d, slot);
    }
    /* Pins refer to stable cache slots, never entries. No directory
     * lookup can overlap this shift under the exclusive state lock. */
    for (segment_entry *next = entry + 1; next < d->entries + d->count; ++next, ++entry) {
        entry->id = next->id;
        entry->end = next->end;
        entry->measured = next->measured;
        entry->pending = next->pending;
        entry->live = next->live;
        atomic_store_explicit(&entry->handle,
                              atomic_load_explicit(&next->handle, memory_order_relaxed),
                              memory_order_relaxed);
    }
    d->count--;
    pthread_mutex_unlock(&d->mutex);
}

void rsi_segment_stats(rs_store *s, rs_stats *out) {
    segment_directory *d = &s->segments;
    pthread_mutex_lock(&d->mutex);
    out->open_segments = d->open;
    out->segment_hits = atomic_load_explicit(&d->hits, memory_order_relaxed);
    out->segment_misses = d->misses;
    out->segment_evictions = d->evictions;
    out->segment_waits = d->waits;
    pthread_mutex_unlock(&d->mutex);
}

void rsi_segment_name(char path[32], uint32_t id) {
    snprintf(path, 32, "seg-%08x", id);
}
void rsi_segment_header(rs_store *s, uint32_t id, uint8_t *h) {
    memset(h, 0, SEG_HEADER);
    memcpy(h, "RIDSEG01", 8);
    rsi_set32(h + 8, 1);
    rsi_set32(h + 12, id);
    memcpy(h + 16, s->format.uuid, 16);
    rsi_set32(h + 32, s->format.capacity);
    rsi_set32(h + 60, rsi_crc(h, 60));
}

/* The writer publishes the new segment only after its header and name are durable. */
rs_result rsi_segment_create(rs_store *s, uint32_t id, int *out) {
    char path[32];
    rsi_segment_name(path, id);
    int fd = openat(s->dir, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        return RS_IO;
    uint8_t h[SEG_HEADER];
    rsi_segment_header(s, id, h);
    rs_result e = rsi_transfer(fd, h, sizeof h, 0, true);
    if (!e)
        e = rsi_flush(fd);
    if (!e)
        e = rsi_flush(s->dir);
    if (e)
        close(fd);
    else
        *out = fd;
    return e;
}

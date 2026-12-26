#include "storage/segment_cache.h"
#include "storage/segment.h"
#include "base/budget.h"
#include "base/io.h"
#include "base/codec.h"
#include <errno.h>
#include <fcntl.h>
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

rs_result rsi_segments_init(segment_directory *d, memory_budget *budget, uint32_t limit) {
    if (pthread_mutex_init(&d->mutex, NULL))
        return RS_IO;
    if (pthread_cond_init(&d->available, NULL)) {
        pthread_mutex_destroy(&d->mutex);
        return RS_IO;
    }
    atomic_init(&d->hits, 0);
    atomic_init(&d->notify, false);
    if (limit) {
        d->slots = rsi_alloc(budget, limit, sizeof(segment_slot));
        if (!d->slots) {
            pthread_cond_destroy(&d->available);
            pthread_mutex_destroy(&d->mutex);
            return RS_NOMEM;
        }
        d->limit = limit;
        for (uint32_t i = 0; i < d->limit; i++) {
            atomic_init(&d->slots[i].pins, 0);
            atomic_init(&d->slots[i].recent, false);
        }
    }
    return RS_OK;
}

void rsi_segments_destroy(segment_directory *d) {
    for (uint32_t i = 0; i < d->limit; i++)
        if (d->slots[i].id)
            close(d->slots[i].fd);
    rsi_free(d->slots);
    rsi_free(d->entries);
    pthread_cond_destroy(&d->available);
    pthread_mutex_destroy(&d->mutex);
}

static rs_result describe(segment_directory *d, const log_state *log, uint64_t addr,
                          record_pin *out, segment_entry **found) {
    uint32_t id = addr >> 32, off = (uint32_t)addr;
    if (!id || id > log->seg || off < SEG_HEADER || off % 8)
        return RS_CORRUPT;
    segment_entry *entry = rsi_segment_find(d, id);
    if (!entry)
        return RS_CORRUPT;
    if (found)
        *found = entry;
    /* Read-ahead must stop before the writer's unflushed tail. */
    uint32_t end = id == log->seg ? log->end - (uint32_t)log->buffered : entry->end;
    if (off > end || end - off < HEADER)
        return RS_CORRUPT;
    *out = (record_pin){.fd = -1, .end = end, .addr = addr};
    return RS_OK;
}

static int open_segment(int dir, uint32_t id) {
    char path[32];
    rsi_segment_name(path, id);
    return openat(dir, path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
}
rs_result rsi_segment_open(segment_directory *d, int dir, const log_state *log, uint64_t addr,
                           record_pin *out) {
    rs_result e = describe(d, log, addr, out, NULL);
    if (e)
        return e;
    out->fd = open_segment(dir, addr >> 32);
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
static rs_result fill_slot(segment_directory *d, int dir, segment_entry *entry, record_pin *out,
                           uint64_t *epoch) {
    uint32_t id = entry->id;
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
    int fd = open_segment(dir, id);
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

rs_result rsi_segment_pin(segment_directory *d, int dir, const log_state *log, uint64_t addr,
                          record_pin *out, uint64_t *epoch) {
    segment_entry *entry;
    rs_result e = describe(d, log, addr, out, &entry);
    if (e)
        return e;
    if (!d->slots)
        return RS_INVALID;
    if (try_pin(d, entry, out))
        return RS_OK;
    pthread_mutex_lock(&d->mutex);
    e = fill_slot(d, dir, entry, out, epoch);
    pthread_mutex_unlock(&d->mutex);
    return e;
}

rs_result rsi_segment_wait(segment_directory *d, uint64_t epoch, const struct timespec *deadline) {
    pthread_mutex_lock(&d->mutex);
    d->waits++;
    int rc = 0;
    while (epoch == d->epoch && !rc)
        rc = pthread_cond_timedwait(&d->available, &d->mutex, deadline);
    pthread_mutex_unlock(&d->mutex);
    return rc == ETIMEDOUT ? RS_BUSY : rc ? RS_IO : RS_OK;
}

void rsi_segment_unpin(segment_directory *d, record_pin *pin) {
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

void rsi_segment_retire(segment_directory *d, uint32_t id) {
    pthread_mutex_lock(&d->mutex);
    segment_entry *entry = rsi_segment_find(d, id);
    uint32_t handle = atomic_exchange(&entry->handle, 0);
    if (handle) {
        segment_slot *slot = &d->slots[handle - 1];
        uint64_t prior = atomic_fetch_and(&slot->pins, UINT32_MAX);
        if (!(uint32_t)prior)
            discard(d, slot);
    }
    rsi_segment_remove(d, entry);
    pthread_mutex_unlock(&d->mutex);
}

void rsi_segment_stats(segment_directory *d, rs_stats *out) {
    pthread_mutex_lock(&d->mutex);
    out->open_segments = d->open;
    out->segment_hits = atomic_load_explicit(&d->hits, memory_order_relaxed);
    out->segment_misses = d->misses;
    out->segment_evictions = d->evictions;
    out->segment_waits = d->waits;
    pthread_mutex_unlock(&d->mutex);
}

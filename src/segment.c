#include "segment.h"
#include "budget.h"
#include "io.h"
#include "codec.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

/* The cache mutex serializes reference transitions, CLOCK and directory links.
 * Only state lock -> cache mutex is allowed. Unpin never needs the state lock. */
typedef struct segment_slot {
    int fd;
    uint32_t id;
    size_t readers;
    bool recent, retired;
} segment_slot;

rs_result rsi_segments_init(rs_store *s) {
    segment_directory *d = &s->segments;
    if (pthread_mutex_init(&d->mutex, NULL))
        return RS_IO;
    if (pthread_cond_init(&d->available, NULL)) {
        pthread_mutex_destroy(&d->mutex);
        return RS_IO;
    }
    if (!s->verify) {
        d->slots = rsi_alloc(s, s->options.max_open_segments, sizeof(segment_slot));
        if (!d->slots) {
            pthread_cond_destroy(&d->available);
            pthread_mutex_destroy(&d->mutex);
            return RS_NOMEM;
        }
        d->limit = s->options.max_open_segments;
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
    segment_entry *p = rsi_grow(s, d->entries, capacity * sizeof *p);
    if (!p)
        return RS_NOMEM;
    d->entries = p;
    d->capacity = capacity;
    return RS_OK;
}

static rs_result describe(rs_store *s, uint64_t addr, record_pin *out) {
    uint32_t id = addr >> 32, off = (uint32_t)addr;
    if (!id || id > s->log.seg || off < SEG_HEADER || off % 8)
        return RS_CORRUPT;
    uint32_t end = id == s->log.seg ? s->log.end : s->segments.entries[id - 1].end;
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
    rs_result e = describe(s, addr, out);
    if (e)
        return e;
    out->fd = open_segment(s, addr >> 32);
    return out->fd < 0 ? RS_IO : RS_OK;
}

static void discard(segment_directory *d, segment_slot *slot) {
    close(slot->fd);
    *slot = (segment_slot){0};
    d->open--;
}

/* Two passes give each unpinned entry one second chance. */
static segment_slot *victim(segment_directory *d) {
    for (uint64_t n = 0; n < 2ull * d->limit; n++) {
        segment_slot *slot = d->slots + d->hand;
        if (++d->hand == d->limit)
            d->hand = 0;
        if (!slot->id)
            return slot;
        if (slot->readers)
            continue;
        if (slot->recent) {
            slot->recent = false;
            continue;
        }
        d->entries[slot->id - 1].handle = 0;
        discard(d, slot);
        d->evictions++;
        return slot;
    }
    return NULL;
}

rs_result rsi_segment_pin(rs_store *s, uint64_t addr, record_pin *out, uint64_t *epoch) {
    rs_result e = describe(s, addr, out);
    if (e)
        return e;
    uint32_t id = addr >> 32;
    segment_directory *d = &s->segments;
    pthread_mutex_lock(&d->mutex);
    if (!d->slots) { /* Offline verification never pins shared descriptors. */
        pthread_mutex_unlock(&d->mutex);
        return RS_INVALID;
    }
    segment_entry *entry = d->entries + id - 1;
    segment_slot *slot = entry->handle ? &d->slots[entry->handle - 1] : NULL;
    if (slot)
        d->hits++;
    else {
        slot = victim(d);
        if (!slot) {
            *epoch = d->epoch;
            pthread_mutex_unlock(&d->mutex);
            return RS_BUSY;
        }
        int fd = open_segment(s, id);
        if (fd < 0) {
            pthread_mutex_unlock(&d->mutex);
            return RS_IO;
        }
        *slot = (segment_slot){.fd = fd, .id = id};
        entry->handle = (uint32_t)(slot - d->slots) + 1;
        d->open++;
        d->misses++;
    }
    slot->readers++;
    slot->recent = true;
    out->slot = slot;
    out->fd = slot->fd;
    pthread_mutex_unlock(&d->mutex);
    return RS_OK;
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
    pthread_mutex_lock(&d->mutex);
    segment_slot *slot = pin->slot;
    if (!--slot->readers) {
        if (slot->retired)
            discard(d, slot);
        d->epoch++;
        pthread_cond_broadcast(&d->available);
    }
    pthread_mutex_unlock(&d->mutex);
}

void rsi_segment_retire(rs_store *s, uint32_t id) {
    segment_directory *d = &s->segments;
    pthread_mutex_lock(&d->mutex);
    uint32_t handle = d->entries[id - 1].handle;
    if (handle) {
        segment_slot *slot = &d->slots[handle - 1];
        d->entries[id - 1].handle = 0;
        if (slot->readers)
            slot->retired = true;
        else
            discard(d, slot);
    }
    pthread_mutex_unlock(&d->mutex);
}

void rsi_segment_stats(rs_store *s, rs_stats *out) {
    segment_directory *d = &s->segments;
    pthread_mutex_lock(&d->mutex);
    out->open_segments = d->open;
    out->segment_hits = d->hits;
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

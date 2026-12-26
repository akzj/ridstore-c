#include "storage/segment.h"
#include "base/budget.h"
#include "base/io.h"
#include "base/codec.h"
#include <errno.h>
#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

rs_result rsi_segments_reserve(segment_directory *d, memory_budget *budget, uint32_t count) {
    if (count <= d->capacity)
        return RS_OK;
    size_t capacity = count;
    if (d->capacity && d->capacity <= UINT32_MAX / 2 && capacity < d->capacity * 2)
        capacity = d->capacity * 2;
    if (capacity > SIZE_MAX / sizeof *d->entries)
        return RS_NOMEM;
    segment_entry *p = rsi_alloc(budget, capacity, sizeof *p);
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

void rsi_pending_acquire(segment_directory *d, uint64_t addr) {
    segment_entry *seg = &d->entries[d->count - 1];
    assert(seg->id == (addr >> 32));
    (void)addr;
    seg->pending++;
}
void rsi_pending_release(segment_directory *d, uint64_t a) {
    if (!a)
        return;
    segment_entry *seg = rsi_segment_find(d, a >> 32);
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

void rsi_segment_remove(segment_directory *d, segment_entry *entry) {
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
}
void rsi_segment_name(char path[32], uint32_t id) {
    snprintf(path, 32, "seg-%08x", id);
}
void rsi_segment_header(const store_format *format, uint32_t id, uint8_t *h) {
    memset(h, 0, SEG_HEADER);
    memcpy(h, "RIDSEG01", 8);
    rsi_set32(h + 8, 1);
    rsi_set32(h + 12, id);
    memcpy(h + 16, format->uuid, 16);
    rsi_set32(h + 32, format->capacity);
    rsi_set32(h + 60, rsi_crc(h, 60));
}

/* The writer publishes the new segment only after its header and name are durable. */
rs_result rsi_segment_create(int dir, const store_format *format, uint32_t id, int *out) {
    char path[32];
    rsi_segment_name(path, id);
    int fd = openat(dir, path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        return RS_IO;
    uint8_t h[SEG_HEADER];
    rsi_segment_header(format, id, h);
    rs_result e = rsi_transfer(fd, h, sizeof h, 0, true);
    if (!e)
        e = rsi_flush(fd);
    if (!e)
        e = rsi_flush(dir);
    if (e)
        close(fd);
    else
        *out = fd;
    return e;
}

#include "storage/segment.h"
#include "base/budget.h"
#include "base/io.h"
#include "base/codec.h"
#include <errno.h>
#include <assert.h>
#include <dirent.h>
#include <stdlib.h>
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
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
            p[i].dense_seq = d->entries[i].dense_seq;
            p[i].dense = d->entries[i].dense;
            p[i].verified_empty = d->entries[i].verified_empty;
            p[i].pending = d->entries[i].pending;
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
    entry->dense_seq = 0;
    entry->dense = entry->verified_empty = false;
    entry->pending = 0;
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
        entry->dense_seq = next->dense_seq;
        entry->dense = next->dense;
        entry->verified_empty = next->verified_empty;
        entry->pending = next->pending;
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

rs_result rsi_segment_open_file(int dir, const store_format *format, uint32_t id, bool writable,
                                int *out, uint64_t *size) {
    char path[32];
    rsi_segment_name(path, id);
    int mode = writable ? O_RDWR : O_RDONLY;
    int fd = openat(dir, path, mode | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0)
        return errno == ENOENT ? RS_CORRUPT : RS_IO;

    /* A frame binds its RID and address, but only the segment header binds
     * those bytes to the store. Check the same fd that will serve reads. */
    struct stat st;
    rs_result e = fstat(fd, &st) ? RS_IO : RS_OK;
    if (!e && (!S_ISREG(st.st_mode) || st.st_size < SEG_HEADER))
        e = RS_CORRUPT;
    if (!e) {
        uint8_t got[SEG_HEADER], want[SEG_HEADER];
        rsi_segment_header(format, id, want);
        e = rsi_transfer(fd, got, sizeof got, 0, false);
        if (!e && memcmp(got, want, sizeof got))
            e = RS_CORRUPT;
    }
    if (e) {
        close(fd);
        return e;
    }
    if (size)
        *size = (uint64_t)st.st_size;
    *out = fd;
    return RS_OK;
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

/* Outside the record area. The second word cannot be a frame type.
 * Bind the link to this store and to its exact physical position. */
void rsi_segment_seal(const store_format *format, uint32_t id, uint32_t end, uint8_t *out) {
    uint8_t key[28];
    memcpy(key, format->uuid, 16);
    rsi_set32(out, id + 1);
    memcpy(out + 4, "SEAL", 4);
    rsi_set32(out + 8, end);
    memcpy(key + 16, out, 12);
    rsi_set32(out + 12, rsi_crc(key, sizeof key));
}

static int compare_ids(const void *a, const void *b) {
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

typedef enum { DISCOVER, CHECK_LEGACY, CLEAN_LEGACY } directory_pass;

/* Legacy manifests explicitly exclude retired files. In 04, enumerate
 * actual IDs, never allocate or probe the gaps in a retired prefix. */
static rs_result enumerate(segment_directory *segments, memory_budget *budget, int directory,
                           uint32_t cut, uint32_t witness, directory_pass pass, uint32_t *highest) {
    int fd = fcntl(directory, F_DUPFD_CLOEXEC, 0);
    if (fd < 0)
        return RS_IO;
    DIR *dir = fdopendir(fd);
    if (!dir) {
        close(fd);
        return RS_IO;
    }
    rs_result result = RS_OK;
    uint32_t *ids = NULL;
    size_t count = 0, capacity = 0;
    rewinddir(dir);
    for (;;) {
        errno = 0;
        struct dirent *d = readdir(dir);
        if (!d) {
            if (errno)
                result = RS_IO;
            break;
        }
        const char *name = d->d_name;
        if (strncmp(name, "seg-", 4) || strlen(name) != 12)
            continue;
        uint32_t id = 0;
        for (unsigned i = 4; i < 12; i++) {
            char c = name[i];
            if (c >= '0' && c <= '9')
                id = id * 16 + (c - '0');
            else if (c >= 'a' && c <= 'f')
                id = id * 16 + (c - 'a' + 10);
            else {
                id = 0;
                break;
            }
        }
        if (!id)
            continue;
        if (pass == DISCOVER) {
            if (count == capacity) {
                if (capacity > SIZE_MAX / (2 * sizeof *ids)) {
                    result = RS_NOMEM;
                    break;
                }
                capacity = capacity ? capacity * 2 : 16;
                uint32_t *next = rsi_grow(budget, ids, capacity * sizeof *ids);
                if (!next) {
                    result = RS_NOMEM;
                    break;
                }
                ids = next;
            }
            ids[count++] = id;
        } else if (id > witness) {
            if (id - witness != 1) {
                result = RS_CORRUPT;
                break;
            }
            if (pass == CHECK_LEGACY)
                *highest = id;
        } else if (id < witness && !rsi_segment_find(segments, id)) {
            if (pass == CHECK_LEGACY) {
                /* Retired files were once published. Require a complete
                 * header belonging to this database before removing one. */
                int old;
                result = rsi_segment_open_file(directory, segments->format, id, false, &old, NULL);
                if (result)
                    break;
                close(old);
            } else if (unlinkat(directory, name, 0) && errno != ENOENT) {
                result = RS_IO;
                break;
            }
        }
    }
    if (closedir(dir))
        result = RS_IO;
    if (!result && pass == DISCOVER) {
        if (!count || count > UINT32_MAX)
            result = RS_CORRUPT;
        else
            result = rsi_segments_reserve(segments, budget, (uint32_t)count);
        if (!result) {
            qsort(ids, count, sizeof *ids, compare_ids);
            for (size_t i = 0; i < count; i++) {
                if (ids[i] > cut && (!i || ids[i] - ids[i - 1] != 1)) {
                    result = RS_CORRUPT;
                    break;
                }
                rsi_segment_append(segments, ids[i], 0);
            }
            *highest = ids[count - 1];
            if (*highest < witness)
                result = RS_CORRUPT;
        }
    }
    rsi_free(ids);
    return result;
}

rs_result rsi_segments_discover(segment_directory *segments, memory_budget *budget, int directory,
                                uint32_t cut, uint32_t witness, uint32_t *highest) {
    *highest = witness;
    directory_pass pass = segments->format->legacy_manifest ? CHECK_LEGACY : DISCOVER;
    return enumerate(segments, budget, directory, cut, witness, pass, highest);
}
rs_result rsi_segments_cleanup_legacy(segment_directory *segments, int directory, uint32_t active) {
    return enumerate(segments, NULL, directory, 0, active, CLEAN_LEGACY, NULL);
}

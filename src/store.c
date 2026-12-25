#include "internal.h"
#include <stdio.h>
_Static_assert(RIDSTORE_DELTA_LIMIT >= RIDSTORE_MAX_BATCH_MUTATIONS, "delta limit too low");
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {
    entry change;
    uint64_t expected;
    bool allocated, changed, conditional;
} mutation;
struct rs_batch {
    rs_store *s;
    uint64_t id;
    size_t count, capacity;
    mutation *items;
    rs_batch *next;
};

static void release(rs_store *s) {
    if (s->fd >= 0)
        close(s->fd);
    if (s->dir >= 0)
        close(s->dir);
    if (s->snap >= 0)
        close(s->snap);
    pthread_mutex_destroy(&s->queue);
    pthread_rwlock_destroy(&s->lock);
    free(s->first);
    free(s->ends);
    free(s->map);
    free(s);
}

static rs_result start(const char *path, rs_store **out, bool create, bool verify) {
    if (!path || !out)
        return RS_INVALID;
    *out = NULL;
    rs_store *s = calloc(1, sizeof *s);
    if (!s)
        return RS_NOMEM;
    s->fd = s->dir = s->snap = -1;
    s->verify = verify;
    if (pthread_rwlock_init(&s->lock, NULL)) {
        free(s);
        return RS_IO;
    }
    if (pthread_mutex_init(&s->queue, NULL)) {
        pthread_rwlock_destroy(&s->lock);
        free(s);
        return RS_IO;
    }
    rs_result e = RS_OK;
    if (create && mkdir(path, 0700))
        e = errno == EEXIST ? RS_BUSY : RS_IO;
    if (!e) {
        s->dir = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (s->dir < 0)
            e = RS_IO;
        else if (flock(s->dir, LOCK_EX | LOCK_NB))
            e = errno == EWOULDBLOCK ? RS_BUSY : RS_IO;
    }
    s->recovering = true;
    if (!e)
        e = log_start(s, create);
    if (!e && create) {
        int parent = openat(s->dir, "..", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (parent < 0)
            e = RS_IO;
        else {
            e = flush(parent);
            close(parent);
        }
    }
    s->recovering = false;
    if (e)
        release(s);
    else
        *out = s;
    return e;
}
rs_result rs_create(const char *path, rs_store **out) {
    return start(path, out, true, false);
}
rs_result rs_open(const char *path, rs_store **out) {
    return start(path, out, false, false);
}
rs_result rs_close(rs_store *s) {
    if (!s)
        return RS_INVALID;
    if (s->batches)
        return RS_BUSY;
    release(s);
    return RS_OK;
}

/* Linear probing, zero key denotes an unused slot. Deleted keys keep their slot. */
static entry *find(entry *map, size_t slots, uint64_t id) {
    size_t i = (id * UINT64_C(11400714819323198485)) & (slots - 1);
    while (map[i].id && map[i].id != id)
        i = (i + 1) & (slots - 1);
    return map + i;
}
static uint64_t lookup(rs_store *s, uint64_t id) {
    if (s->slots) {
        entry *v = find(s->map, s->slots, id);
        if (v->id)
            return v->addr;
    }
    uint64_t a = 0;
    rs_result e = snapshot_lookup(s, id, &a);
    if (e) {
        s->failed = true;
        s->fault = e;
    }
    return a;
}
static rs_result prepare(rs_store *s, size_t extra) {
    if (extra > s->delta_limit)
        return RS_LIMIT;
    if (s->used > s->delta_limit - extra) {
        if (s->recovering)
            return RS_CORRUPT;
        rs_result e = checkpoint(s, 0);
        if (e)
            return e;
    }
    size_t cap = s->slots ? s->slots : 64;
    if (extra > SIZE_MAX - s->used)
        return RS_LIMIT;
    while (cap / 2 < s->used + extra) {
        if (cap > SIZE_MAX / 2 / sizeof(entry))
            return RS_LIMIT;
        cap *= 2;
    }
    if (cap == s->slots)
        return RS_OK;
    entry *map = calloc(cap, sizeof *map);
    if (!map)
        return RS_NOMEM;
    for (size_t i = 0; i < s->slots; i++) {
        entry v = s->map[i];
        if (v.id)
            *find(map, cap, v.id) = v;
    }
    free(s->map);
    s->map = map;
    s->slots = cap;
    return RS_OK;
}
static void publish(rs_store *s, const uint8_t *p, uint32_t n) {
    for (uint32_t i = 0; i < n; i += 16) {
        uint64_t id = u64(p + i);
        entry *v = find(s->map, s->slots, id);
        if (!v->id)
            s->used++;
        *v = (entry){id, u64(p + i + 8)};
    }
    s->seq++;
}

rs_result replay_commit(rs_store *s, record r, uint64_t addr, const uint8_t *p) {
    if (r.arg != s->seq + 1)
        return RS_CORRUPT;
    uint64_t prev = 0;
    for (uint32_t i = 0; i < r.len; i += 16) {
        uint64_t id = u64(p + i), a = u64(p + i + 8);
        if (id <= prev || id > s->rid_high || a >= addr)
            return RS_CORRUPT;
        prev = id;
        if (a) {
            rs_result e = read_put(s, a, id, r.batch, NULL, NULL);
            if (e)
                return e;
        }
    }
    rs_result e = prepare(s, r.len / 16);
    if (!e)
        publish(s, p, r.len);
    return e;
}

static rs_result do_get(rs_store *s, uint64_t id, void *buf, size_t *len, rs_token *t) {
    if (!s || !id || !len || (!buf && *len))
        return RS_INVALID;
    if (s->failed)
        return RS_IO;
    uint64_t a = 0;
    entry *v = s->slots ? find(s->map, s->slots, id) : NULL;
    if (v && v->id)
        a = v->addr;
    else {
        rs_result e = snapshot_lookup(s, id, &a);
        if (e)
            return e;
    }
    if (!a)
        return RS_NOT_FOUND;
    rs_result e = read_put(s, a, id, 0, buf, len);

    if (!e && t) {
        memcpy(t->store, s->uuid, 16);
        t->addr = a;
    }
    return e;
}

static rs_result issue(rs_store *s, bool batch, uint64_t *out) {
    if (s->failed)
        return RS_IO;
    uint64_t *v = batch ? &s->bid : &s->rid;
    uint64_t *high = batch ? &s->bid_high : &s->rid_high;
    if (*v == *high) {
        if (*high > UINT64_MAX - 1024)
            return RS_LIMIT;
        record r = {RESERVE, 0, s->rid_high, s->bid_high};
        if (batch)
            r.arg += 1024;
        else
            r.batch += 1024;
        rs_result e = append(s, r, NULL, true, NULL);
        if (e)
            return e;
        *high += 1024;
    }
    *out = ++*v;
    return RS_OK;
}

static rs_result do_begin(rs_store *s, rs_batch **out) {
    if (!s || !out)
        return RS_INVALID;
    *out = NULL;
    if (s->batches >= RIDSTORE_MAX_BATCHES)
        return RS_BUSY;
    rs_batch *b = calloc(1, sizeof *b);
    if (!b)
        return RS_NOMEM;
    rs_result e = issue(s, true, &b->id);
    if (e) {
        free(b);
        return e;
    }
    b->s = s;
    b->next = s->open;
    s->open = b;
    s->batches++;
    *out = b;
    return RS_OK;
}

static mutation *item(rs_batch *b, uint64_t id) {
    for (size_t i = 0; i < b->count; i++)
        if (b->items[i].change.id == id)
            return b->items + i;
    return NULL;
}
static rs_result reserve_item(rs_batch *b) {
    if (b->count >= b->s->max_changes)
        return RS_LIMIT;
    if (b->count == b->capacity) {
        size_t n = b->capacity ? 2 * b->capacity : 8;
        mutation *p = realloc(b->items, n * sizeof *p);
        if (!p)
            return RS_NOMEM;
        b->items = p;
        b->capacity = n;
    }
    return RS_OK;
}
static rs_result do_allocate(rs_batch *b, uint64_t *id) {
    if (!b || !id)
        return RS_INVALID;
    rs_result e = reserve_item(b);
    if (!e)
        e = issue(b->s, false, id);
    if (!e)
        b->items[b->count++] = (mutation){.allocated = true, .change.id = *id};
    return e;
}
static rs_result change(rs_batch *b, uint64_t id, const void *data, size_t len, bool del) {
    if (!b || !id || (len && !data))
        return RS_INVALID;
    rs_store *s = b->s;
    if (s->failed)
        return RS_IO;
    if (len > s->max_value)
        return RS_LIMIT;
    mutation *m = item(b, id);
    if (!m) {
        if (id > s->rid_high)
            return RS_NOT_FOUND;
        if (!del && !lookup(s, id))
            return s->failed ? s->fault : RS_NOT_FOUND;
        rs_result e = reserve_item(b);
        if (e)
            return e;
    }
    uint64_t a = 0;
    if (!del) {
        rs_result e = append(s, (record){PUT, (uint32_t)len, b->id, id}, data, false, &a);
        if (e)
            return e;
    }
    if (!m) {
        m = b->items + b->count++;
        *m = (mutation){.change.id = id};
    }
    m->changed = true;
    m->change.addr = a;
    return RS_OK;
}
static rs_result do_put(rs_batch *b, uint64_t id, const void *p, size_t n) {
    return change(b, id, p, n, false);
}
static rs_result do_delete(rs_batch *b, uint64_t id) {
    return change(b, id, NULL, 0, true);
}
static rs_result do_expect(rs_batch *b, uint64_t id, const rs_token *t) {
    if (!b || !id || (t && (!t->addr || memcmp(t->store, b->s->uuid, 16))))
        return RS_INVALID;
    mutation *m = item(b, id);
    uint64_t a = t ? t->addr : 0;
    if (!m || !m->changed || (m->conditional && m->expected != a))
        return RS_INVALID;
    m->expected = a;
    m->conditional = true;
    return RS_OK;
}

static void finish(rs_batch *b) {
    rs_batch **at = &b->s->open;
    while (*at != b)
        at = &(*at)->next;
    *at = b->next;
    b->s->batches--;
    free(b->items);
    free(b);
}
static rs_result do_abort(rs_batch *b) {
    if (!b)
        return RS_INVALID;
    rs_result e = append(b->s, (record){ABORT, 0, b->id, 0}, NULL, false, NULL);
    finish(b);
    return e;
}
static int compare(const void *a, const void *b) {
    uint64_t x = ((const mutation *)a)->change.id, y = ((const mutation *)b)->change.id;
    return (x > y) - (x < y);
}
static rs_result commit(rs_batch *b, uint64_t *seq, bool sync) {
    rs_store *s = b->s;
    if (s->failed)
        return RS_IO;
    if (s->seq == UINT64_MAX)
        return RS_LIMIT;
    uint32_t n = 0;
    for (size_t i = 0; i < b->count; i++) {
        mutation *m = b->items + i;
        if (!m->changed)
            continue;
        uint64_t old = lookup(s, m->change.id);
        if (s->failed)
            return s->fault;
        if ((m->conditional && old != m->expected) || (!m->allocated && m->change.addr && !old))
            return RS_CONFLICT;
        n += 16;
    }
    if (!n)
        return RS_INVALID;
    rs_result e = prepare(s, n / 16);
    if (e)
        return e;
    uint8_t *p = malloc(n);
    if (!p)
        return RS_NOMEM;
    qsort(b->items, b->count, sizeof *b->items, compare);
    uint32_t pos = 0;
    for (size_t i = 0; i < b->count; i++) {
        if (!b->items[i].changed)
            continue;
        set64(p + pos, b->items[i].change.id);
        set64(p + pos + 8, b->items[i].change.addr);
        pos += 16;
    }
    e = append(s, (record){COMMIT, n, b->id, s->seq + 1}, p, sync, NULL);
    if (!e) {
        publish(s, p, n);
        if (seq)
            *seq = s->seq;
    }
    free(p);
    return e;
}

/* The first caller drains a FIFO while the next group queues. The write lock
 * hides all speculative mapping changes until the group sync succeeds. */
typedef struct commit_job {
    rs_batch *b;
    uint64_t seq;
    rs_result rc;
    bool done;
    pthread_cond_t ready;
    struct commit_job *next;
} commit_job;

static void run_group(rs_store *s) {
    pthread_rwlock_wrlock(&s->lock);
    pthread_mutex_lock(&s->queue);
    commit_job *list = s->head, *last = list;
    size_t budget = list->b->count;
    for (size_t i = 1; i < 32 && last->next; i++) {
        if (budget + last->next->b->count > s->delta_limit)
            break;
        last = last->next;
        budget += last->b->count;
    }
    s->head = last->next;
    if (!s->head)
        s->tail = NULL;
    last->next = NULL;
    pthread_mutex_unlock(&s->queue);

    rs_result prior = RS_OK;
    if (s->failed)
        prior = RS_IO;
    else if (budget > s->delta_limit - s->used)
        prior = checkpoint(s, 0);
    bool wrote = false;
    for (commit_job *j = list; j; j = j->next) {
        j->rc = prior ? prior : commit(j->b, &j->seq, false);
        if (!j->rc)
            wrote = true;
        finish(j->b);
    }
    if (wrote) {
        rs_test_point("before-commit-sync");
        if (s->failed || flush(s->fd)) {
            s->failed = true;
            for (commit_job *j = list; j; j = j->next)
                if (!j->rc)
                    j->rc = RS_UNKNOWN;
        } else {
            rs_test_point("after-commit-sync");
            s->sync_groups++;
        }
    }
    pthread_rwlock_unlock(&s->lock);
    pthread_mutex_lock(&s->queue);
    for (commit_job *j = list; j; j = j->next) {
        j->done = true;
        pthread_cond_signal(&j->ready);
    }
    s->running = false;
    if (s->head)
        pthread_cond_signal(&s->head->ready);
}
rs_result rs_commit(rs_batch *b, uint64_t *seq) {
    if (!b)
        return RS_INVALID;
    rs_store *s = b->s;
    commit_job job = {.b = b, .ready = PTHREAD_COND_INITIALIZER};
    pthread_mutex_lock(&s->queue);
    if (s->tail)
        s->tail->next = &job;
    else
        s->head = &job;
    s->tail = &job;
    while (!job.done) {
        if (s->head == &job && !s->running) {
            s->running = true;
            pthread_mutex_unlock(&s->queue);
            run_group(s);
        } else
            pthread_cond_wait(&job.ready, &s->queue);
    }
    pthread_mutex_unlock(&s->queue);
    pthread_cond_destroy(&job.ready);
    if (!job.rc && seq)
        *seq = job.seq;
    return job.rc;
}

static bool pinned(rs_store *s, uint32_t id) {
    for (rs_batch *b = s->open; b; b = b->next)
        for (size_t i = 0; i < b->count; i++)
            if ((b->items[i].change.addr >> 32) == id)
                return true;
    return false;
}

rs_result rs_verify(const char *path) {
    rs_store *s;
    rs_result e = start(path, &s, false, true);
    if (!e)
        release(s);
    return e;
}
rs_result rs_status(rs_store *s, rs_stats *out) {
    if (!s || !out)
        return RS_INVALID;
    pthread_rwlock_rdlock(&s->lock);
    rs_stats st = {.commit_seq = s->seq,
                   .covered_seq = s->covered,
                   .live_records = s->live,
                   .active_segment = s->seg,
                   .open_batches = s->batches,
                   .delta_entries = s->used,
                   .log_bytes = s->end,
                   .sync_groups = s->sync_groups};
    rs_result e = s->failed ? RS_IO : RS_OK;
    for (uint32_t i = 1; i < s->seg; i++) {
        if (!s->ends[i - 1])
            continue;
        st.sealed_segments++;
        st.log_bytes += s->ends[i - 1];
        if (pinned(s, i))
            st.pinned_segments++;
    }
    for (size_t i = 0; !e && i < s->slots; i++) {
        entry v = s->map[i];
        if (!v.id)
            continue;
        uint64_t old;
        e = snapshot_lookup(s, v.id, &old);
        if (old && !v.addr)
            st.live_records--;
        if (!old && v.addr)
            st.live_records++;
    }
    if (!e)
        *out = st;
    pthread_rwlock_unlock(&s->lock);
    return e;
}

rs_result rs_get(rs_store *s, uint64_t id, void *p, size_t *n, rs_token *t) {
    if (!s)
        return RS_INVALID;
    pthread_rwlock_rdlock(&s->lock);
    rs_result e = do_get(s, id, p, n, t);
    pthread_rwlock_unlock(&s->lock);
    return e;
}
#define LOCKED(store, call)                                                                        \
    do {                                                                                           \
        rs_store *owner = (store);                                                                 \
        if (!owner)                                                                                \
            return RS_INVALID;                                                                     \
        pthread_rwlock_wrlock(&owner->lock);                                                       \
        rs_result result = (call);                                                                 \
        pthread_rwlock_unlock(&owner->lock);                                                       \
        return result;                                                                             \
    } while (0)
rs_result rs_begin(rs_store *s, rs_batch **b) {
    LOCKED(s, do_begin(s, b));
}
rs_result rs_allocate(rs_batch *b, uint64_t *id) {
    LOCKED(b ? b->s : NULL, do_allocate(b, id));
}
rs_result rs_put(rs_batch *b, uint64_t id, const void *data, size_t n) {
    LOCKED(b ? b->s : NULL, do_put(b, id, data, n));
}
rs_result rs_delete(rs_batch *b, uint64_t id) {
    LOCKED(b ? b->s : NULL, do_delete(b, id));
}
rs_result rs_expect(rs_batch *b, uint64_t id, const rs_token *t) {
    LOCKED(b ? b->s : NULL, do_expect(b, id, t));
}
rs_result rs_abort(rs_batch *b) {
    LOCKED(b ? b->s : NULL, do_abort(b));
}
rs_result rs_checkpoint(rs_store *s) {
    LOCKED(s, checkpoint(s, 0));
}

/* Maintenance is serialized in v0.1. Check every source header before copying
 * live values. Each relocation batch is itself a recoverable transaction. */
static rs_result walk_source(rs_store *s, uint32_t seg, bool copy, uint64_t *live) {
    char path[32];
    snprintf(path, sizeof path, "seg-%08x", seg);
    int fd = openat(s->dir, path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return RS_IO;
    uint32_t end = s->ends[seg - 1];
    rs_batch *b = NULL;
    rs_result e = RS_OK;
    *live = 0;
    for (uint32_t off = SEG_HEADER; off < end;) {
        uint8_t h[HEADER];
        uint32_t left = end - off;
        uint64_t addr = address(seg, off);
        if (left < 24) {
            e = RS_CORRUPT;
            break;
        }
        e = transfer(fd, h, left < HEADER ? left : HEADER, off, false);
        if (e)
            break;
        if (left < header_size(h[4])) {
            e = RS_CORRUPT;
            break;
        }
        record r;
        e = decode(h, addr, &r);
        if (e)
            break;
        size_t bytes = span(r.type, r.len);
        if (bytes > left || (r.type == PUT && r.len > s->max_value) ||
            (r.type == COMMIT && r.len / 16 > s->max_changes)) {
            e = RS_CORRUPT;
            break;
        }
        if (r.type == PUT) {
            uint64_t now = lookup(s, r.arg);
            if (s->failed) {
                e = s->fault;
                break;
            }
            if (now == addr) {
                *live += bytes;
                if (copy) {
                    if (!b)
                        e = do_begin(s, &b);
                    if (e)
                        break;
                    size_t len = r.len;
                    void *data = malloc(len ? len : 1);
                    if (!data) {
                        e = RS_NOMEM;
                        break;
                    }
                    e = read_put(s, addr, r.arg, r.batch, data, &len);
                    if (!e)
                        e = do_put(b, r.arg, data, len);
                    free(data);
                    if (e)
                        break;
                    rs_token t = {.addr = addr};
                    memcpy(t.store, s->uuid, 16);
                    e = do_expect(b, r.arg, &t);
                    if (e)
                        break;
                    if (b->count == s->max_changes) {
                        e = commit(b, NULL, true);
                        finish(b);
                        b = NULL;
                        if (e)
                            break;
                    }
                }
            }
        }
        off += (uint32_t)bytes;
    }
    if (b) {
        if (!e)
            e = commit(b, NULL, true);
        finish(b);
    }
    close(fd);
    return e;
}

static rs_result compact(rs_store *s, uint32_t *retired) {
    if (s->failed)
        return RS_IO;
    if (retired)
        *retired = 0;
    for (uint32_t i = 1; i < s->seg; i++) {
        if (!s->ends[i - 1] || pinned(s, i))
            continue;
        uint64_t live;
        rs_result e = walk_source(s, i, false, &live);
        if (e)
            return e;
        /* Avoid repeatedly moving full segments for a few bytes of metadata. */
        if (live && live * 2 > s->ends[i - 1] - SEG_HEADER)
            continue;
        if (i >= s->cut >> 32) {
            e = checkpoint(s, 0);
            if (e)
                return e;
        }
        if (live) {
            e = walk_source(s, i, true, &live);
            if (e)
                return e;
        }
        e = checkpoint(s, i);
        if (!e && retired)
            *retired = i;
        return e;
    }
    return RS_NOT_FOUND;
}
rs_result rs_compact(rs_store *s, uint32_t *retired) {
    LOCKED(s, compact(s, retired));
}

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
    bool relocation;
};

static void *writer_main(void *);
static void *maintenance_main(void *);

rs_options rs_defaults(void) {
    return (rs_options){.memory_limit = 256ull << 20,
                        .queue_bytes = RIDSTORE_MAX_RECORD_SIZE > (16ull << 20)
                                           ? RIDSTORE_MAX_RECORD_SIZE
                                           : (16ull << 20),
                        .buffer_bytes = 256u << 10,
                        .reserve_bytes = 16ull << 20,
                        .flush_ms = 5,
                        .maintenance_ms = 2000,
                        .queue_depth = 128};
}
static void release(rs_store *s) {
    if (s->fd >= 0)
        close(s->fd);
    if (s->dir >= 0)
        close(s->dir);
    if (s->snap >= 0)
        close(s->snap);
    pthread_mutex_destroy(&s->maintenance);
    pthread_cond_destroy(&s->ready);
    pthread_cond_destroy(&s->space);
    pthread_cond_destroy(&s->tick);
    pthread_cond_destroy(&s->thaw);
    pthread_mutex_destroy(&s->queue);
    pthread_rwlock_destroy(&s->lock);
    while (s->pool) {
        rs_batch *b = s->pool;
        s->pool = b->next;
        rs_free(b->items);
        rs_free(b);
    }
    rs_free(s->commit_buf);
    rs_free(s->buffer);
    rs_free(s->frozen);
    rs_free(s->first);
    rs_free(s->ends);
    rs_free(s->map);
    free(s);
}

static rs_result start(const char *path, rs_store **out, bool create, bool verify,
                       const rs_options *o) {
    if (!path || !out)
        return RS_INVALID;
    *out = NULL;
    rs_options options = o ? *o : rs_defaults();
    if (!options.queue_depth || !options.flush_ms || !options.buffer_bytes ||
        !options.queue_bytes || !options.memory_limit)
        return RS_INVALID;
    rs_store *s = calloc(1, sizeof *s);
    if (!s)
        return RS_NOMEM;
    s->fd = s->dir = s->snap = -1;
    s->verify = verify;
    atomic_init(&s->memory, 0);
    s->options = options;
    s->memory_limit = options.memory_limit;
    s->reserve = options.reserve_bytes;
    if (pthread_rwlock_init(&s->lock, NULL)) {
        free(s);
        return RS_IO;
    }
    if (pthread_mutex_init(&s->queue, NULL)) {
        pthread_rwlock_destroy(&s->lock);
        free(s);
        return RS_IO;
    }
    if (pthread_mutex_init(&s->maintenance, NULL)) {
        pthread_mutex_destroy(&s->queue);
        pthread_rwlock_destroy(&s->lock);
        free(s);
        return RS_IO;
    }
    pthread_cond_t *conds[] = {&s->ready, &s->space, &s->tick, &s->thaw};
    for (size_t i = 0; i < sizeof conds / sizeof *conds; i++) {
        if (pthread_cond_init(conds[i], NULL)) {
            while (i)
                pthread_cond_destroy(conds[--i]);
            pthread_mutex_destroy(&s->maintenance);
            pthread_mutex_destroy(&s->queue);
            pthread_rwlock_destroy(&s->lock);
            free(s);
            return RS_IO;
        }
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
    if (!e && !verify) {
        size_t n = span(PUT, s->max_value), m = span(COMMIT, 16 * s->max_changes);
        s->buffer_size = n > m ? n : m;
        if (options.buffer_bytes > s->buffer_size)
            s->buffer_size = options.buffer_bytes;
        s->buffer = rs_alloc(s, 1, s->buffer_size);
        s->commit_buf = rs_alloc(s, 16, s->max_changes);
        if (!s->buffer || !s->commit_buf)
            e = RS_NOMEM;
        if (!e && s->used > s->delta_limit) {
            pthread_rwlock_wrlock(&s->lock);
            e = checkpoint(s, 0);
            pthread_rwlock_unlock(&s->lock);
        }
        if (!e && pthread_create(&s->writer, NULL, writer_main, s))
            e = RS_IO;
        else if (!e && options.maintenance_ms &&
                 pthread_create(&s->maintainer, NULL, maintenance_main, s)) {
            pthread_mutex_lock(&s->queue);
            s->stop_writer = true;
            pthread_cond_signal(&s->ready);
            pthread_mutex_unlock(&s->queue);
            pthread_join(s->writer, NULL);
            e = RS_IO;
        }
    }
    if (e)
        release(s);
    else
        *out = s;
    return e;
}
rs_result rs_create(const char *path, rs_store **out) {
    return start(path, out, true, false, NULL);
}
rs_result rs_open(const char *path, rs_store **out) {
    return start(path, out, false, false, NULL);
}
rs_result rs_close(rs_store *s) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance);
    if (s->batches) {
        pthread_mutex_unlock(&s->maintenance);
        return RS_BUSY;
    }
    pthread_mutex_lock(&s->queue);
    s->stop_maintenance = true;
    pthread_cond_signal(&s->tick);
    pthread_mutex_unlock(&s->queue);
    pthread_mutex_unlock(&s->maintenance);
    if (s->options.maintenance_ms)
        pthread_join(s->maintainer, NULL);
    pthread_mutex_lock(&s->queue);
    s->stop_writer = true;
    pthread_cond_signal(&s->ready);
    pthread_mutex_unlock(&s->queue);
    pthread_join(s->writer, NULL);
    rs_result e = s->failed ? RS_IO : drain(s, true);
    release(s);
    return e;
}
rs_result rs_create_ex(const char *p, const rs_options *o, rs_store **out) {
    return start(p, out, true, false, o);
}
rs_result rs_open_ex(const char *p, const rs_options *o, rs_store **out) {
    return start(p, out, false, false, o);
}

/* Linear probing, zero key denotes an unused slot. Deleted keys keep their slot. */
static entry *find(entry *map, size_t slots, uint64_t id) {
    size_t i = (id * UINT64_C(11400714819323198485)) & (slots - 1);
    while (map[i].id && map[i].id != id)
        i = (i + 1) & (slots - 1);
    return map + i;
}
static rs_result resolve(rs_store *s, uint64_t id, uint64_t *out) {
    if (s->failed)
        return RS_IO;
    entry *v = s->slots ? find(s->map, s->slots, id) : NULL;
    if ((!v || !v->id) && s->frozen_slots)
        v = find(s->frozen, s->frozen_slots, id);
    if (v && v->id) {
        *out = v->addr;
        return RS_OK;
    }
    return snapshot_lookup(s, id, out);
}
static uint64_t lookup(rs_store *s, uint64_t id) {
    uint64_t a = 0;
    rs_result e = resolve(s, id, &a);
    if (e) {
        s->failed = true;
        s->fault = e;
    }
    return a;
}
static rs_result prepare(rs_store *s, size_t extra) {
    if (extra > s->delta_limit)
        return RS_LIMIT;
    if (s->recovering && s->used + extra > 2ull * s->delta_limit)
        return RS_CORRUPT;
    if (!s->recovering && s->used > s->delta_limit - extra) {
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
    entry *map = rs_alloc(s, cap, sizeof *map);
    if (!map)
        return RS_NOMEM;
    for (size_t i = 0; i < s->slots; i++) {
        entry v = s->map[i];
        if (v.id)
            *find(map, cap, v.id) = v;
    }
    rs_free(s->map);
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

rs_result rs_get(rs_store *s, uint64_t id, void *buf, size_t *len, rs_token *t) {
    if (!s || !id || !len || (!buf && *len))
        return RS_INVALID;
    pthread_rwlock_rdlock(&s->lock);
    if (s->failed) {
        pthread_rwlock_unlock(&s->lock);
        return RS_IO;
    }
    uint64_t a = 0;
    rs_result e = resolve(s, id, &a);
    if (e || !a) {
        pthread_rwlock_unlock(&s->lock);
        return e ? e : RS_NOT_FOUND;
    }
    e = pinned_get(s, a, id, buf, len);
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
    rs_batch *b = s->pool;
    if (b)
        s->pool = b->next;
    else
        b = rs_alloc(s, 1, sizeof *b);
    if (!b)
        return RS_NOMEM;
    rs_result e = issue(s, true, &b->id);
    if (e) {
        rs_free(b->items);
        rs_free(b);
        return e;
    }
    b->count = 0;
    b->relocation = false;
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
        mutation *p = rs_grow(b->s, b->items, n * sizeof *p);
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
        uint64_t pages = s->pages + (s->used + s->frozen_used + s->max_changes + 254) / 255;
        rs_result admission = rs_space(s, b->relocation,
                                       span(PUT, (uint32_t)len) + s->buffered + 4096ull * pages +
                                           4ull * s->seg + 8192 + 16ull * s->max_changes);
        if (admission)
            return admission;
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
    if (b->capacity > 64) {
        rs_free(b->items);
        b->items = NULL;
        b->capacity = 0;
    }
    b->next = b->s->pool;
    b->s->pool = b;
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
    uint8_t *p = s->commit_buf;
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
    return e;
}

typedef enum { BEGIN, ALLOCATE, WRITE, DELETE_ID, EXPECT, CANCEL, SUBMIT } operation;
typedef struct request {
    operation op;
    rs_batch *b;
    rs_batch **out;
    uint64_t id, *result;
    const void *data;
    size_t len;
    rs_result rc;
    bool done;
    pthread_cond_t ready;
    struct request *next;
} request;

static rs_result execute(rs_store *s, request *j) {
    switch (j->op) {
    case BEGIN:
        return do_begin(s, j->out);
    case ALLOCATE:
        return do_allocate(j->b, j->result);
    case WRITE:
        return do_put(j->b, j->id, j->data, j->len);
    case DELETE_ID:
        return do_delete(j->b, j->id);
    case EXPECT:
        return do_expect(j->b, j->id, j->data);
    case CANCEL:
        return do_abort(j->b);
    default:
        return RS_INVALID;
    }
}

static void run_group(rs_store *s, request *list, size_t budget) {
    rs_result prior = s->failed ? RS_IO : RS_OK;
    if (!prior && budget > s->delta_limit - s->used) {
        wait_for_snapshot(s);
        if (s->failed)
            prior = RS_IO;
        else if (budget > s->delta_limit - s->used)
            prior = checkpoint(s, 0);
    }
    bool wrote = false;
    for (request *j = list; j; j = j->next) {
        uint64_t seq = 0;
        j->rc = prior ? prior : commit(j->b, &seq, false);
        if (!j->rc) {
            j->id = seq;
            wrote = true;
        }
        finish(j->b);
    }
    if (!wrote)
        return;
    rs_test_point("before-commit-sync");
    if (drain(s, true)) {
        for (request *j = list; j; j = j->next)
            if (!j->rc)
                j->rc = RS_UNKNOWN;
    } else {
        rs_test_point("after-commit-sync");
        s->sync_groups++;
        for (request *j = list; j; j = j->next)
            if (!j->rc && j->result)
                *j->result = j->id;
    }
}

struct timespec after_ms(uint32_t ms) {
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    t.tv_sec += ms / 1000;
    t.tv_nsec += (ms % 1000) * 1000000L;
    if (t.tv_nsec >= 1000000000L) {
        t.tv_nsec -= 1000000000L;
        t.tv_sec++;
    }
    return t;
}

static bool expired(struct timespec end) {
    struct timespec t = after_ms(0);
    return t.tv_sec > end.tv_sec || (t.tv_sec == end.tv_sec && t.tv_nsec >= end.tv_nsec);
}

/* Borrowing lasts through the reply. Only the writer mutates batch contents.
 * Never take the state lock while holding the queue mutex. */
static void *writer_main(void *arg) {
    rs_store *s = arg;
    bool armed = false;
    struct timespec deadline = {0};
    for (;;) {
        pthread_mutex_lock(&s->queue);
        while (!s->head && !s->stop_writer) {
            if (!armed)
                pthread_cond_wait(&s->ready, &s->queue);
            else if (pthread_cond_timedwait(&s->ready, &s->queue, &deadline) == ETIMEDOUT)
                break;
        }
        request *list = s->head;
        if (!list && s->stop_writer) {
            pthread_mutex_unlock(&s->queue);
            break;
        }
        size_t budget = 0;
        if (list) {
            request *last = list;
            if (list->op == SUBMIT) {
                budget = list->b->count;
                for (unsigned n = 1; n < 32 && last->next && last->next->op == SUBMIT; n++) {
                    if (budget + last->next->b->count > s->delta_limit)
                        break;
                    last = last->next;
                    budget += last->b->count;
                }
            }
            s->head = last->next;
            if (!s->head)
                s->tail = NULL;
            last->next = NULL;
            for (request *j = list; j; j = j->next) {
                s->queued--;
                s->queued_bytes -= j->len;
            }
            pthread_cond_broadcast(&s->space);
        }
        pthread_mutex_unlock(&s->queue);
        pthread_rwlock_wrlock(&s->lock);
        if (s->buffered && expired(s->deadline))
            drain(s, false);
        if (list) {
            if (list->op == SUBMIT)
                run_group(s, list, budget);
            else
                list->rc = execute(s, list);
        }
        armed = s->buffered && !s->failed;
        deadline = s->deadline;
        pthread_rwlock_unlock(&s->lock);
        pthread_mutex_lock(&s->queue);
        for (request *j = list; j; j = j->next) {
            j->done = true;
            pthread_cond_signal(&j->ready);
        }
        pthread_mutex_unlock(&s->queue);
    }
    return NULL;
}

static rs_result submit(rs_store *s, request j) {
    if (!s)
        return RS_INVALID;
    if (j.len > s->max_value || j.len > s->options.queue_bytes)
        return RS_LIMIT;
    if (pthread_cond_init(&j.ready, NULL)) {
        if (j.op == SUBMIT || j.op == CANCEL) {
            pthread_rwlock_wrlock(&s->lock);
            finish(j.b);
            pthread_rwlock_unlock(&s->lock);
        }
        return RS_IO;
    }
    pthread_mutex_lock(&s->queue);
    while (s->queued >= s->options.queue_depth ||
           s->queued_bytes > s->options.queue_bytes - j.len) {
        s->waits++;
        pthread_cond_wait(&s->space, &s->queue);
    }
    if (s->tail)
        s->tail->next = &j;
    else
        s->head = &j;
    s->tail = &j;
    s->queued++;
    s->queued_bytes += j.len;
    pthread_cond_signal(&s->ready);
    while (!j.done)
        pthread_cond_wait(&j.ready, &s->queue);
    pthread_mutex_unlock(&s->queue);
    pthread_cond_destroy(&j.ready);
    return j.rc;
}

rs_result rs_begin(rs_store *s, rs_batch **b) {
    return submit(s, (request){.op = BEGIN, .out = b});
}
rs_result rs_allocate(rs_batch *b, uint64_t *id) {
    return submit(b ? b->s : NULL, (request){.op = ALLOCATE, .b = b, .result = id});
}
rs_result rs_put(rs_batch *b, uint64_t id, const void *data, size_t n) {
    return submit(b ? b->s : NULL,
                  (request){.op = WRITE, .b = b, .id = id, .data = data, .len = n});
}
rs_result rs_delete(rs_batch *b, uint64_t id) {
    return submit(b ? b->s : NULL, (request){.op = DELETE_ID, .b = b, .id = id});
}
rs_result rs_expect(rs_batch *b, uint64_t id, const rs_token *t) {
    return submit(b ? b->s : NULL, (request){.op = EXPECT, .b = b, .id = id, .data = t});
}
rs_result rs_abort(rs_batch *b) {
    return submit(b ? b->s : NULL, (request){.op = CANCEL, .b = b});
}
rs_result rs_commit(rs_batch *b, uint64_t *seq) {
    return submit(b ? b->s : NULL, (request){.op = SUBMIT, .b = b, .result = seq});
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
    rs_result e = start(path, &s, false, true, NULL);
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
    st.frozen_entries = s->frozen_used;
    st.buffered_bytes = s->buffered;
    st.memory_bytes = atomic_load(&s->memory);
    st.buffer_writes = s->writes;
    st.checkpoints = s->checkpoints;
    st.reclaimed_segments = s->reclaimed;
    st.maintenance_error = s->maintenance_error;
    pthread_mutex_lock(&s->queue);
    st.queued_requests = s->queued;
    st.queued_bytes = s->queued_bytes;
    st.queue_waits = s->waits;
    pthread_mutex_unlock(&s->queue);
    for (int layer = 0; layer < 2; layer++) {
        size_t slots = layer ? s->slots : s->frozen_slots;
        entry *map = layer ? s->map : s->frozen;
        for (size_t i = 0; !e && i < slots; i++) {
            entry v = map[i];
            if (!v.id)
                continue;
            if (!layer && s->slots && find(s->map, s->slots, v.id)->id)
                continue;
            uint64_t old = 0;
            e = snapshot_lookup(s, v.id, &old);
            if (old && !v.addr)
                st.live_records--;
            if (!old && v.addr)
                st.live_records++;
        }
    }
    if (!e)
        *out = st;
    pthread_rwlock_unlock(&s->lock);
    return e;
}

rs_result rs_checkpoint(rs_store *s) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance);
    pthread_rwlock_wrlock(&s->lock);
    rs_result e = checkpoint(s, 0);
    pthread_rwlock_unlock(&s->lock);
    pthread_mutex_unlock(&s->maintenance);
    return e;
}

static rs_result relocate(rs_store *s, uint64_t rid, uint64_t addr, void *data, size_t len) {
    rs_batch *b;
    rs_result e = rs_begin(s, &b);
    if (e)
        return e;
    b->relocation = true;
    rs_token token = {.addr = addr};
    memcpy(token.store, s->uuid, 16);
    e = rs_put(b, rid, data, len);
    if (!e)
        e = rs_expect(b, rid, &token);
    if (!e)
        e = rs_commit(b, NULL);
    else {
        rs_result a = rs_abort(b);
        if (a)
            return a;
    }
    return (e == RS_CONFLICT || e == RS_NOT_FOUND) ? RS_OK : e;
}

/* The maintenance mutex serializes retirement; the file stays open while
 * the foreground writer continues to publish newer versions. */
static rs_result walk_source(rs_store *s, uint32_t seg, uint32_t end, bool copy, uint64_t *live) {
    char path[32];
    snprintf(path, sizeof path, "seg-%08x", seg);
    int fd = openat(s->dir, path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return RS_IO;
    *live = 0;
    rs_result e = RS_OK;
    uint64_t copy_cost = 0;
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
        size_t n = span(r.type, r.len);
        if (n > left || (r.type == PUT && r.len > s->max_value) ||
            (r.type == COMMIT && r.len / 16 > s->max_changes)) {
            e = RS_CORRUPT;
            break;
        }
        if (r.type == PUT) {
            pthread_rwlock_rdlock(&s->lock);
            uint64_t now = 0;
            e = resolve(s, r.arg, &now);
            pthread_rwlock_unlock(&s->lock);
            if (e)
                break;
            if (now == addr) {
                *live += n;
                copy_cost += n + span(COMMIT, 16);
                if (copy) {
                    void *data = rs_alloc(s, 1, r.len);
                    if (!data) {
                        e = RS_NOMEM;
                        break;
                    }
                    e = transfer(fd, data, r.len, off + HEADER, false);
                    if (!e && crc(data, r.len) != u32(h + 8))
                        e = RS_CORRUPT;
                    if (!e) {
                        rs_test_point("before-relocate");
                        e = relocate(s, r.arg, addr, data, r.len);
                    }
                    rs_free(data);
                    if (e)
                        break;
                }
            }
        }
        off += (uint32_t)n;
    }
    close(fd);
    /* Relocations currently emit one commit per live Put. Don't repeatedly
     * rewrite output segments whose copy cost leaves no reclaimable bytes. */
    if (!copy && copy_cost && copy_cost >= end - SEG_HEADER)
        *live = end;
    return e;
}

static rs_result compact(rs_store *s, uint32_t *retired) {
    if (retired)
        *retired = 0;
    pthread_rwlock_rdlock(&s->lock);
    uint32_t limit = s->seg;
    bool failed = s->failed;
    pthread_rwlock_unlock(&s->lock);
    if (failed)
        return RS_IO;
    for (uint32_t i = 1; i < limit; i++) {
        pthread_rwlock_rdlock(&s->lock);
        uint32_t end = s->ends[i - 1];
        bool skip = !end || pinned(s, i);
        pthread_rwlock_unlock(&s->lock);
        if (skip)
            continue;
        uint64_t live;
        rs_result e = walk_source(s, i, end, false, &live);
        if (e)
            return e;
        if (live && live * 2 > end - SEG_HEADER)
            continue;
        pthread_rwlock_wrlock(&s->lock);
        if (i >= s->cut >> 32)
            e = checkpoint(s, 0);
        pthread_rwlock_unlock(&s->lock);
        if (e)
            return e;
        if (live) {
            e = walk_source(s, i, end, true, &live);
            if (e)
                return e;
        }
        pthread_rwlock_wrlock(&s->lock);
        e = checkpoint(s, i);
        pthread_rwlock_unlock(&s->lock);
        if (!e && retired)
            *retired = i;
        return e;
    }
    return RS_NOT_FOUND;
}
rs_result rs_compact(rs_store *s, uint32_t *retired) {
    if (!s)
        return RS_INVALID;
    pthread_mutex_lock(&s->maintenance);
    rs_result e = compact(s, retired);
    pthread_mutex_unlock(&s->maintenance);
    return e;
}

static void *maintenance_main(void *arg) {
    rs_store *s = arg;
    pthread_mutex_lock(&s->queue);
    while (!s->stop_maintenance) {
        struct timespec until = after_ms(s->options.maintenance_ms);
        while (!s->stop_maintenance &&
               pthread_cond_timedwait(&s->tick, &s->queue, &until) != ETIMEDOUT) {
        }
        if (s->stop_maintenance)
            break;
        pthread_mutex_unlock(&s->queue);
        pthread_mutex_lock(&s->maintenance);
        pthread_rwlock_wrlock(&s->lock);
        rs_result e = RS_OK;
        if (s->failed)
            e = RS_IO;
        else if (s->used && (s->used * 4 >= s->delta_limit * 3ull || s->seg > (s->cut >> 32)))
            e = checkpoint(s, 0);
        bool gc = s->seg > 1;
        pthread_rwlock_unlock(&s->lock);
        if (!e && gc)
            e = compact(s, NULL);
        pthread_rwlock_wrlock(&s->lock);
        s->maintenance_error = e == RS_NOT_FOUND ? RS_OK : e;
        pthread_rwlock_unlock(&s->lock);
        pthread_mutex_unlock(&s->maintenance);
        pthread_mutex_lock(&s->queue);
    }
    pthread_mutex_unlock(&s->queue);
    return NULL;
}

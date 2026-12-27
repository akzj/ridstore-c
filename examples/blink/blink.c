#include "blink.h"
#include <stdbool.h>
#include <string.h>

enum { ROOT = 1, CAP = 15, LEVELS = 24, HEADER = 32, PAIR = 16, RETRIES = 128 };
typedef struct {
    uint64_t key, ref; /* leaf value or child RID at this inclusive lower bound */
} item;
typedef struct {
    uint64_t id, low, high, right; /* right == 0 means unbounded above */
    unsigned level, n;
    item items[CAP + 1]; /* one transient overflow slot */
    rs_token token;
} page;
typedef struct {
    page nodes[LEVELS];
    unsigned depth;
    bool moved;
} path;

#ifdef BLINK_TEST
void blink_test_point(const char *event, unsigned level);
void blink_test_staged(rs_store *s, rs_batch *b);
#define POINT(event, level) blink_test_point(event, level)
#else
#define POINT(event, level) ((void)0)
#endif

static uint64_t load64(const uint8_t *p) {
    uint64_t v = 0;
    for (unsigned i = 0; i < 8; i++)
        v |= (uint64_t)p[i] << (8 * i);
    return v;
}
static void store64(uint8_t *p, uint64_t v) {
    for (unsigned i = 0; i < 8; i++)
        p[i] = (uint8_t)(v >> (8 * i));
}

static rs_result read_page(rs_store *s, uint64_t id, page *p) {
    uint8_t buf[HEADER + CAP * PAIR];
    size_t n = sizeof buf;
    rs_result e = rs_get(s, id, buf, &n, &p->token);
    if (e)
        return e == RS_SMALL || e == RS_NOT_FOUND ? RS_CORRUPT : e;
    if (n < HEADER || memcmp(buf, "BLK1", 4) || buf[6] || buf[7])
        return RS_CORRUPT;
    p->id = id;
    p->level = buf[4];
    p->n = buf[5];
    p->low = load64(buf + 8);
    p->high = load64(buf + 16);
    p->right = load64(buf + 24);
    if (p->level >= LEVELS || (p->level && p->n < 2) || n != HEADER + p->n * PAIR ||
        (p->right ? p->high <= p->low : p->high != 0) ||
        (id == ROOT && (p->low || p->right)))
        return RS_CORRUPT;
    for (unsigned i = 0; i < p->n; i++) {
        const uint8_t *q = buf + HEADER + i * PAIR;
        item v = {load64(q), load64(q + 8)};
        if (v.key < p->low || (p->right && v.key >= p->high) ||
            (i && v.key <= p->items[i - 1].key) ||
            (p->level && (!v.ref || (!i && v.key != p->low))))
            return RS_CORRUPT;
        p->items[i] = v;
    }
    return RS_OK;
}

static rs_result write_page(rs_batch *b, const page *p, bool fresh) {
    uint8_t buf[HEADER + CAP * PAIR] = {'B', 'L', 'K', '1'};
    if (p->n > CAP)
        return RS_LIMIT;
    rs_result e = rs_expect(b, p->id, fresh ? NULL : &p->token);
    if (e)
        return e;
    buf[4] = p->level;
    buf[5] = p->n;
    store64(buf + 8, p->low);
    store64(buf + 16, p->high);
    store64(buf + 24, p->right);
    for (unsigned i = 0; i < p->n; i++) {
        uint8_t *q = buf + HEADER + i * PAIR;
        store64(q, p->items[i].key);
        store64(q + 8, p->items[i].ref);
    }
    return rs_put(b, p->id, buf, HEADER + p->n * PAIR);
}

static rs_result finish(rs_batch *b, rs_result e) {
    if (!e)
        return rs_commit(b, NULL);
    rs_result aborted = rs_abort(b);
    return aborted ? aborted : e;
}

rs_result blink_init(rs_store *s) {
    rs_batch *b;
    rs_result e = rs_begin(s, &b);
    if (e)
        return e;
    page root = {0};
    e = rs_allocate(b, &root.id);
    if (!e)
        e = root.id == ROOT ? write_page(b, &root, true) : RS_INVALID;
    return finish(b, e);
}

static unsigned lower(const page *p, uint64_t key) {
    unsigned i = 0;
    while (i < p->n && p->items[i].key < key)
        i++;
    return i;
}

/* Splits preserve the left RID and its lower fence. No merge removes a
 * page. A stale descent can therefore only land too far to the left. */
static rs_result next_page(rs_store *s, page *p) {
    uint64_t low = p->high;
    unsigned level = p->level;
    rs_result e = read_page(s, p->right, p);
    if (e)
        return e;
    return p->level == level && p->low == low ? RS_OK : RS_CORRUPT;
}
static rs_result descend(rs_store *s, uint64_t key, path *route) {
    route->depth = 1;
    route->moved = false;
    page *p = route->nodes;
    rs_result e = read_page(s, ROOT, p);
    while (!e) {
        if (p->right && key >= p->high) {
            route->moved = true;
            POINT("right", p->level);
            e = next_page(s, p);
            continue;
        }
        if (!p->level)
            return RS_OK;
        unsigned i = lower(p, key);
        if (i == p->n || p->items[i].key > key)
            i--;
        item child = p->items[i];
        POINT("down", p->level);
        e = read_page(s, child.ref, p + 1);
        if (!e && (p[1].level + 1 != p->level || p[1].low != child.key))
            return RS_CORRUPT;
        p++;
        route->depth++;
    }
    return e;
}

rs_result blink_get(rs_store *s, uint64_t key, uint64_t *value) {
    if (!value)
        return RS_INVALID;
    path route;
    rs_result e = descend(s, key, &route);
    if (e)
        return e;
    page *p = &route.nodes[route.depth - 1];
    unsigned i = lower(p, key);
    if (i == p->n || p->items[i].key != key)
        return RS_NOT_FOUND;
    *value = p->items[i].ref;
    return RS_OK;
}

static void insert(page *p, unsigned i, item v) {
    memmove(p->items + i + 1, p->items + i, (p->n - i) * sizeof v);
    p->items[i] = v;
    p->n++;
}

/* Publish both siblings and all affected separators in a single batch.
 * Splitting the root copies the left half too, keeping RID 1 as the root. */
static rs_result stage(rs_batch *b, path *route) {
    page *p = &route->nodes[route->depth - 1];
    while (p->n > CAP) {
        bool root = p == route->nodes;
        if (root && p->level + 1 == LEVELS)
            return RS_LIMIT;
        unsigned mid = p->n / 2;
        page r = {.level = p->level, .low = p->items[mid].key, .high = p->high,
                  .right = p->right, .n = p->n - mid};
        memcpy(r.items, p->items + mid, r.n * sizeof(item));
        rs_result e = rs_allocate(b, &r.id);
        if (e)
            return e;
        p->n = mid;
        p->high = r.low;
        p->right = r.id;
        page new_root = {.id = ROOT, .level = p->level + 1, .n = 2, .token = p->token};
        if (root && (e = rs_allocate(b, &p->id)))
            return e;
        if ((e = write_page(b, &r, true)) || (e = write_page(b, p, root)))
            return e;
        item separator = {r.low, r.id};
        if (root) {
            new_root.items[0] = (item){0, p->id};
            new_root.items[1] = separator;
            return write_page(b, &new_root, false);
        }
        p--;
        insert(p, lower(p, r.low), separator);
    }
    return write_page(b, p, false);
}

enum operation { PUT, INC, DELETE_KEY };
static rs_result change(rs_store *s, uint64_t key, uint64_t value, enum operation op) {
    for (unsigned attempt = 0; attempt < RETRIES; attempt++) {
        path route;
        rs_result e = descend(s, key, &route);
        if (e)
            return e;
        page *p = &route.nodes[route.depth - 1];
        unsigned i = lower(p, key);
        bool found = i < p->n && p->items[i].key == key;
        if (!found && op != PUT)
            return RS_NOT_FOUND;
        if (op == DELETE_KEY) {
            p->n--;
            memmove(p->items + i, p->items + i + 1, (p->n - i) * sizeof(item));
        } else if (op == INC) {
            if (p->items[i].ref == UINT64_MAX)
                return RS_LIMIT;
            p->items[i].ref++;
        } else if (found) {
            p->items[i].ref = value;
        } else {
            /* A lateral move suffices for leaf updates. Refresh the path
             * before trying to propagate a separator to a stale parent. */
            if (route.moved && p->n == CAP)
                continue;
            insert(p, i, (item){key, value});
        }
        POINT("prepared", 0);
        rs_batch *b;
        e = rs_begin(s, &b);
        if (e)
            return e;
        e = stage(b, &route);
#ifdef BLINK_TEST
        if (!e)
            blink_test_staged(s, b);
#endif
        e = finish(b, e);
        if (e != RS_CONFLICT)
            return e;
        POINT("conflict", 0);
    }
    return RS_CONFLICT;
}
rs_result blink_put(rs_store *s, uint64_t key, uint64_t value) {
    return change(s, key, value, PUT);
}
rs_result blink_inc(rs_store *s, uint64_t key) {
    return change(s, key, 0, INC);
}
rs_result blink_delete(rs_store *s, uint64_t key) {
    return change(s, key, 0, DELETE_KEY);
}

rs_result blink_scan(rs_store *s, uint64_t lo, uint64_t hi, blink_visit visit, void *ctx) {
    if (lo > hi || !visit)
        return RS_INVALID;
    path route;
    rs_result e = descend(s, lo, &route);
    if (e)
        return e;
    page *p = &route.nodes[route.depth - 1];
    for (;;) {
        for (unsigned i = lower(p, lo); i < p->n; i++) {
            if (p->items[i].key > hi)
                return RS_OK;
            e = visit(ctx, p->items[i].key, p->items[i].ref);
            if (e)
                return e;
        }
        if (!p->right)
            return RS_OK;
        e = next_page(s, p);
        if (e)
            return e;
    }
}

/* With writers quiesced, parent ranges must partition each level exactly.
 * Visiting children in order also lets us check sibling links across parents
 * in O(height) space. Different subtrees have disjoint ranges, so the same
 * page cannot satisfy two visits at one level. */
typedef struct {
    blink_stats stats;
    uint64_t next[LEVELS];
} audit;

static rs_result check_page(rs_store *s, audit *a, const page *p) {
    if (a->next[p->level] != p->id && p->low != 0)
        return RS_CORRUPT;
    a->next[p->level] = p->right;
    a->stats.pages++;
    if (!p->level) {
        a->stats.keys += p->n;
        return RS_OK;
    }
    for (unsigned i = 0; i < p->n; i++) {
        page child;
        rs_result e = read_page(s, p->items[i].ref, &child);
        if (e)
            return e;
        uint64_t high = i + 1 < p->n ? p->items[i + 1].key : p->high;
        if (child.level + 1 != p->level || child.low != p->items[i].key || child.high != high)
            return RS_CORRUPT;
        e = check_page(s, a, &child);
        if (e)
            return e;
    }
    return RS_OK;
}

rs_result blink_check(rs_store *s, blink_stats *out) {
    if (!s || !out)
        return RS_INVALID;
    page root;
    rs_result e = read_page(s, ROOT, &root);
    if (e)
        return e;
    audit a = {0};
    a.stats.height = root.level + 1;
    e = check_page(s, &a, &root);
    if (e)
        return e;
    for (unsigned level = 0; level < a.stats.height; level++)
        if (a.next[level])
            return RS_CORRUPT;
    uint64_t live;
    e = rs_count_live(s, &live);
    if (e)
        return e;
    if (live != a.stats.pages)
        return RS_CORRUPT;
    *out = a.stats;
    return RS_OK;
}

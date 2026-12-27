#include "transaction/commit.h"
#include "base/budget.h"
#include "transaction/history.h"
#include "storage/log.h"
#include "storage/index.h"
#include "storage/segment.h"
#include <stdlib.h>

enum { CHANGE_BYTES = 16 };
rs_result rsi_commit_init(rs_store *s) {
    s->commits.commit_buf = rsi_alloc(&s->budget, CHANGE_BYTES, s->format.max_changes);
    return s->commits.commit_buf ? RS_OK : RS_NOMEM;
}
void rsi_commit_destroy(rs_store *s) {
    rsi_free(s->commits.commit_buf);
}
bool rsi_commit_pending(const rs_store *s, uint64_t id) {
    for (unsigned i = 0; i < s->commits.staged; i++)
        if (s->commits.staged_ids[i] == id)
            return true;
    return false;
}
bool rsi_commit_fits(const rs_store *s, size_t count) {
    size_t total = count + s->commits.ends[s->commits.staged] / CHANGE_BYTES;
    return s->commits.staged < COMMIT_GROUP_LIMIT && total <= s->format.max_changes &&
           total <= s->format.delta_limit - s->index.active.used;
}
static rs_result lookup_condition(rs_store *s, uint64_t id, uint64_t *addr) {
    rs_test_point("commit-lookup");
    /* Only the Writer sees pending commits. Newer runs shadow older ones,
     * including tombstones. Each run is already sorted for recovery. */
    for (unsigned i = s->commits.staged; i; i--) {
        uint32_t lo = s->commits.ends[i - 1] / CHANGE_BYTES, hi = s->commits.ends[i] / CHANGE_BYTES;
        while (lo < hi) {
            uint32_t mid = lo + (hi - lo) / 2;
            const uint8_t *p = s->commits.commit_buf + CHANGE_BYTES * mid;
            uint64_t key = rsi_u64(p);
            if (key == id) {
                *addr = rsi_u64(p + 8);
                return RS_OK;
            }
            if (key < id)
                lo = mid + 1;
            else
                hi = mid;
        }
    }
    rs_result e = rsi_index_writer_locked(s, id, addr);
    if (e)
        rsi_fail(s, e);
    return e;
}
static int compare(const void *a, const void *b) {
    uint64_t x = ((const entry *)a)->id, y = ((const entry *)b)->id;
    return (x > y) - (x < y);
}

static void sort_mutations(mutation *items, size_t count) {
    /* Allocated ranges already arrive in RID order. Reuse the sorted prefix
     * for small batches and bound quadratic work on reverse-ordered input. */
    size_t i = 1;
    while (i < count && items[i - 1].change.id <= items[i].change.id)
        i++;
    if (i >= count)
        return;
    rs_test_point("commit-sort");
    if (count > 128) {
        qsort(items, count, sizeof *items, compare);
        return;
    }
    for (; i < count; i++) {
        mutation value = items[i];
        size_t j = i;
        while (j && items[j - 1].change.id > value.change.id) {
            items[j] = items[j - 1];
            j--;
        }
        items[j] = value;
    }
}

rs_result rsi_commit_stage(rs_store *s, const commit_input *b, uint64_t *seq) {
    if (rsi_failed(s))
        return RS_IO;
    if (UINT64_MAX - s->index.seq <= s->commits.staged)
        return RS_LIMIT;
    /* Only guards observe the Writer's virtual state. An unconditional
     * change replaces any previous value, including a tombstone. */
    if (b->relocation) {
        if (b->checks != b->count)
            return RS_INVALID;
        if (b->checks > 1)
            qsort(b->conditions, b->checks, sizeof(entry), compare);
    } else {
        for (size_t i = 0; i < b->checks; i++) {
            uint64_t current;
            rs_result e = lookup_condition(s, b->conditions[i].id, &current);
            if (e)
                return e;
            if (current != b->conditions[i].addr)
                return RS_CONFLICT;
        }
    }
    sort_mutations(b->items, b->count);
    uint32_t offset = s->commits.ends[s->commits.staged];
    /* Only ends[staged] exposes encoded bytes. A rejected prefix is scratch
     * and never transfers any Put references out of the batch. */
    uint8_t *p = s->commits.commit_buf + offset;
    uint32_t n = 0;
    for (size_t i = 0; i < b->count; i++) {
        mutation *m = b->items + i;
        if (!m->changed)
            continue;
        if (b->relocation) {
            const entry *cond = b->conditions + i;
            if (cond->id != m->change.id || !cond->addr || !m->change.addr)
                return RS_INVALID;
            uint64_t current;
            rs_result e = lookup_condition(s, cond->id, &current);
            if (e)
                return e;
            if (current != cond->addr) {
                m->changed = false;
                continue;
            }
        }
        rsi_set64(p + n, m->change.id);
        rsi_set64(p + n + 8, m->change.addr);
        n += CHANGE_BYTES;
    }
    if (!n)
        return b->relocation ? RS_CONFLICT : RS_INVALID;
    rs_result e = rsi_index_reserve(s, (offset + n) / CHANGE_BYTES);
    if (e)
        return e;
    uint64_t next = s->index.seq + s->commits.staged + 1;
    e = rsi_append(s, (record){COMMIT, n, b->id, next}, (record_payload){.bytes = p}, false, NULL);
    if (!e) {
        /* Transfer pins to the encoded group until publication or failed sync.
         * Skipped relocation copies remain owned by the batch. */
        for (size_t i = 0; i < b->count; i++)
            if (b->items[i].changed)
                b->items[i].change.addr = 0;
        s->commits.staged_ids[s->commits.staged] = b->id;
        s->commits.ends[++s->commits.staged] = offset + n;
        *seq = next;
    }
    return e;
}

static void release_prefix(rs_store *s, unsigned count) {
    commit_state *c = &s->commits;
    uint32_t cut = c->ends[count], tail = c->ends[c->staged] - cut;
    for (uint32_t pos = 0; pos < cut; pos += CHANGE_BYTES)
        rsi_pending_release(&s->segments, rsi_u64(c->commit_buf + pos + 8));
    c->staged -= count;
    if (!c->staged)
        return;
    memmove(c->commit_buf, c->commit_buf + cut, tail);
    memmove(c->staged_ids, c->staged_ids + count, c->staged * sizeof *c->staged_ids);
    for (unsigned i = 0; i <= c->staged; i++)
        c->ends[i] = c->ends[i + count] - cut;
}

void rsi_commit_publish(rs_store *s, unsigned count) {
    for (unsigned i = 0; i < count; i++) {
        uint32_t start = s->commits.ends[i];
        rsi_mapping_apply(&s->index, s->commits.commit_buf + start, s->commits.ends[i + 1] - start);
        rsi_remember(s, s->commits.staged_ids[i], s->index.seq);
    }
    release_prefix(s, count);
}
void rsi_commit_release(rs_store *s) {
    release_prefix(s, s->commits.staged);
}

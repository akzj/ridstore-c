#include "storage/index.h"
#include "storage/log.h"
#include "storage/segment.h"

static rs_result lookup_locked(rs_store *s, uint64_t id, uint64_t *out, bool writer) {
    if (rsi_failed(s))
        return RS_IO;
    if (rsi_mapping_overlay(&s->index, id, out))
        return RS_OK;
    if (id > s->index.base.reserved_rid) {
        *out = 0;
        return RS_OK;
    }

    if (writer) {
        /* io_active prevents new cuts. Only an existing builder can
         * replace the root. Its frozen delta already missed this RID.
         * No other thread can publish a logical change during lookup. */
        bool building = s->maintenance.building;
        rsi_writer_io_begin(s);
        if (building)
            pthread_rwlock_rdlock(&s->root);
        rs_result e = rsi_backend_lookup(&s->index.base, id, out);
        if (building)
            pthread_rwlock_unlock(&s->root);
        rs_test_point("mapping-wait");
        rsi_writer_io_end(s);
        return rsi_failed(s) ? RS_IO : e;
    }

    /* A checkpoint may replace the root before we acquire it. Always
     * query the root we actually locked, then recheck both delta tables
     * while the root is still pinned. No generation retry is needed. */
    pthread_rwlock_unlock(&s->lock);
    rs_test_point("before-root-read");
    pthread_rwlock_rdlock(&s->root);
    rs_result e = rsi_backend_lookup(&s->index.base, id, out);
    pthread_rwlock_rdlock(&s->lock);
    pthread_rwlock_unlock(&s->root);
    if (rsi_failed(s))
        return RS_IO;
    if (!e)
        rsi_mapping_overlay(&s->index, id, out);
    return e;
}

rs_result rsi_index_read_locked(rs_store *s, uint64_t id, uint64_t *out) {
    return lookup_locked(s, id, out, false);
}
rs_result rsi_index_writer_locked(rs_store *s, uint64_t id, uint64_t *out) {
    return lookup_locked(s, id, out, true);
}

typedef struct {
    rs_store *store;
    segment_entry *last;
} address_check;
static rs_result check_address(void *ctx, uint64_t id, uint64_t addr) {
    (void)id;
    address_check *c = ctx;
    uint32_t seg = addr >> 32, off = (uint32_t)addr;
    if (!c->last || c->last->id != seg)
        c->last = rsi_segment_find(&c->store->segments, seg);
    if (!seg || !c->last || off < SEG_HEADER || off % 8 ||
        (seg < c->store->log.seg && off >= c->last->end))
        return RS_CORRUPT;
    return RS_OK;
}
static rs_result verify_address(void *ctx, uint64_t id, uint64_t addr) {
    return rsi_log_verify_put(ctx, addr, id, 0);
}
rs_result rsi_index_open(rs_store *s) {
    address_check c = {.store = s};
    return rsi_backend_open(&s->index, check_address, &c);
}
rs_result rsi_index_verify(rs_store *s) {
    return rsi_backend_walk(&s->index, verify_address, s);
}

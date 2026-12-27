#include "engine/relocation.h"
#include "engine/channel.h"
#include "transaction/batch.h"
#include "base/budget.h"

static rs_result rsi_relocation_begin(rs_store *s, rs_batch **out) {
    return rsi_channel_call(s, (request){.op = BEGIN_RELOCATION}, NULL, out, NULL);
}
static rs_result rsi_relocation_put(rs_batch *b, uint64_t id, uint64_t old, const void *data,
                                    uint32_t n) {
    relocation_input input = {old, data, n};
    return rsi_channel_call(rsi_batch_store(b),
                            (request){.op = MOVE, .batch = b, .id = id, .move = &input},
                            NULL, NULL, NULL);
}
static uint32_t group_limit(const rs_store *s) {
    enum { RELOCATION_LIMIT = 64 };
    return s->format.max_changes < RELOCATION_LIMIT ? s->format.max_changes : RELOCATION_LIMIT;
}

static rs_result finish_moves(rs_batch **pending, rs_result status) {
    rs_batch *b = *pending;
    *pending = NULL;
    if (!b)
        return status;
    if (status || !rsi_batch_size(b)) {
        rs_result e = rsi_channel_call(rsi_batch_store(b), (request){.op = CANCEL, .batch = b},
                                       NULL, NULL, NULL);
        /* A denied Abort marker must not disguise a source read error. */
        if (status && e == RS_NO_SPACE)
            return status;
        return e ? e : status;
    }
    rs_test_point("before-relocation-commit");
    rs_result e =
        rsi_channel_call(rsi_batch_store(b), (request){.op = SUBMIT, .batch = b}, NULL, NULL, NULL);
    if (e == RS_OK)
        rs_test_point("after-relocation-commit");
    return e == RS_CONFLICT ? RS_OK : e;
}

static rs_result relocate(rs_store *s, rs_batch **pending, uint32_t limit, uint64_t rid,
                          uint64_t addr, const void *data, uint32_t len) {
    if (!*pending) {
        rs_result e = rsi_relocation_begin(s, pending);
        if (e)
            return e;
    }
    rs_result e = rsi_relocation_put(*pending, rid, addr, data, len);
    if (!e)
        rs_test_point("relocation-staged");
    if (!e && rsi_batch_size(*pending) == limit)
        return finish_moves(pending, RS_OK);
    return e;
}

bool rsi_relocation_worthwhile(rs_store *s, uint32_t end, uint64_t live, uint32_t count) {
    uint32_t limit = group_limit(s);
    uint64_t cost = live + (count / limit) * rsi_span(COMMIT, 16 * limit);
    if (count % limit)
        cost += rsi_span(COMMIT, 16 * (count % limit));
    /* The byte cap may force extra partial batches. Bound their headers. */
    if (s->options.gc_batch_bytes && s->options.gc_batch_bytes < live)
        cost += (uint64_t)(count - (count + limit - 1) / limit) * HEADER;
    return live * 2 <= end - SEG_HEADER && cost < end - SEG_HEADER;
}

rs_result rsi_relocation_copy(rs_store *s, relocation *moves, int fd, uint64_t addr,
                              const log_frame *frame) {
    const uint32_t n = frame->span;
    const uint32_t cap = s->options.gc_batch_bytes;
    if (moves->pending && cap && moves->bytes + n > cap) {
        rs_result e = finish_moves(&moves->pending, RS_OK);
        if (e)
            return e;
    }
    if (!moves->pending)
        moves->bytes = 0;
    bool limited = moves->background && s->options.gc_bytes_per_second;
    if ((limited && s->maintenance.credit < n) ||
        (moves->background && !moves->pending && rsi_channel_busy(s))) {
        moves->paused = true;
        return RS_OK;
    }

    uint32_t len = frame->rec.len;
    void *data = len ? rsi_alloc(&s->budget, 1, len) : NULL;
    if (len && !data)
        return RS_NOMEM;
    /* Even empty PUTs require verification. MOVE borrows through its reply. */
    rs_result e = rsi_log_payload(fd, addr, frame, data);
    if (!e) {
        rs_test_point("before-relocate");
        e = relocate(s, &moves->pending, group_limit(s), frame->rec.arg, addr, data, len);
        moves->bytes += n;
        moves->copied += n;
        if (limited)
            s->maintenance.credit -= n;
    }
    rsi_free(data);
    return e;
}

rs_result rsi_relocation_finish(rs_store *s, relocation *moves, rs_result status) {
    atomic_fetch_add(&s->maintenance.copy_bytes, moves->copied);
    rs_result e = finish_moves(&moves->pending, status);
    if (!e && moves->paused) {
        atomic_fetch_add(&s->maintenance.yields, 1);
        return RS_BUSY;
    }
    return e;
}

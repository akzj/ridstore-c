#include "engine/internal.h"
#include "transaction/allocator.h"
#include "storage/log.h"
#include "storage/admission.h"

/* Only the Writer appends RESERVE. The caller publishes the new limit
 * under the lock protecting the corresponding issuance cursor. */
static rs_result extend(rs_store *s, bool batch, bool relocation, uint64_t delta,
                        uint64_t *limit) {
    record r = {RESERVE, 0, s->ids.rid_high, s->ids.bid_high};
    uint64_t *high = batch ? &r.arg : &r.batch;
    if (*high > UINT64_MAX - delta)
        return RS_LIMIT;
    rs_result e = rsi_admit_control(s, relocation, RESERVE);
    if (e)
        return e;
    *high += delta;
    e = rsi_append(s, r, (record_payload){0}, true, NULL);
    if (!e)
        *limit = *high;
    return e;
}

rs_result rsi_reserve_bids(rs_store *s, bool relocation, uint64_t *limit) {
    uint64_t remaining = UINT64_MAX - s->ids.bid_high;
    if (!remaining)
        return RS_LIMIT;
    return extend(s, true, relocation, remaining < BID_WINDOW ? remaining : BID_WINDOW, limit);
}

rs_result rsi_issue_rids(rs_store *s, uint32_t count, uint64_t *out) {
    if (rsi_failed(s))
        return RS_IO;
    uint64_t available = s->ids.rid_high - s->ids.rid;
    if (count > available) {
        uint64_t delta = (count - available + 1023) & ~UINT64_C(1023);
        rs_result e = extend(s, false, false, delta, &s->ids.rid_high);
        if (e)
            return e;
    }
    *out = s->ids.rid + 1;
    s->ids.rid += count;
    return RS_OK;
}

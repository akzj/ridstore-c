#include "engine/internal.h"
#include "transaction/allocator.h"
#include "storage/log.h"
rs_result rsi_issue(rs_store *s, bool batch, uint32_t count, uint64_t *out) {
    if (s->failed)
        return RS_IO;
    uint64_t *v = batch ? &s->ids.bid : &s->ids.rid;
    uint64_t *high = batch ? &s->ids.bid_high : &s->ids.rid_high;
    uint64_t available = *high - *v;
    if (count > available) {
        /* One durable high-water mark even when a range crosses several windows. */
        uint64_t extend = (count - available + 1023) & ~UINT64_C(1023);
        if (*high > UINT64_MAX - extend)
            return RS_LIMIT;
        record r = {RESERVE, 0, s->ids.rid_high, s->ids.bid_high};
        if (batch)
            r.arg += extend;
        else
            r.batch += extend;
        rs_result e = rsi_append(s, r, (record_payload){0}, true, NULL);
        if (e)
            return e;
        *high += extend;
    }
    *out = *v + 1;
    *v += count;
    return RS_OK;
}

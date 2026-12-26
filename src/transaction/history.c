#include "engine/internal.h"
#include "transaction/history.h"
#include "base/budget.h"

_Static_assert(RIDSTORE_STATUS_RETENTION > 0, "empty batch history");
typedef struct {
    uint64_t id, seq;
} outcome;
struct batch_history {
    size_t cursor;
    outcome recent[RIDSTORE_STATUS_RETENTION];
};

rs_result rsi_history_init(rs_store *s) {
    s->history = rsi_alloc(&s->budget, 1, sizeof *s->history);
    return s->history ? RS_OK : RS_NOMEM;
}
void rsi_history_destroy(rs_store *s) {
    rsi_free(s->history);
}
void rsi_remember(rs_store *s, uint64_t id, uint64_t seq) {
    struct batch_history *h = s->history;
    if (!h)
        return; /* Offline verification has no status queries. */
    h->recent[h->cursor] = (outcome){id, seq};
    h->cursor = (h->cursor + 1) % RIDSTORE_STATUS_RETENTION;
}
rs_batch_info rsi_history_lookup(const rs_store *s, uint64_t id) {
    const struct batch_history *h = s->history;
    size_t pos = h->cursor;
    for (size_t i = 0; i < RIDSTORE_STATUS_RETENTION; i++) {
        if (!pos)
            pos = RIDSTORE_STATUS_RETENTION;
        outcome record = h->recent[--pos];
        if (!record.id)
            break;
        if (record.id == id)
            return (rs_batch_info){record.seq ? RS_BATCH_COMMITTED : RS_BATCH_ABORTED, record.seq};
    }
    return (rs_batch_info){.state = RS_BATCH_EXPIRED};
}

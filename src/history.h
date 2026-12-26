#ifndef RIDSTORE_PRIVATE_HISTORY_H
#define RIDSTORE_PRIVATE_HISTORY_H
#include "internal.h"
_Static_assert(RIDSTORE_STATUS_RETENTION > 0, "empty batch history");
/* Single writer, also used by replay before workers start. */
static inline void rsi_remember(rs_store *s, uint64_t id, uint64_t seq) {
    if (!s->txn.history)
        return;
    s->txn.history[s->txn.cursor] = (entry){id, seq};
    s->txn.cursor = (s->txn.cursor + 1) % RIDSTORE_STATUS_RETENTION;
}
#endif

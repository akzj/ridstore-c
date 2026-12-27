#ifndef EXAMPLE_BLINK_H
#define EXAMPLE_BLINK_H

#include "ridstore.h"

/* One tree per dedicated store. Initialize once on a freshly created store. */
rs_result blink_init(rs_store *s);
rs_result blink_get(rs_store *s, uint64_t key, uint64_t *value);
rs_result blink_put(rs_store *s, uint64_t key, uint64_t value);
/* Increment an existing value. UINT64_MAX returns RS_LIMIT. */
rs_result blink_inc(rs_store *s, uint64_t key);
rs_result blink_delete(rs_store *s, uint64_t key);

/* Inclusive range. Quiesce logical writers for a consistent scan or audit. */
typedef rs_result (*blink_visit)(void *ctx, uint64_t key, uint64_t value);
rs_result blink_scan(rs_store *s, uint64_t lo, uint64_t hi, blink_visit visit, void *ctx);
typedef struct {
    uint64_t pages, keys;
    unsigned height;
} blink_stats;
rs_result blink_check(rs_store *s, blink_stats *out);

#endif

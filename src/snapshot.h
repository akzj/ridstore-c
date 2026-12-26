#ifndef RIDSTORE_PRIVATE_SNAPSHOT_H
#define RIDSTORE_PRIVATE_SNAPSHOT_H
#include "internal.h"

enum { PAGE = 4096, ITEMS = 255, PREFIX = 64, SNAPSHOT_BATCH_PAGES = 16 };
rs_result rsi_snapshot_directory(rs_store *s, snapshot_state *base, size_t pages);
rs_result rsi_snapshot_open(rs_store *s);
rs_result rsi_snapshot_lookup(const snapshot_state *base, uint64_t id, uint64_t *addr);
rs_result rsi_snapshot_verify(rs_store *s);
void rsi_snapshot_name(char p[32], uint64_t gen);
/* Lifetime: checkpoint owns these immutable inputs and scratch storage until build returns. */
typedef struct {
    int dir;
    const uint8_t *uuid;
    const snapshot_state *base;
    const delta_table *frozen;
    uint32_t retire;
    uint8_t *output; /* Optional scratch for SNAPSHOT_BATCH_PAGES consecutive pages. */
} snapshot_input;
rs_result rsi_snapshot_build(const snapshot_input *input, entry *scratch, snapshot_state *out);
#endif

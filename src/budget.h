#ifndef RIDSTORE_PRIVATE_BUDGET_H
#define RIDSTORE_PRIVATE_BUDGET_H
#include "ridstore.h"
#include <stdbool.h>

void *rsi_alloc(rs_store *s, size_t count, size_t size);
void *rsi_grow(rs_store *s, void *old, size_t size);
void rsi_free(void *p);
rs_result rsi_space(rs_store *s, bool maintenance, uint64_t bytes);
/* Zero-initialize once per writer drain. Never share across drains. */
typedef struct space_sample {
    uint64_t ceiling, writes, generation;
    uint32_t segment, remaining;
} space_sample;
rs_result rsi_admit_put(rs_store *s, space_sample *sample, bool relocation, uint32_t len);
#endif

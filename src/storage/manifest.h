#ifndef RIDSTORE_PRIVATE_MANIFEST_H
#define RIDSTORE_PRIVATE_MANIFEST_H
#include "engine/internal.h"

static inline uint64_t rsi_manifest_payload(uint32_t active, uint32_t count) {
    uint64_t dense = 4ull * active, sparse = 8ull * count;
    return dense < sparse ? dense : sparse;
}

rs_result rsi_install(rs_store *s, uint32_t retire, const backend_state *base);
rs_result rsi_manifest_load(rs_store *s);
#endif

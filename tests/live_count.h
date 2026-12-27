#ifndef RIDSTORE_TEST_LIVE_COUNT_H
#define RIDSTORE_TEST_LIVE_COUNT_H
#include "ridstore.h"
#include <stdlib.h>
static inline uint64_t count_live(rs_store *s) {
    uint64_t count;
    if (rs_count_live(s, &count) != RS_OK)
        abort();
    return count;
}
#endif

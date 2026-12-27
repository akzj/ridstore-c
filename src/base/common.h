#ifndef RSI_COMMON_H
#define RSI_COMMON_H
#include "ridstore.h"
#include <stdbool.h>
#include <stdatomic.h>
#include <time.h>

#include <sys/types.h>
#include <string.h>

/* Stage one full wave of open batches, bounded by the encoded change
 * budget. Every staged commit contains at least one change. */
enum {
    COMMIT_GROUP_LIMIT = RIDSTORE_MAX_BATCHES < RIDSTORE_MAX_BATCH_MUTATIONS
                             ? RIDSTORE_MAX_BATCHES
                             : RIDSTORE_MAX_BATCH_MUTATIONS
};

#ifdef RS_TESTING
void rs_test_point(const char *where);
bool rs_test_fail(const char *where);
#else
#define rs_test_fail(where) false
#define rs_test_point(where) ((void)0)
#endif
#endif

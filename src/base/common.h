#ifndef RSI_COMMON_H
#define RSI_COMMON_H
#include "ridstore.h"
#include <stdbool.h>
#include <stdatomic.h>
#include <time.h>

#include <sys/types.h>
#include <string.h>

enum { COMMIT_GROUP_LIMIT = 128 };

#ifdef RS_TESTING
void rs_test_point(const char *where);
bool rs_test_fail(const char *where);
#else
#define rs_test_fail(where) false
#define rs_test_point(where) ((void)0)
#endif
#endif

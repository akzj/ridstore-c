#ifndef RIDSTORE_PRIVATE_IO_H
#define RIDSTORE_PRIVATE_IO_H
#include "ridstore.h"
#include <stdbool.h>
#include <stdint.h>
#include <sys/types.h>
#include <time.h>

static inline uint64_t rsi_now_ns(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t))
        return 0;
    return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
static inline uint64_t rsi_elapsed_ns(uint64_t start) {
    uint64_t now = rsi_now_ns();
    return start && now > start ? now - start : 0;
}
rs_result rsi_random_id(uint8_t id[16]);
/* Open a required store file. On failure *out is -1. */
rs_result rsi_open_regular(int dir, const char *path, bool writable, int *out, off_t *size);
rs_result rsi_transfer(int fd, void *buf, size_t n, off_t offset, bool write_mode);
rs_result rsi_flush(int fd);
/* source < 0 requests an empty file. Caller closes any nonnegative fd even on error. */
rs_result rsi_create_output(int dir, const char *path, int source, int *fd, bool *cloned);
#endif

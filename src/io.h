#ifndef RIDSTORE_PRIVATE_IO_H
#define RIDSTORE_PRIVATE_IO_H
#include "ridstore.h"
#include <stdbool.h>
#include <sys/types.h>
#include <time.h>

rs_result rsi_transfer(int fd, void *buf, size_t n, off_t offset, bool write_mode);
rs_result rsi_flush(int fd);
struct timespec rsi_after_ms(uint32_t ms);
#endif

#include "internal.h"
#include "io.h"
#include <errno.h>
#include <unistd.h>

rs_result rsi_transfer(int fd, void *buf, size_t n, off_t off, bool write_mode) {
    uint8_t *p = buf;
    while (n) {
        if (rs_test_fail(write_mode ? "write" : "read"))
            return RS_IO;
        size_t count = n;
        if (rs_test_fail("short"))
            count = 1;
        if (rs_test_fail("interrupt")) {
            errno = EINTR;
            continue;
        }
        ssize_t k = write_mode ? pwrite(fd, p, count, off) : pread(fd, p, count, off);
        if (k < 0 && errno == EINTR)
            continue;
        if (k < 0)
            return RS_IO;
        if (!k)
            return write_mode ? RS_IO : RS_CORRUPT;
        n -= (size_t)k;
        p += k;
        off += k;
    }
    return RS_OK;
}
rs_result rsi_flush(int fd) {
    if (rs_test_fail("sync"))
        return RS_IO;
    while (fsync(fd) < 0)
        if (errno != EINTR)
            return RS_IO;
    return RS_OK;
}
struct timespec rsi_after_ms(uint32_t ms) {
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    t.tv_sec += ms / 1000;
    t.tv_nsec += (ms % 1000) * 1000000L;
    if (t.tv_nsec >= 1000000000L) {
        t.tv_nsec -= 1000000000L;
        t.tv_sec++;
    }
    return t;
}

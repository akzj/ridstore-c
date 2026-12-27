#include "base/common.h"
#include "base/io.h"
#include <errno.h>
#include <fcntl.h>
#ifdef __APPLE__
#include <sys/clonefile.h>
#elif defined(__linux__)
#include <linux/fs.h>
#include <sys/ioctl.h>
#endif
#include <unistd.h>

rs_result rsi_random_id(uint8_t id[16]) {
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return RS_IO;
    size_t done = 0;
    while (done < 16) {
        ssize_t n = read(fd, id + done, 16 - done);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            break;
        done += (size_t)n;
    }
    close(fd);
    return done == 16 ? RS_OK : RS_IO;
}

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

/* A clone must have its own inode. Never substitute a hard link. */
rs_result rsi_create_output(int dir, const char *path, int source, int *fd, bool *cloned) {
    *cloned = false;
    *fd = -1;
    int flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW;
    if (rs_test_fail("clone-unavailable"))
        source = -1;
#ifdef __APPLE__
    if (source >= 0) {
        if (!fclonefileat(source, dir, path, 0)) {
            *fd = openat(dir, path, flags);
            if (*fd < 0)
                return RS_IO;
            *cloned = true;
            return RS_OK;
        }
        if (errno != ENOTSUP && errno != EXDEV && errno != ENOSYS && errno != EINVAL)
            return RS_IO;
    }
#endif
    *fd = openat(dir, path, flags | O_CREAT | O_EXCL, 0600);
    if (*fd < 0)
        return RS_IO;
#if defined(__linux__) && defined(FICLONE)
    if (source >= 0) {
        if (!ioctl(*fd, FICLONE, source))
            *cloned = true;
        else if ((errno != EOPNOTSUPP && errno != EXDEV && errno != ENOTTY && errno != EINVAL &&
                  errno != ENOSYS) ||
                 ftruncate(*fd, 0))
            return RS_IO;
    }
#else
    (void)source;
#endif
    return RS_OK;
}

#undef calloc
#undef free
#undef open
#undef openat
#undef close
#undef fsync
#undef fstatvfs
#undef pwrite
#undef pread
#include "inject.h"
#include <assert.h>
#include <errno.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <time.h>
#include <string.h>

static atomic_int files, blocks;
static _Atomic(enum fault) target;
static atomic_uint remaining;
static atomic_bool moved, snapshot, committing;
void arm(enum fault kind, unsigned nth) {
    assert(target == NONE && nth);
    moved = snapshot = committing = false;
    remaining = nth;
    target = kind;
}
static bool hit(enum fault kind) {
    if (target != kind || !remaining)
        return false;
    return --remaining == 0;
}
bool disarm(void) {
    target = NONE;
    return remaining == 0;
}
void balanced(void) {
    assert(!files && !blocks);
}
void *fi_calloc(size_t count, size_t width) {
    if (hit(ALLOC)) {
        errno = ENOMEM;
        return NULL;
    }
    void *p = calloc(count, width);
    if (p)
        blocks++;
    return p;
}
void fi_free(void *p) {
    if (p)
        blocks--;
    free(p);
}
static int track(int fd) {
    if (fd >= 0)
        files++;
    return fd;
}
int fi_open(const char *name, int flags) {
    assert(!(flags & O_CREAT));
    if (hit(DESCRIPTOR)) {
        errno = EMFILE;
        return -1;
    }
    return track(open(name, flags));
}
int fi_openat(int dir, const char *name, int flags, ...) {
    if (hit(DESCRIPTOR)) {
        errno = EMFILE;
        return -1;
    }
    if (!(flags & O_CREAT))
        return track(openat(dir, name, flags));
    va_list args;
    va_start(args, flags);
    int mode = va_arg(args, int);
    va_end(args);
    return track(openat(dir, name, flags, mode));
}
int fi_close(int fd) {
    int rc = close(fd);
    if (!rc)
        files--;
    return rc;
}
int fi_stat(int fd, struct statvfs *out) {
    int rc = fstatvfs(fd, out);
    if (!rc && hit(FULL))
        out->f_bavail = 0;
    return rc;
}
int fi_fsync(int fd) {
    if (hit(SYNC)) {
        errno = EIO;
        return -1;
    }
    if (hit(INTERRUPT)) {
        errno = EINTR;
        return -1;
    }
    return fsync(fd);
}
ssize_t fi_pread(int fd, void *p, size_t n, off_t off) {
    if (hit(READ)) {
        errno = EIO;
        return -1;
    }
    return pread(fd, p, n, off);
}
ssize_t fi_pwrite(int fd, const void *p, size_t n, off_t off) {
    if (hit(WRITE)) {
        errno = ENOSPC;
        return -1;
    }
    /* Persist a prefix, then fail the retry with ENOSPC. */
    if (hit(SHORT_WRITE)) {
        assert(n > 1);
        return pwrite(fd, p, n / 2, off);
    }
    if (hit(PARTIAL)) {
        assert(n > 1);
        remaining = 1;
        target = WRITE;
        return pwrite(fd, p, n / 2, off);
    }
    return pwrite(fd, p, n, off);
}
bool rs_test_fail(const char *point) {
    return !strcmp(point, "clone-unavailable");
}
static atomic_bool hold, paused;
void hold_writer(bool enabled) {
    hold = enabled;
}
void wait_writer(void) {
    while (!paused)
        nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
}
void rs_test_point(const char *point) {
    if (hold && !strcmp(point, "writer-drained")) {
        paused = true;
        while (hold)
            nanosleep(&(struct timespec){.tv_nsec = 100000}, NULL);
        paused = false;
    }
    if (!strcmp(point, "after-relocation-commit"))
        moved = true;
    if (!strcmp(point, "frozen"))
        snapshot = true;
    if (!strcmp(point, "before-commit-sync"))
        committing = true;
    if (!strcmp(point, "after-commit-sync"))
        committing = false;
}
bool relocated(void) {
    return moved;
}
bool frozen(void) {
    return snapshot;
}
bool sync_pending(void) {
    return committing;
}

#undef openat
#undef fsync
#undef renameat
#undef unlinkat
#undef ftruncate
#undef pwrite

#include <assert.h>
#include <inttypes.h>
#include <stdarg.h>
#include <stdbool.h>
#include <string.h>

/* The workload disables background maintenance and serializes its API
 * boundaries. Inode numbers keep writes independent of subsequent renames. */
bool tracing;
static uintmax_t inode(int fd) {
    struct stat st;
    assert(!fstat(fd, &st));
    return st.st_ino;
}
int trace_openat(int dir, const char *name, int flags, ...) {
    if (!(flags & O_CREAT))
        return openat(dir, name, flags);
    va_list args;
    va_start(args, flags);
    int mode = va_arg(args, int);
    va_end(args);
    int fd = openat(dir, name, flags, mode);
    if (tracing && fd >= 0) {
        assert(flags & O_EXCL);
        printf("create %s %ju\n", name, inode(fd));
    }
    return fd;
}
ssize_t trace_pwrite(int fd, const void *buf, size_t size, off_t offset) {
    ssize_t n = pwrite(fd, buf, size, offset);
    if (tracing && n > 0) {
        const unsigned char *p = buf;
        flockfile(stdout);
        printf("write %ju %jd ", inode(fd), (intmax_t)offset);
        for (ssize_t i = 0; i < n; i++)
            printf("%02x", p[i]);
        putchar('\n');
        funlockfile(stdout);
    }
    return n;
}
int trace_fsync(int fd) {
    int rc = fsync(fd);
    if (tracing && !rc) {
        struct stat st, db;
        assert(!fstat(fd, &st));
        if (S_ISDIR(st.st_mode)) {
            assert(!stat("db", &db));
            puts(st.st_ino == db.st_ino && st.st_dev == db.st_dev ? "dir" : "parent");
        } else
            printf("sync %ju\n", (uintmax_t)st.st_ino);
    }
    return rc;
}
int trace_renameat(int from, const char *old, int to, const char *name) {
    int rc = renameat(from, old, to, name);
    if (tracing && !rc)
        printf("rename %s %s\n", old, name);
    return rc;
}
int trace_unlinkat(int dir, const char *name, int flags) {
    int rc = unlinkat(dir, name, flags);
    if (tracing && !rc)
        printf("unlink %s\n", name);
    return rc;
}
int trace_ftruncate(int fd, off_t size) {
    int rc = ftruncate(fd, size);
    if (tracing && !rc)
        printf("truncate %ju %jd\n", inode(fd), (intmax_t)size);
    return rc;
}
bool rs_test_fail(const char *point) {
    return !strcmp(point, "clone-unavailable");
}
void rs_test_point(const char *point) {
    if (tracing && !strcmp(point, "after-commit-sync"))
        puts("durable");
}

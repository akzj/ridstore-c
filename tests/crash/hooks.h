/* Force-included only by the crash harness. Load POSIX declarations before
 * redirecting calls so the wrappers themselves can call the real functions. */
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

int trace_openat(int dir, const char *name, int flags, ...);
int trace_fsync(int fd);
int trace_renameat(int from, const char *old, int to, const char *name);
int trace_unlinkat(int dir, const char *name, int flags);
int trace_ftruncate(int fd, off_t size);
ssize_t trace_pwrite(int fd, const void *buf, size_t size, off_t offset);

#define openat trace_openat
#define fsync trace_fsync
#define renameat trace_renameat
#define unlinkat trace_unlinkat
#define ftruncate trace_ftruncate
#define pwrite trace_pwrite

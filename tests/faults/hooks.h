/* Force-included only for the fault-injection executable. */
#include <fcntl.h>
#include <stdlib.h>
#include <sys/statvfs.h>
#include <unistd.h>

void *fi_calloc(size_t, size_t);
void fi_free(void *);
int fi_open(const char *, int);
int fi_openat(int, const char *, int, ...);
int fi_close(int);
int fi_fsync(int);
int fi_stat(int, struct statvfs *);
ssize_t fi_pwrite(int, const void *, size_t, off_t);
ssize_t fi_pread(int, void *, size_t, off_t);

#define calloc fi_calloc
#define free fi_free
#define open fi_open
#define openat fi_openat
#define close fi_close
#define fsync fi_fsync
#define fstatvfs fi_stat
#define pwrite fi_pwrite
#define pread fi_pread

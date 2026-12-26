/* Pre-included only in the instrumented benchmark. */
#include <unistd.h>
ssize_t probe_write(int, const void *, size_t, off_t);
ssize_t probe_read(int, void *, size_t, off_t);
int probe_sync(int);
#define pwrite probe_write
#define pread probe_read
#define fsync probe_sync

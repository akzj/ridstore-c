/* Count completed writes in the benchmark build only. */
#include <unistd.h>
ssize_t steady_pwrite(int fd, const void *p, size_t n, off_t off);
#define pwrite steady_pwrite

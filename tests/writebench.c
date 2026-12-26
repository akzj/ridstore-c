#include "ridstore.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

static double now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return (double)t.tv_sec + 1e-9 * t.tv_nsec;
}
#ifdef RS_TESTING
#include <stdbool.h>
#include <stdint.h>
/* Publication can wake the caller before the final writer-lock-end probe. */
typedef struct {
    uint64_t start, total, calls, peak;
} timer;
static timer space, enqueue, append, held, transfer;
static bool locked;
static uint64_t nanos(void) {
    struct timespec ts;
#ifdef CLOCK_MONOTONIC_RAW
    assert(!clock_gettime(CLOCK_MONOTONIC_RAW, &ts));
#else
    assert(!clock_gettime(CLOCK_MONOTONIC, &ts));
#endif
    return (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
}
static void stop(timer *t) {
    uint64_t elapsed = nanos() - t->start;
    t->total += elapsed;
    t->calls++;
    if (elapsed > t->peak)
        t->peak = elapsed;
}
void rs_test_point(const char *point) {
    if (!strcmp(point, "space-start"))
        space.start = nanos();
    else if (!strcmp(point, "space-end"))
        stop(&space);
    else if (!strcmp(point, "append-copy-start"))
        append.start = nanos();
    else if (!strcmp(point, "append-copy-end"))
        stop(&append);
    else if (!strcmp(point, "enqueue-copy-start"))
        enqueue.start = nanos();
    else if (!strcmp(point, "enqueue-copy-end"))
        stop(&enqueue);
    else if (!strcmp(point, "writer-lock-start")) {
        locked = true;
        held.start = nanos();
    } else if (!strcmp(point, "writer-lock-end")) {
        stop(&held);
        locked = false;
    } else if (!strcmp(point, "buffer-write") && locked)
        transfer.start = nanos();
    else if (!strcmp(point, "buffer-write-end") && locked)
        stop(&transfer);
}
bool rs_test_fail(const char *point) {
    (void)point;
    return false;
}
#endif

int main(int argc, char **argv) {
    assert(argc == 2);
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    rs_store *s;
    rs_batch *b;
    uint64_t ids[512];
    unsigned char data[4096] = {0};
    assert(!rs_create_ex(argv[1], &o, &s));
    assert(!rs_begin(s, &b));
    for (int i = 0; i < 512; i++) {
        assert(!rs_allocate(b, &ids[i]));
        assert(!rs_put(b, ids[i], NULL, 0));
    }
    assert(!rs_commit(b, NULL));
#ifdef RS_TESTING
    puts("bytes batch checks/put space_ns/put enqueue_copy_ns/put append_copy_ns/put "
         "writer_lock_ns/put max_lock_us locked_write_ns/put");
#else
    puts("bytes batch put_ns/op begin_to_commit_ns/op");
#endif
    for (size_t len = 8; len <= 4096; len *= 512) {
        for (int count = 1; count <= 512; count *= count == 1 ? 128 : 4) {
            double put_time = 0;
            int rounds = count == 1 ? 300 : 8192 / count;
#ifdef RS_TESTING
            rs_stats st;
            assert(!rs_status(s, &st));
            space = enqueue = append = transfer = held = (timer){0};
#else
            double start = now();
#endif
            for (int j = 0; j < rounds; j++) {
                assert(!rs_begin(s, &b));
                double t = now();
                for (int i = 0; i < count; i++) {
                    data[0] = (unsigned char)i;
                    assert(!rs_put(b, ids[i], data, len));
                }
                put_time += now() - t;
                assert(!rs_commit(b, NULL));
            }
#ifdef RS_TESTING
            assert(!rs_status(s, &st));
            (void)put_time;
            double n = rounds * count;
            printf("%zu %d %.4f %.1f %.1f %.1f %.1f %.1f %.1f\n", len, count, space.calls / n,
                   space.total / n, enqueue.total / n, append.total / n, held.total / n,
                   held.peak / 1000., transfer.total / n);
#else
            double scale = 1e9 / (rounds * count);
            printf("%zu %d %.0f %.0f\n", len, count, put_time * scale, (now() - start) * scale);
#endif
        }
    }
    assert(!rs_close(s));
    assert(!rs_open_ex(argv[1], &o, &s));
    for (int i = 0; i < 512; i++) {
        size_t n = sizeof data;
        assert(!rs_get(s, ids[i], data, &n, NULL));
        assert(n == sizeof data && data[0] == (unsigned char)i);
    }
    assert(!rs_close(s));
}

#include "ridstore.h"
#include <assert.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
static uint64_t now(void) {
    struct timespec t;
    assert(!clock_gettime(CLOCK_MONOTONIC, &t));
    return t.tv_sec * 1000000000ULL + t.tv_nsec;
}
#ifdef RS_TESTING
#include <pthread.h>
static void *commit(void *arg) {
    assert(!rs_commit(arg, NULL));
    return NULL;
}
/* Only an explicit guard reads the root during Commit. */
static atomic_bool armed, waiting;
void rs_test_point(const char *name) {
    if (!strcmp(name, "snapshot-lookup-page") && atomic_exchange(&armed, false)) {
        waiting = true;
        nanosleep(&(struct timespec){.tv_nsec = 10000000}, NULL);
    }
}
bool rs_test_fail(const char *p) {
    (void)p;
    return false;
}
#endif
int main(int argc, char **argv) {
    assert(argc == 2);
    alarm(60);
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    rs_store *s;
    rs_batch *b;
    assert(!rs_create_ex(argv[1], &o, &s));
#ifdef RS_TESTING
    uint64_t id, v = 1;
    puts("delayed_writer_get_us");
    assert(!rs_begin(s, &b));
    assert(!rs_allocate(b, &id));
    assert(!rs_put(b, id, &v, 8));
    assert(!rs_commit(b, NULL));
    for (int i = 0; i < 20; i++) {
        assert(!rs_checkpoint(s));
        assert(!rs_begin(s, &b));
        rs_token token;
        uint64_t old;
        size_t len = sizeof old;
        assert(!rs_get(s, id, &old, &len, &token));
        assert(!rs_expect(b, id, &token));
        waiting = false;
        armed = true;
        v++;
        assert(!rs_put(b, id, &v, 8));
        pthread_t thread;
        assert(!pthread_create(&thread, NULL, commit, b));
        while (!waiting) {
        }
        uint64_t got, start = now();
        size_t n = 8;
        assert(!rs_get(s, id, &got, &n, NULL));
        printf("%.2f\n", (now() - start) / 1e3);
        assert(n == 8 && got == v - 1);
        assert(!pthread_join(thread, NULL));
    }
#else
    /* Time blind updates only, excluding setup and verification. */
    for (int j = 0; j < 32; j++) {
        uint64_t id;
        assert(!rs_begin(s, &b));
        assert(!rs_allocate_range(b, 1024, &id));
        for (unsigned k = 0; k < 1024; k++)
            assert(!rs_put(b, id + k, &id, sizeof id));
        assert(!rs_commit(b, 0));
    }
    assert(!rs_checkpoint(s));
    uint64_t start = now();
    for (int j = 0; j < 32; j++) {
        assert(!rs_begin(s, &b));
        for (unsigned k = 0; k < 1024; k++) {
            uint64_t id = 1 + j * 1024 + k;
            assert(!rs_put(b, id, &id, sizeof id));
        }
        assert(!rs_commit(b, 0));
    }
    printf("update_ns_per_record %.2f\n", (now() - start) / 32768.);
#endif
    assert(!rs_close(s));
    assert(!rs_verify(argv[1]));
}

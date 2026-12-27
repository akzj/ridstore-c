#include "ridstore.h"
#include "storage/log.h"
#include <assert.h>
#include <stdbool.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <stdio.h>

#define OK(x) assert((x) == RS_OK)
/* Only the thread running the manual checkpoint injects a crash. */
static _Thread_local const char *stop;
void rs_test_point(const char *p) {
    if (stop && !strcmp(stop, p))
        _exit(73);
}
bool rs_test_fail(const char *p) {
    (void)p;
    return false;
}
static void exercise(const char *path, const char *point) {
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.mapping_cache_bytes = 65536;
    rs_store *s;
    rs_batch *b;
    uint64_t first;
    OK(rs_create_ex(path, &o, &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate_range(b, 4080, &first));
    for (unsigned i = 1; i <= 4080; i++) {
        OK(rs_put(b, i, "a", 1));
        if (i == 510) {
            /* Seal the first leaf without padding a 256 MiB segment.
             * The test is the only producer and the Writer has drained. */
            OK(rs_batch_wait(b));
            pthread_rwlock_wrlock(&s->lock);
            OK(rsi_rotate(s));
            pthread_rwlock_unlock(&s->lock);
        }
    }
    OK(rs_commit(b, NULL));
    OK(rs_checkpoint(s));
    OK(rs_begin(s, &b));
    for (unsigned i = 1; i <= 510; i++)
        OK(rs_delete(b, i));
    OK(rs_commit(b, NULL));
    /* GC installs generation 2. The retained base now points into
     * a deleted file for every RID hidden by this generation. */
    uint32_t retired;
    OK(rs_compact(s, &retired));
    assert(retired == 1);
    char source[128];
    snprintf(source, sizeof source, "%s/seg-00000001", path);
    assert(access(source, F_OK) != 0);
    for (unsigned i = 3; i <= 8; i++)
        OK(rs_checkpoint(s));
    OK(rs_close(s));
    pid_t pid = fork();
    assert(pid >= 0);
    if (!pid) {
        OK(rs_open_ex(path, &o, &s));
        OK(rs_begin(s, &b));
        OK(rs_put(b, 1021, "b", 1));
        OK(rs_commit(b, NULL));
        if (!point) {
            /* The partial merge retains generation 1, but must delete 2.
             * Retry cleanup in this process with a nonadjacent parent. */
            assert(!chdir(path));
            const char *old = "map-0000000000000002";
            assert(!rename(old, "saved") && !mkdir(old, 0700));
            OK(rs_checkpoint(s));
            rs_stats st;
            OK(rs_status(s, &st));
            assert(st.mapping_cleanup_error == RS_IO);
            assert(!rmdir(old) && !rename("saved", old));
            OK(rs_checkpoint(s));
            OK(rs_status(s, &st));
            assert(!st.mapping_cleanup_error && access(old, F_OK) != 0);
            assert(!access("map-0000000000000001", F_OK));
            OK(rs_close(s));
            _exit(73);
        }
        stop = point;
        rs_checkpoint(s);
        _exit(1);
    }
    int status;
    assert(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 73);
    char name[128];
    snprintf(name, sizeof name, "%s/map-0000000000000001", path);
    for (unsigned round = 0; round < 3; round++) {
        OK(rs_verify(path));
        OK(rs_open_ex(path, &o, &s));
        assert((access(name, F_OK) == 0) == (round < 2));
        for (unsigned i = 1; i <= 4080; i++) {
            char v;
            size_t n = 1;
            rs_result e = rs_get(s, i, &v, &n, NULL);
            if (round && i == 510)
                assert(!e && n == 1 && v == 'c');
            else if (i <= 510)
                assert(e == RS_NOT_FOUND);
            else
                assert(!e && n == 1 && v == (i == 1021 ? 'b' : 'a'));
        }
        uint64_t live;
        OK(rs_count_live(s, &live));
        assert(live == 4080 - 510 + (round != 0));
        if (!round) {
            OK(rs_begin(s, &b));
            OK(rs_put(b, 510, "c", 1));
            OK(rs_commit(b, NULL));
        }
        if (round < 2)
            for (unsigned i = 0; i < (round ? 72 : 1); i++)
                OK(rs_checkpoint(s));
        OK(rs_close(s));
    }
}
int main(int argc, char **argv) {
    assert(argc == 2 && !chdir(argv[1]));
    exercise("before", "before-install");
    exercise("after", "after-rename");
    exercise("unlink", "merge-unlink");
    exercise("retry", NULL);
    puts("PASS retained base, crash recovery and eventual full merge");
}

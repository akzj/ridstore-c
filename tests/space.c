#include "storage/admission.h"
#include "engine/internal.h"
#include "base/budget.h"
#include "mapping/snapshot.h"
#include <assert.h>
#include <stdio.h>
#include <sys/statvfs.h>

/* This target substitutes only the filesystem reading. All budget calculations
 * run against the real code, independent of the test machine's free space. */
static uint64_t available;
static unsigned calls;
static bool fail;
int test_statvfs(int fd, struct statvfs *st) {
    (void)fd;
    calls++;
    *st = (struct statvfs){.f_frsize = 1, .f_bavail = available};
    return fail ? -1 : 0;
}

int main(void) {
    rs_store s = {0};
    s.format.max_changes = 1;
    s.log.seg = 1;
    s.segments.count = 1;
    s.space.reserve = 1u << 24;
    const uint64_t need = 40 + PAGE + 92 + 16 + 8192 + 16;
    space_sample sample = {0};
    available = s.space.reserve + need + (1u << 20);
    for (int i = 0; i < 128; i++)
        assert(!rsi_admit_put(&s, &sample, false, 8));
    assert(calls == 1);
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 2);

    /* More buffered data crosses the reuse margin. Exact fit must still pass. */
    s.log.buffered = 40;
    available = s.space.reserve + need + 40;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 3);
    available--;
    assert(rsi_admit_put(&s, &sample, false, 8) == RS_NO_SPACE && calls == 4);
    assert(!rsi_admit_put(&s, &sample, true, 8) && calls == 5);
    assert(rsi_admit_put(&s, &sample, false, 8) == RS_NO_SPACE && calls == 6);
    available = 1ull << 30;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 7);
    s.log.writes++;
    s.log.buffered = 0;
    fail = true;
    assert(rsi_admit_put(&s, &sample, false, 8) == RS_IO && calls == 8);
    fail = false;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 9);
    s.log.seg++;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 10);
    s.index.base.generation++;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 11);
    s.maintenance.building = true;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 12);
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 13);
    s.maintenance.building = false;
    assert(!rsi_admit_put(&s, &sample, false, 8) && calls == 14);
    /* A fresh maintenance reading supersedes any earlier business estimate. */
    available = s.space.reserve;
    assert(!rsi_admit_put(&s, &sample, true, 8) && calls == 15);
    assert(rsi_admit_put(&s, &sample, false, 8) == RS_NO_SPACE && calls == 16);
    s.options.gc_reserve_bytes = 4096;
    s.log.seg = 1;
    s.log.buffered = 0;
    available = need + 4095;
    uint64_t rejected = s.space.rejections;
    assert(rsi_admit_put(&s, &sample, true, 8) == RS_NO_SPACE);
    assert(s.space.available == available && s.space.rejections == rejected + 1);
    assert(!rsi_space(&s, true, need));
    available++;
    assert(!rsi_admit_put(&s, &sample, true, 8));
    assert(rsi_admit_put(&s, &sample, false, 8) == RS_NO_SPACE);
    available = need + s.space.reserve;
    assert(!rsi_admit_put(&s, &sample, false, 8));
    puts("PASS disk space admission");
}

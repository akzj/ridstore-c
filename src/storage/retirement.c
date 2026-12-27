#include "storage/retirement.h"
#include "storage/segment_cache.h"
#include "base/io.h"
#include <unistd.h>

/* An unlinked name may reappear after a crash until the directory is
 * durable. Keep the entry and the exact retry step until then. */
rs_result rsi_segment_retire(segment_directory *d, int dir, uint32_t id) {
    segment_entry *entry = rsi_segment_find(d, id);
    if (!entry || !entry->end || !entry->verified_empty || entry->pending ||
        (d->unlinked && d->unlinked != id))
        return RS_BUSY;
    if (!d->unlinked) {
        char path[32];
        rsi_segment_name(path, id);
        rs_test_point("before-unlink");
        if (rs_test_fail("segment-unlink") || unlinkat(dir, path, 0))
            return RS_IO;
        d->unlinked = id;
    }
    if (rs_test_fail("segment-dir-sync") || rsi_flush(dir))
        return RS_IO;
    d->unlinked = 0;
    rsi_segment_detach(d, entry);
    return RS_OK;
}

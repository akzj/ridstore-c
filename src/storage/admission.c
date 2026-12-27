#include "engine/internal.h"
#include "storage/admission.h"
#include "mapping/backend.h"
#include "base/codec.h"
#include "storage/manifest.h"
#include "storage/segment.h"

#include <stdlib.h>
#include <sys/statvfs.h>

/* A conservative admission check, never an assumption that a later write
 * must succeed. An admitted batch can finish its Commit. */
static rs_result check_space(rs_store *s, uint64_t keep, uint64_t need, uint64_t *usable) {
    struct statvfs st;
    rs_test_point("space-start");
    int rc = fstatvfs(s->dir, &st);
    rs_test_point("space-end");
    if (rc)
        return RS_IO;
    uint64_t unit = st.f_frsize ? st.f_frsize : st.f_bsize;
    if (!unit)
        return RS_IO;
    uint64_t available = st.f_bavail > UINT64_MAX / unit ? UINT64_MAX : st.f_bavail * unit;
    s->space.available = available;
    if (available < keep || available - keep < need) {
        s->space.rejections++;
        return RS_NO_SPACE;
    }
    *usable = available - keep;
    return RS_OK;
}

rs_result rsi_space(rs_store *s, bool maintenance, uint64_t bytes) {
    uint64_t unused;
    return check_space(s, maintenance ? 0 : s->space.reserve, bytes, &unused);
}

/* RESERVE and ABORT can grow the log even without any accepted changes. */
rs_result rsi_admit_control(rs_store *s, bool relocation, uint32_t type) {
    uint64_t keep = relocation ? s->options.gc_reserve_bytes : s->space.reserve;
    uint64_t need = s->log.buffered + rsi_span(type, 0) + SEAL_BYTES + 8192;
    uint64_t unused;
    return check_space(s, keep, need, &unused);
}

rs_result rsi_admit_change(rs_store *s, space_sample *sample, bool relocation, uint64_t put_bytes) {
    uint64_t changes = s->index.active.used + s->index.frozen.used + s->format.max_changes;
    uint64_t need = put_bytes + s->log.buffered +
                    rsi_backend_bytes(&s->index.base, changes) + CURRENT_BYTES + SEAL_BYTES + 8192 +
                    16ull * s->format.max_changes;
    if (relocation) {
        sample->remaining = 0;
        uint64_t unused;
        return check_space(s, s->options.gc_reserve_bytes, need, &unused);
    }

    /* Buffered bytes are charged on every change. Any write, rotation or snapshot
     * installation invalidates the estimate. A concurrent builder can consume
     * space independently, so sample each change while it runs. */
    if (sample->remaining && !s->maintenance.building && sample->writes == s->log.writes &&
        sample->segment == s->log.seg && sample->generation == s->index.base.generation &&
        need <= sample->ceiling) {
        sample->remaining--;
        return RS_OK;
    }
    sample->remaining = 0;
    uint64_t usable;
    rs_result e = check_space(s, s->space.reserve, need, &usable);
    if (e)
        return e;
    /* The margin controls reuse only. Low-space decisions always use a fresh reading. */
    const uint64_t margin = 1u << 20;
    if (!s->maintenance.building && usable - need >= margin)
        *sample = (space_sample){.ceiling = usable - margin,
                                 .writes = s->log.writes,
                                 .generation = s->index.base.generation,
                                 .segment = s->log.seg,
                                 .remaining = 127};
    return RS_OK;
}

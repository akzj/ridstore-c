#ifndef RSI_MAPPING_FILES_H
#define RSI_MAPPING_FILES_H
#include "mapping/backend.h"
#include <errno.h>
#include <unistd.h>

/* Used only after the backend has excluded all reachable generations.
 * A prior attempt may have removed part of a merged chain. */
static inline rs_result rsi_remove_generation(int dir, uint64_t generation) {
    char path[32];
    rsi_backend_name(path, generation);
    if (unlinkat(dir, path, 0) && errno != ENOENT)
        return RS_IO;
    return RS_OK;
}
#endif

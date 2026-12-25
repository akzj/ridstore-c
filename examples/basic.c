#include "ridstore.h"
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "usage: %s NEW_DIRECTORY\n", argv[0]);
        return 2;
    }
    rs_store *s = NULL;
    rs_batch *b = NULL;
    uint64_t id = 0, seq = 0;
    const char msg[] = "hello, ridstore";
    rs_result rc = rs_create(argv[1], &s);
    if (!rc)
        rc = rs_begin(s, &b);
    if (!rc)
        rc = rs_allocate(b, &id);
    if (!rc)
        rc = rs_put(b, id, msg, sizeof msg);
    if (!rc)
        rc = rs_commit(b, &seq);
    else if (b)
        rs_abort(b);
    if (!rc)
        rc = rs_checkpoint(s);
    if (s)
        rs_close(s);
    if (!rc)
        rc = rs_verify(argv[1]);
    if (!rc) {
        rc = rs_open(argv[1], &s);
        if (!rc) {
            char buf[64];
            size_t n = sizeof buf;
            rc = rs_get(s, id, buf, &n, NULL);
            if (!rc && (n != sizeof msg || memcmp(msg, buf, n)))
                rc = RS_CORRUPT;
            if (!rc)
                printf("RID=%" PRIu64 " CommitSeq=%" PRIu64 " Value=%s\n", id, seq, buf);
            rs_close(s);
        }
    }
    if (rc)
        fprintf(stderr, "ridstore error %d\n", rc);
    return rc ? 1 : 0;
}

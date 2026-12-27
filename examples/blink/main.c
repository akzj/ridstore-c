#include "blink.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int number(const char *text, uint64_t *out) {
    if (*text < '0' || *text > '9')
        return 0;
    char *end;
    errno = 0;
    uintmax_t n = strtoumax(text, &end, 10);
    if (errno || *end || n > UINT64_MAX)
        return 0;
    *out = n;
    return 1;
}

static rs_result print_pair(void *ctx, uint64_t key, uint64_t value) {
    (void)ctx;
    return printf("%" PRIu64 "\t%" PRIu64 "\n", key, value) < 0 ? RS_IO : RS_OK;
}

enum command { INIT, GET, PUT, INC, DEL, SCAN, CHECK, CHECKPOINT, GC, VERIFY };
static const struct {
    const char *name;
    int args;
} commands[] = {{"init", 0}, {"get", 1}, {"put", 2}, {"inc", 1}, {"del", 1},
                {"scan", 2}, {"check", 0}, {"checkpoint", 0}, {"gc", 0}, {"verify", 0}};

static rs_result execute(rs_store *s, enum command cmd, uint64_t key, uint64_t value) {
    rs_result e;
    switch (cmd) {
    case INIT:
        return blink_init(s);
    case GET:
        e = blink_get(s, key, &value);
        return e ? e : print_pair(NULL, key, value);
    case PUT:
        return blink_put(s, key, value);
    case INC:
        return blink_inc(s, key);
    case DEL:
        return blink_delete(s, key);
    case SCAN:
        return blink_scan(s, key, value, print_pair, NULL);
    case CHECK: {
        blink_stats st;
        e = blink_check(s, &st);
        if (!e)
            printf("height=%u pages=%" PRIu64 " keys=%" PRIu64 "\n", st.height, st.pages, st.keys);
        return e;
    }
    case CHECKPOINT:
        return rs_checkpoint(s);
    case GC: {
        uint32_t retired;
        e = rs_compact(s, &retired);
        if (e == RS_NOT_FOUND) {
            puts("no eligible segment");
            return RS_OK;
        }
        if (!e)
            printf("retired=%" PRIu32 "\n", retired);
        return e;
    }
    default:
        return RS_INVALID;
    }
}

int main(int argc, char **argv) {
    unsigned cmd = 0;
    size_t count = sizeof commands / sizeof commands[0];
    while (argc >= 3 && cmd < count && strcmp(commands[cmd].name, argv[2]))
        cmd++;
    uint64_t key = 0, value = 0;
    if (argc < 3 || cmd == count || argc != commands[cmd].args + 3 ||
        (argc >= 4 && !number(argv[3], &key)) || (argc == 5 && !number(argv[4], &value)) ||
        (cmd == SCAN && key > value)) {
        fprintf(stderr, "usage: %s DIR {init|get K|put K V|inc K|del K|scan LO HI|check|checkpoint|gc|verify}\n", argv[0]);
        return 2;
    }
    rs_result e;
    if (cmd == VERIFY) {
        e = rs_verify(argv[1]);
    } else {
        rs_store *s;
        rs_options o = rs_defaults();
        o.maintenance_ms = 0;
        e = cmd == INIT ? rs_create_ex(argv[1], &o, &s) : rs_open_ex(argv[1], &o, &s);
        if (!e) {
            e = execute(s, cmd, key, value);
            rs_result closed = rs_close(s);
            if (closed && e != RS_UNKNOWN)
                e = closed;
        }
    }
    if (e == RS_NOT_FOUND)
        fprintf(stderr, "key not found\n");
    else if (e == RS_UNKNOWN)
        fprintf(stderr, "commit outcome unknown, reopen and check before retrying\n");
    else if (e)
        fprintf(stderr, "ridstore error %d\n", e);
    return e ? 1 : 0;
}

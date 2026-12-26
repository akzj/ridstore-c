#include "base/codec.h"
#include "engine/internal.h"
#include "storage/segment.h"
#include <assert.h>
#include <stdbool.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

#define OK(expr) assert((expr) == RS_OK)
static void raw(const char *path, uint8_t *p, size_t n) {
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    assert(fd >= 0 && write(fd, p, n) == (ssize_t)n && !close(fd));
}
static void save(const char *path, uint8_t *p, size_t n) {
    rsi_set32(p + n - 4, rsi_crc(p, n - 4));
    raw(path, p, n);
}
static size_t load(const char *path, uint8_t *p, size_t cap) {
    int fd = open(path, O_RDONLY);
    assert(fd >= 0);
    ssize_t n = read(fd, p, cap);
    assert(n > 0 && !close(fd));
    return (size_t)n;
}
static void corrupt(uint8_t *p, size_t n, size_t offset, uint32_t bad) {
    uint32_t original = rsi_u32(p + offset);
    rsi_set32(p + offset, bad);
    save("CURRENT", p, n);
    rs_store *s = NULL;
    assert(rs_verify(".") == RS_CORRUPT);
    assert(rs_open(".", &s) == RS_CORRUPT && !s);
    rsi_set32(p + offset, original);
}
/* A checkpoint of an empty store is a valid cut after an arbitrary
 * retired prefix. No Put, mapping address or record CRC needs rebasing. */
static void exercise(const char *path, uint32_t high, bool dense) {
    rs_store *s;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    o.memory_limit = 2u << 20;
    o.queue_bytes = 256u << 10;
    OK(rs_create_ex(path, &o, &s));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    assert(!chdir(path));
    uint8_t p[1024] = {0}, h[64];
    assert(load("CURRENT", p, sizeof p) == 92 && !memcmp(p, RSI_FORMAT_TAG "04", 8));
    assert(load("seg-00000001", h, sizeof h) == 64);
    rsi_set32(h + 12, high);
    char name[32];
    snprintf(name, sizeof name, "seg-%08x", high);
    save(name, h, sizeof h);
    rsi_set32(p + 36, high);
    rsi_set64(p + 60, rsi_address(high, 64));
    memset(p + 84, 0, sizeof p - 84);
    memcpy(p, RSI_FORMAT_TAG "02", 8);
    if (dense)
        save("CURRENT", p, 88 + 4 * high);
    else {
        memcpy(p, RSI_FORMAT_TAG "03", 8);
        rsi_set32(p + 84, high);
        corrupt(p, 96, 84, 0);
        corrupt(p, 96, 88, 65);
        corrupt(p, 96, 84, high + 1);
        uint8_t bad[112] = {0};
        memcpy(bad, p, 88);
        rsi_set32(bad + 36, high + 2);
        rsi_set32(bad + 88, 64);
        rsi_set32(bad + 92, high + 1);
        rsi_set32(bad + 96, 64);
        rsi_set32(bad + 100, high + 2);
        corrupt(bad, 112, 92, high);
        corrupt(bad, 112, 104, 64);
        corrupt(bad, 112, 88, 65);
        rsi_set32(bad + 92, high + 2);
        corrupt(bad, 104, 96, 0);
        save("CURRENT", p, 96);
    }
    OK(rs_verify("."));
    uint8_t original[1024];
    size_t bytes = dense ? 88 + 4 * high : 96;
    assert(load("CURRENT", original, sizeof original) == bytes && !memcmp(p, original, bytes));
    assert(!access("seg-00000001", F_OK));
    OK(rs_open_ex(".", &o, &s));
    assert(access("seg-00000001", F_OK));
    assert(load("CURRENT", p, sizeof p) == 92 && !memcmp(p, RSI_FORMAT_TAG "04", 8));
    assert(rsi_u32(p + 84) == high - 1);
    rs_batch *b;
    uint64_t id;
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    uint8_t payload[256] = {17};
    OK(rs_put(b, id, payload, sizeof payload));
    OK(rs_commit(b, NULL));
    OK(rs_close(s));
    OK(rs_verify("."));
    uint8_t now[1024];
    assert(load("CURRENT", now, sizeof now) == 92 && !memcmp(now, p, 92));
    corrupt(p, 92, 84, high);
    corrupt(p, 92, 36, high - 1);
    save("CURRENT", p, 92);
    for (unsigned i = 1; i <= 2; i++) {
        snprintf(name, sizeof name, "seg-%08x", high + i);
        assert(!rename(name, "missing"));
        assert(rs_verify(".") == RS_CORRUPT);
        assert(rs_open(".", &s) == RS_CORRUPT && !s);
        assert(!rename("missing", name));
    }
    OK(rs_open_ex(".", &o, &s));
    uint32_t retired;
    OK(rs_compact(s, &retired));
    assert(retired == high);
    OK(rs_close(s));
    OK(rs_verify("."));
    OK(rs_open_ex(".", &o, &s));
    uint8_t data[256];
    size_t len = sizeof data;
    OK(rs_get(s, id, data, &len, NULL));
    assert(len == sizeof data && !memcmp(data, payload, len));
    rs_stats st;
    OK(rs_status(s, &st));
    assert(st.active_segment == high + 2 && st.sealed_segments == 1 &&
           st.memory_bytes < o.memory_limit);
    OK(rs_close(s));
    assert(!chdir(".."));
}
static void seals(void) {
    rs_store *s;
    rs_batch *b;
    rs_options o = rs_defaults();
    o.maintenance_ms = 0;
    OK(rs_create_ex("links", &o, &s));
    OK(rs_begin(s, &b));
    uint64_t rid;
    OK(rs_allocate(b, &rid));
    uint8_t value[256] = {0};
    /* The payload itself ends with a perfectly plausible link. */
    rsi_segment_seal(&s->format, 2, 336, value + 240);
    OK(rs_put(b, rid, value, sizeof value));
    OK(rs_commit(b, NULL));
    OK(rs_close(s));
    assert(!chdir("links"));
    const char *second = "seg-00000002", *third = "seg-00000003";
    uint8_t full[512], tail[512], buf[512];
    size_t n = load(second, full, sizeof full), m = load(third, tail, sizeof tail);
    assert(n == 368 && m > 64);
    for (size_t i = 352; i < n; i++) {
        full[i] ^= 1;
        raw(second, full, n);
        assert(rs_verify(".") == RS_CORRUPT);
        assert(rs_open(".", &s) == RS_CORRUPT && !s);
        full[i] ^= 1;
    }
    raw(second, full, 352);
    assert(rs_open(".", &s) == RS_CORRUPT && !s);
    assert(load(third, buf, sizeof buf) == m && !memcmp(tail, buf, m));
    for (size_t i = 0; i < 16; i++) {
        raw(second, full, 352 + i);
        raw(third, tail, i == 0 ? 0 : 64);
        assert(rs_verify(".") == (i ? RS_CORRUPT : RS_OK));
        assert(!access(third, F_OK));
        OK(rs_open_ex(".", &o, &s));
        rs_stats st;
        OK(rs_status(s, &st));
        assert(st.active_segment == 2 && !st.commit_seq);
        OK(rs_close(s));
        assert(access(third, F_OK));
        assert(load(second, buf, sizeof buf) == 352 && !memcmp(full, buf, 352));
        OK(rs_verify("."));
    }
    raw(second, full, n);
    raw(third, tail, m);
    OK(rs_open_ex(".", &o, &s));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    full[n - 1] ^= 1;
    raw(second, full, n);
    assert(rs_open(".", &s) == RS_CORRUPT && !s);
    assert(!chdir(".."));
}
int main(int argc, char **argv) {
    assert(argc == 2 && !chdir(argv[1]));
    alarm(20);
    seals();
    exercise("dense", 100, true);
    exercise("sparse", UINT32_MAX - 2, false);
    puts("sparse PASS: migration, high IDs, malformed manifests and retirement");
}

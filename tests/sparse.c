#include "base/codec.h"
#include "engine/internal.h"
#include <assert.h>
#include <stdbool.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

#define OK(expr) assert((expr) == RS_OK)
static void save(const char *path, uint8_t *p, size_t n) {
    rsi_set32(p + n - 4, rsi_crc(p, n - 4));
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    assert(fd >= 0 && write(fd, p, n) == (ssize_t)n && !close(fd));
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
    OK(rs_create_ex(path, &o, &s));
    OK(rs_checkpoint(s));
    OK(rs_close(s));
    assert(!chdir(path));
    uint8_t p[1024] = {0}, h[64];
    assert(load("CURRENT", p, sizeof p) == 92 && !memcmp(p, RSI_FORMAT_TAG "02", 8));
    assert(load("seg-00000001", h, sizeof h) == 64);
    rsi_set32(h + 12, high);
    char name[32];
    snprintf(name, sizeof name, "seg-%08x", high);
    save(name, h, sizeof h);
    rsi_set32(p + 36, high);
    rsi_set64(p + 60, rsi_address(high, 64));
    memset(p + 84, 0, sizeof p - 84);
    if (dense)
        save("CURRENT", p, 88 + 4 * high);
    else {
        memcpy(p, RSI_FORMAT_TAG "03", 8);
        rsi_set32(p + 84, high);
        save("CURRENT", p, 96);
    }
    OK(rs_verify("."));
    assert(!access("seg-00000001", F_OK));
    OK(rs_open_ex(".", &o, &s));
    assert(access("seg-00000001", F_OK));
    OK(rs_checkpoint(s));
    assert(load("CURRENT", p, sizeof p) == 96 && !memcmp(p, RSI_FORMAT_TAG "03", 8));
    rs_batch *b;
    uint64_t id;
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &id));
    uint8_t payload[256] = {17};
    OK(rs_put(b, id, payload, sizeof payload));
    OK(rs_commit(b, NULL));
    OK(rs_close(s));
    OK(rs_verify("."));
    size_t n = load("CURRENT", p, sizeof p);
    assert(n == 112 && rsi_u32(p + 36) == high + 2);
    corrupt(p, n, 84, 0);
    corrupt(p, n, 92, high);
    corrupt(p, n, 88, 65);
    corrupt(p, n, 104, 64);
    corrupt(p, n, 100, high + 3);
    /* Drop the middle entry, but preserve length alignment and checksum. */
    uint8_t gap[104];
    memcpy(gap, p, 92);
    memcpy(gap + 92, p + 100, 8);
    save("CURRENT", gap, sizeof gap);
    assert(rs_verify(".") == RS_CORRUPT);
    save("CURRENT", p, n);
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
int main(int argc, char **argv) {
    assert(argc == 2 && !chdir(argv[1]));
    alarm(20);
    exercise("dense", 100, true);
    exercise("sparse", UINT32_MAX - 2, false);
    puts("sparse PASS: migration, high IDs, malformed manifests and retirement");
}

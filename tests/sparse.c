#include "base/codec.h"
#include "engine/internal.h"
#include "storage/segment.h"
#include <assert.h>
#include <stdbool.h>
#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>

#define OK(expr) assert((expr) == RS_OK)
static void raw(const char *path, const uint8_t *p, size_t n) {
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
    /* A stale legacy manifest must not authorize discarding a successor
     * with records, a foreign header, or an unexplained gap. */
    char next[32], later[32];
    rsi_segment_name(next, high + 1);
    rsi_segment_name(later, high + 2);
    uint8_t extra[SEG_HEADER + 1] = {0}, check[1024];
    memcpy(extra, h, SEG_HEADER);
    rsi_set32(extra + 12, high + 1);
    rsi_set32(extra + 60, rsi_crc(extra, 60));
    for (unsigned i = 0; i < 3; i++) {
        const char *file = i == 2 ? later : next;
        size_t len = i ? SEG_HEADER : sizeof extra;
        const uint8_t *expected = i == 1 ? h : extra;
        raw(file, expected, len);
        if (i == 2) {
            /* Even a repairable one-byte tail must survive a failed preflight. */
            uint8_t short_tail[SEG_HEADER + 1] = {0};
            memcpy(short_tail, h, SEG_HEADER);
            raw(name, short_tail, sizeof short_tail);
        }
        assert(rs_open_ex(".", &o, &s) == RS_CORRUPT && !s);
        assert(rs_verify(".") == RS_CORRUPT);
        assert(load(file, check, sizeof check) == len && !memcmp(check, expected, len));
        assert(load("CURRENT", check, sizeof check) == bytes && !memcmp(check, original, bytes));
        assert(!access("seg-00000001", F_OK));
        assert(!unlink(file));
        if (i == 2) {
            assert(load(name, check, sizeof check) == SEG_HEADER + 1);
            raw(name, h, SEG_HEADER);
        }
    }
    /* A retired name alone does not establish store identity. */
    uint8_t old[SEG_HEADER], foreign[SEG_HEADER];
    assert(load("seg-00000001", old, sizeof old) == SEG_HEADER);
    memcpy(foreign, old, SEG_HEADER);
    foreign[16] ^= 1;
    save("seg-00000001", foreign, SEG_HEADER);
    assert(rs_verify(".") == RS_CORRUPT);
    assert(rs_open_ex(".", &o, &s) == RS_CORRUPT && !s);
    assert(load("seg-00000001", check, sizeof check) == SEG_HEADER &&
           !memcmp(check, foreign, SEG_HEADER));
    raw("seg-00000001", old, SEG_HEADER);
    raw(next, extra, dense ? 17 : SEG_HEADER);
    OK(rs_verify("."));
    assert(!access(next, F_OK));
    OK(rs_open_ex(".", &o, &s));
    assert(access(next, F_OK));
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
static void reject_image(const char *file, uint8_t *image, size_t size) {
    raw(file, image, size);
    rs_store *s;
    assert(rs_verify(".") == RS_CORRUPT);
    assert(rs_open(".", &s) == RS_CORRUPT && !s);
    uint8_t after[512];
    assert(load(file, after, sizeof after) == size && !memcmp(image, after, size));
}

/* Full headers here have valid CRCs. Their semantics contradict the
 * recovered state even though the write stops before the frame ends. */
static void short_tails(void) {
    rs_store *s;
    rs_batch *b;
    uint64_t rid;
    OK(rs_create("short", &s));
    OK(rs_begin(s, &b));
    OK(rs_allocate(b, &rid));
    uint64_t bid = rs_batch_id(b);
    OK(rs_abort(b));
    uint64_t high = s->ids.bid_high, rid_high = s->ids.rid_high;
    OK(rs_close(s));
    assert(!chdir("short"));
    uint8_t image[512], data[16] = {1};
    const char *file = "seg-00000001";
    size_t end = load(file, image, sizeof image);
    /* Each prefix of the two actual reservations and the Abort must
     * recover exactly up to the preceding complete record. */
    assert(end == SEG_HEADER + 2 * HEADER + rsi_header_size(ABORT));
    for (size_t cut = SEG_HEADER + 1; cut < end; cut++) {
        raw(file, image, cut);
        OK(rs_open(".", &s));
        OK(rs_close(s));
        size_t expected = SEG_HEADER + (cut - SEG_HEADER) / HEADER * HEADER;
        uint8_t after[512];
        assert(load(file, after, sizeof after) == expected && !memcmp(image, after, expected));
    }
    uint8_t *p = image + end;
    uint64_t addr = rsi_address(1, (uint32_t)end);
    rsi_set32(p, UINT32_MAX);
    reject_image(file, image, end + 4);
    rsi_set32(p, 16);
    rsi_set32(p + 4, 99);
    reject_image(file, image, end + 5);
    rsi_set32(p + 4, ABORT);
    reject_image(file, image, end + 8);
    rsi_set32(p, 17);
    rsi_set32(p + 4, COMMIT);
    reject_image(file, image, end + 20);
    record_payload payload = {.bytes = data};
    rsi_encode(p, addr, (record){COMMIT, 16, bid + 1, 2}, payload);
    reject_image(file, image, end + 25);
    reject_image(file, image, end + HEADER);
    rsi_encode(p, addr, (record){PUT, 1, high + 1, rid}, payload);
    reject_image(file, image, end + 24);
    rsi_encode(p, addr, (record){PUT, 1, bid + 1, rid_high + 1}, payload);
    reject_image(file, image, end + HEADER);
    rsi_encode(p, addr, (record){PUT, 1, bid + 1, rid}, payload);
    p[HEADER] = 2; /* Complete corrupt value with missing alignment padding. */
    reject_image(file, image, end + HEADER + 1);
    p[HEADER] = 1;
    raw(file, image, end + HEADER + 1);
    OK(rs_open(".", &s));
    OK(rs_close(s));
    assert(load(file, image, sizeof image) == end);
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
    assert(n == 368 && m == SEG_HEADER + HEADER + CHANGE_BYTES);
    /* The Commit lives in segment 3, its Put in segment 2. Recompute
     * both CRCs so these exercise replay's semantic checks. */
    uint64_t addr = rsi_address(3, SEG_HEADER);
    record commit;
    OK(rsi_decode(tail + SEG_HEADER, addr, &commit));
    assert(commit.type == COMMIT && commit.arg == 1);
    for (unsigned i = 0; i < 5; i++) {
        memcpy(buf, tail, m);
        uint8_t *pair = buf + SEG_HEADER + HEADER;
        record bad = commit;
        switch (i) {
        case 0: bad.arg++; break;
        case 1: bad.batch++; break;
        case 2: rsi_set64(pair, rid + 1); break;
        case 3: rsi_set64(pair + 8, addr); break;
        case 4: rsi_set64(pair + 8, rsi_address(2, 352)); break;
        }
        rsi_encode(buf + SEG_HEADER, addr, bad, (record_payload){.bytes = pair});
        reject_image(third, buf, m);
    }
    raw(third, tail, m);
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
    /* A full segment cannot start another record. Even a short
     * suffix must match the exact seal prefix before removing the orphan. */
    raw(third, tail, SEG_HEADER);
    full[360] ^= 1;
    reject_image(second, full, 361);
    full[360] ^= 1;
    assert(load(third, buf, sizeof buf) == SEG_HEADER && !memcmp(tail, buf, SEG_HEADER));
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
    short_tails();
    seals();
    exercise("dense", 100, true);
    exercise("sparse", UINT32_MAX - 2, false);
    puts("sparse PASS: short tails, cross-segment replay, migration, high IDs and retirement");
}

/* This executable links only base/ and mapping/. The test owns the cut
 * metadata normally stored in CURRENT. No writer, segment, or store exists. */
#include "base/codec.h"
#include "base/io.h"
#include "mapping/mapping.h"
#ifdef RSI_LSM
#include "mapping/runs.h"
#endif
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#define CHECK(x)                                                                                   \
    do {                                                                                           \
        if (!(x)) {                                                                                \
            fprintf(stderr, "%d: %s\n", __LINE__, #x);                                             \
            abort();                                                                               \
        }                                                                                          \
    } while (0)
#define OK(x) CHECK((x) == RS_OK)
static const uint8_t uuid[16] = "isolated";
enum { LIMIT = 4096, READS = 100000 };
static uint64_t address(uint64_t id) {
    return 64 + id * 8;
}
static void apply(mapping *m, uint64_t id, uint64_t addr) {
    uint8_t pair[16];
    rsi_set64(pair, id);
    rsi_set64(pair + 8, addr);
    OK(rsi_mapping_reserve(m, 1, LIMIT));
    rsi_mapping_apply(m, pair, sizeof pair);
}
static void expect(mapping *m, uint64_t id, uint64_t expected) {
    uint64_t got = UINT64_MAX;
    OK(rsi_mapping_get(m, id, &got));
    CHECK(got == expected);
}
static map_candidate freeze(mapping *m, uint64_t high) {
    map_candidate c = {.next = {.cut = UINT64_MAX, .reserved_rid = high}};
    OK(rsi_mapping_prepare(m, &c));
    rsi_mapping_freeze(m);
    return c;
}
static void save(mapping *m, uint64_t high) {
    map_candidate c = freeze(m, high);
    OK(rsi_mapping_build(m, &c, 0));
    rsi_mapping_publish(m, &c);
}
static void load(mapping *m, uint64_t count) {
    uint8_t buf[16 * LIMIT];
    for (uint64_t offset = 0; offset < count;) {
        uint32_t n = count - offset < LIMIT ? (uint32_t)(count - offset) : LIMIT;
        for (unsigned i = 0; i < n; i++) {
            uint64_t id = offset + i + 1;
            rsi_set64(buf + i * 16, id);
            rsi_set64(buf + i * 16 + 8, address(id));
        }
        OK(rsi_mapping_reserve(m, n, LIMIT));
        rsi_mapping_apply(m, buf, 16 * n);
        offset += n;
        if (m->active.used >= 65536 || offset == count)
            save(m, count);
    }
}
static rs_result audit(void *ctx, uint64_t id, uint64_t addr) {
    uint64_t *seen = ctx;
    CHECK(id == *seen + 2);
    CHECK(addr == (id == 2 ? 88 : address(id)));
    (*seen)++;
    return RS_OK;
}
/* One slot forces collisions. No fill may overwrite a borrowed page,
 * even if a competing point lookup bypasses the busy slot. */
static void borrowed_page(int dir) {
    memory_budget budget = {.limit = 16384};
    mapping m;
    rsi_mapping_init(&m, dir, uuid, &budget);
    rsi_cache_init(&m, 2 * PAGE);
    CHECK(m.cache_slots == 1);
    uint8_t data[PAGE] = {1};
    rsi_cache_put(&m, 1, 0, data);
    page_view held, other;
    CHECK(rsi_cache_acquire(&m, 1, 0, &held));
    CHECK(!rsi_cache_acquire(&m, 1, 0, &other));
    data[0] = 2;
    rsi_cache_put(&m, 2, 0, data);
    CHECK(held.data[0] == 1);
    rsi_cache_release(&m, held);
    CHECK(!rsi_cache_acquire(&m, 2, 0, &other));
    rsi_cache_put(&m, 2, 0, data);
    CHECK(!rsi_cache_acquire(&m, 1, 0, &other));
    CHECK(rsi_cache_acquire(&m, 2, 0, &other));
    CHECK(other.data[0] == 2);
    rsi_cache_release(&m, other);
    CHECK(atomic_load(&m.mapping_hits) == 2 && atomic_load(&m.mapping_misses) == 3);
    rsi_mapping_destroy(&m);
    CHECK(!atomic_load(&budget.bytes));
}

/* Leave enough space for a 16-page output buffer and the initial
 * fences, but not for growth while the buffer holds pending pages. */
static void tight_build(int dir) {
    memory_budget budget = {.limit = 8u << 20};
    mapping m;
    rsi_mapping_init(&m, dir, uuid, &budget);
    for (uint64_t i = 1; i <= LIMIT; i++)
        apply(&m, i * 16, address(i));
    map_candidate c = freeze(&m, LIMIT * 16);
    budget.limit = atomic_load(&budget.bytes) + SNAPSHOT_BATCH_PAGES * PAGE + 160;
    OK(rsi_mapping_build(&m, &c, 0));
    rsi_mapping_publish(&m, &c);
    for (uint64_t i = 1; i <= LIMIT; i++)
        expect(&m, i * 16, address(i));
#ifdef RSI_LSM
    /* The incremental run can fit a Bloom filter or its index, not both. */
    budget.limit = 8u << 20;
    for (uint64_t i = 1; i <= 512; i++)
        apply(&m, i * 16, address(i + 1));
    c = freeze(&m, LIMIT * 16);
    budget.limit = atomic_load(&budget.bytes) + 832;
    OK(rsi_mapping_build(&m, &c, 0));
    rsi_mapping_publish(&m, &c);
    for (uint64_t i = 1; i <= LIMIT; i++)
        expect(&m, i * 16, address(i + (i <= 512)));
    /* Reopen with room for both directories, but not for the newest
     * run's filter as well. The older run must remain readable. */
    uint64_t generation = m.base.generation, covered = m.base.covered;
    rsi_mapping_destroy(&m);
    CHECK(!atomic_load(&budget.bytes));
    budget.limit = sizeof(run_set) + 1024;
    rsi_mapping_init(&m, dir, uuid, &budget);
    m.base.generation = generation;
    m.seq = m.base.covered = covered;
    m.base.reserved_rid = LIMIT * 16;
    m.base.cut = UINT64_MAX;
    OK(rsi_backend_open(&m, NULL, NULL));
    CHECK(m.base.live == LIMIT && !m.base.set->files[0].filters);
    for (uint64_t i = 1; i <= LIMIT; i++)
        expect(&m, i * 16, address(i + (i <= 512)));
    /* Force the first replay allocation to fail. With no headroom,
     * dropping a three-page filter still cannot fit a 64-slot delta.
     * With room for the slots alone it also pays the allocation header. */
    for (unsigned retry = 0; retry < 2; retry++) {
        rsi_mapping_destroy(&m);
        CHECK(!atomic_load(&budget.bytes));
        budget.limit = 8u << 20;
        rsi_mapping_init(&m, dir, uuid, &budget);
        m.base.generation = generation;
        m.seq = m.base.covered = covered;
        m.base.reserved_rid = LIMIT * 16;
        m.base.cut = UINT64_MAX;
        OK(rsi_backend_open(&m, NULL, NULL));
        CHECK(m.base.set->files[0].filters);
        budget.limit = atomic_load(&budget.bytes) + retry * 64 * sizeof(entry);
        uint8_t deletion[CHANGE_BYTES] = {0};
        rsi_set64(deletion, 16);
        rs_result e = rsi_mapping_replay(&m, deletion, sizeof deletion, LIMIT);
        CHECK(e == (retry ? RS_OK : RS_NOMEM));
        CHECK(!m.base.set->files[0].filters && m.seq == covered + retry);
        CHECK(m.active.used == retry && atomic_load(&budget.bytes) <= budget.limit);
        expect(&m, 16, retry ? 0 : address(2));
        expect(&m, LIMIT * 16, address(LIMIT));
    }
#endif
    rsi_mapping_destroy(&m);
    CHECK(!atomic_load(&budget.bytes));
}

int main(int argc, char **argv) {
    CHECK(argc == 3);
    char *end;
    uint64_t count = strtoull(argv[2], &end, 10);
    CHECK(!*end && count >= 4096 && count <= 100000000);
    int dir = open(argv[1], O_RDONLY | O_DIRECTORY);
    CHECK(dir >= 0);
    borrowed_page(dir);
    tight_build(dir);
    memory_budget budget = {.limit = 1};
    mapping m;
    rsi_mapping_init(&m, dir, uuid, &budget);
    CHECK(rsi_mapping_reserve(&m, 1, LIMIT) == RS_NOMEM);
    CHECK(rsi_mapping_reserve(&m, LIMIT + 1, LIMIT) == RS_LIMIT);
    budget.limit = 64u << 20;
    load(&m, count);
    apply(&m, 1, 96);
    map_candidate c = freeze(&m, count);
    expect(&m, 1, 96);
    apply(&m, 1, 0);
    apply(&m, 2, 88);
    expect(&m, 1, 0);
    OK(rsi_mapping_build(&m, &c, 0));
    rsi_mapping_publish(&m, &c);
    expect(&m, 1, 0);
    expect(&m, 2, 88);
    for (unsigned i = 0; i < 10; i++)
        save(&m, count);
    /* Build a newer candidate but model a crash before installing the cut. */
    uint64_t generation = m.base.generation, seq = m.base.covered;
    apply(&m, 2, 0);
    c = freeze(&m, count);
    OK(rsi_mapping_build(&m, &c, 0));
    rsi_mapping_discard(&c);
    rsi_mapping_destroy(&m);
    CHECK(!atomic_load(&budget.bytes));
    rsi_mapping_init(&m, dir, uuid, &budget);
    m.base.generation = generation;
    m.seq = m.base.covered = seq;
    m.base.reserved_rid = count;
    m.base.cut = UINT64_MAX;
    uint64_t seen = 0;
    OK(rsi_backend_open(&m, audit, &seen));
    CHECK(seen == count - 1);
    OK(rsi_backend_cleanup(&m));
    expect(&m, 1, 0);
    expect(&m, 2, 88);
    uint32_t seed = 123;
    uint64_t t = rsi_now_ns();
    for (unsigned i = 0; i < READS; i++) {
        seed = seed * 1664525u + 1013904223u;
        uint64_t id = 1 + ((uint64_t)seed * count >> 32);
        expect(&m, id, id == 1 ? 0 : id == 2 ? 88 : address(id));
    }
    double ns = (double)rsi_elapsed_ns(t) / READS;
    printf("PASS %s mapping-only records=%" PRIu64 " ns/query=%.1f heap=%zu\n", RSI_FORMAT_TAG,
           count, ns, atomic_load(&budget.bytes));
    rsi_mapping_destroy(&m);
    CHECK(!atomic_load(&budget.bytes));
    CHECK(!close(dir));
}

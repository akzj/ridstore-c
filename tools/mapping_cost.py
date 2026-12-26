"""Encoded mapping bytes for dense RIDs 1..N, replacing existing addresses only."""
from random import Random


def ceildiv(n, width):
    return (n + width - 1) // width


def go_node(level, entries):
    width = 8 if level else 12
    if entries >= 504:
        return 64 + 512 * width
    return ceildiv(128 + entries * width, 8) * 8


def go_tree(n, ids=None):
    # RID zero is absent. Above leaf level child zero is present.
    last = n
    touched = None if ids is None else set(ids)
    total = 0
    for level in range(8):
        last_node = last // 512
        if touched is None:
            nodes = range(last_node + 1)
        else:
            touched = {i // 512 for i in touched}
            nodes = touched
        for node in nodes:
            count = min(512, last + 1 - node * 512)
            if level == 0 and node == 0:
                count -= 1
            total += go_node(level, count)
        last = last_node
    return total


def paged(n, ids=None):
    # Prototype: 504 addresses per leaf, 504 leaf pointers per directory page.
    # The root is a packed list of (group id, page address) with a 64-byte header.
    leaves = ceildiv(n, 504)
    groups = ceildiv(leaves, 504)
    if ids is None:
        changed, parents = leaves, groups
    else:
        dirty = {(rid - 1) // 504 for rid in ids}
        changed, parents = len(dirty), len({i // 504 for i in dirty})
    return (changed + parents) * 4096 + 64 + 16 * groups


def large(n, ids=None):
    # Optimistic payload only, excluding all metadata.
    blocks = ceildiv(n, 65536) if ids is None else len({(rid - 1) // 65536 for rid in ids})
    return blocks * 524288


def current(n, ids=None):
    pages = ceildiv(n, 255)
    if ids is not None:
        dirty = {(rid - 1) // 255 for rid in ids}
        runs = sum(i - 1 not in dirty for i in dirty)
        if pages >= 16 and len(dirty) <= pages // 8 and runs <= 1 + pages // 128:
            pages = len(dirty)
    return 64 + pages * 4096


def main():
    assert go_tree(1) == 144 + 7 * 136
    assert go_tree(512) == 6208 + 144 + 144 + 6 * 136
    assert paged(504) == 8272 and paged(505) == 12368
    assert current(256) == 8256 and large(65537) == 1048576
    n = 100_000_000
    print("workload,current_clone,go_radix,large_payload,paged")
    for name, ids in [
        ("live", None),
        ("one", [1]),
        ("adjacent", range(1, 4097)),
        ("random", Random(42).sample(range(1, n + 1), 4096)),
        ("random64k", Random(42).sample(range(1, n + 1), 65536)),
    ]:
        print(name, *(fn(n, ids) for fn in (current, go_tree, large, paged)), sep=",")


if __name__ == "__main__":
    main()

"""Replay observed POSIX operations into small possible post-crash directories."""

import itertools
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

if not __debug__:
    raise RuntimeError("Crash checks require Python assertions")

DRIVER = Path(sys.argv[1]).resolve()
FIXED = {"snapshot": b"RIDLOG04", "radix": b"RIDRDX04", "lsm": b"RIDLSM04"}[
    sys.argv[2] if len(sys.argv) > 2 else "snapshot"]


def run(root, *args):
    result = subprocess.run([DRIVER, *args], cwd=root, text=True, capture_output=True, timeout=20)
    if result.returncode:
        raise RuntimeError(f"{args}: {result.stderr.strip()}")
    return result.stdout.splitlines()


def materialize(root, image):
    db = root / "db"
    db.mkdir()
    for name, data in image:
        (db / name).write_bytes(data)
    return db


def trace(scenario, image=()):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        initial = {}
        if image:
            db = materialize(root, image)
            initial = {p.name: str(p.stat().st_ino) for p in db.iterdir()}
        events = run(root, scenario)
        final = {p.name: p.read_bytes() for p in (root / "db").iterdir()}
        return initial, events, final


def names(mapping):
    return tuple(sorted(mapping.items()))


class Disk:
    """File data and directory entries reach stable storage independently."""

    def __init__(self, initial, image):
        self.ids = {i: i for i in initial.values()}
        self.tails = {}
        self.live = initial.copy()
        self.directories = {names(initial)}
        self.contents = {initial[k]: data for k, data in image}
        self.versions = {ino: {(data, False)} for ino, data in self.contents.items()}
        self.parent = bool(initial)

    def namespace(self, op, src, dest=None):
        # A rename has one indivisible result. Its source can have been
        # created since the last directory sync. Keep the actual source inode.
        ino = self.live.get(src)
        if op == "create":
            assert src not in self.live
            # An unlinked inode number may be reused before a directory sync.
            self.ids[dest] = len(self.contents)
            dest = self.ids[dest]
            self.contents[dest] = b""
            self.versions[dest] = {(b"", False)}

        def apply(d):
            if op == "create":
                d[src] = dest
            else:
                d.pop(src, None)
                if op == "rename":
                    d[dest] = ino
            return d

        apply(self.live)
        self.directories |= {names(apply(dict(d))) for d in self.directories.copy()}

    def event(self, op, *args):
        if op in ("write", "sync", "truncate"):
            args = (self.ids[args[0]], *args[1:])
            self.tails.pop(args[0], None)
        if op in ("create", "unlink", "rename"):
            self.namespace(op, *args)
        elif op == "dir":
            self.directories = {names(self.live)}
        elif op == "parent":
            self.parent = True
        elif op == "sync":
            ino, = args
            self.versions[ino] = {(self.contents[ino], False)}
        elif op == "truncate":
            ino, length = args
            self.contents[ino] = self.contents[ino][:int(length)]
            self.versions[ino].add((self.contents[ino], False))
        elif op == "write":
            ino, offset, data = args
            off, payload = int(offset), bytes.fromhex(data)
            segment = any(name.startswith("seg-") and i == ino for name, i in self.live.items())

            def write(old):
                return old[:off].ljust(off, b"\0") + payload + old[off + len(payload):]

            # Keep both lost and persisted versions for every unsynced write.
            # Out-of-order append persistence can leave a zero-filled hole.
            variants = self.versions[ino]
            for old, hole in variants.copy():
                variants.add((write(old), hole or (segment and off > len(old))))
            self.contents[ino] = write(self.contents[ino])
            if segment and off >= 64:
                # One torn suffix per append. The bytewise sweep lives in consistency.c.
                self.tails[ino] = {(self.contents[ino][:-1], False)}
        else:
            raise ValueError(op)

    def images(self):
        for directory in sorted(self.directories):
            files = [sorted(self.versions[ino] | self.tails.get(ino, set())) for _, ino in directory]
            for version in itertools.product(*files):
                image = tuple((name, data) for (name, _), (data, _) in zip(directory, version))
                yield image, any(hole for _, hole in version)


@dataclass(frozen=True)
class Case:
    image: tuple
    states: tuple
    issued: int
    hole: bool


def replay(initial, events, image=(), states=("state 0",), issued=0, final=None):
    disk = Disk(initial, image)
    ready = bool(initial)
    cases = {}
    for index, line in enumerate(events):
        op, *args = line.split()
        if op == "ready":
            assert disk.parent and not ready
            ready = True
        elif op == "issued":
            issued = int(args[0])
        elif op == "intent":
            assert len(states) == 1
            seq = int(states[0].split()[1]) + 1
            states += (" ".join(["state", str(seq), *args]),)
        elif op == "durable":
            assert len(states) == 2
            states = states[1:]
        elif op == "ack":
            assert len(states) == 1 and states[0].split()[1] == args[0]
        else:
            disk.event(op, *args)
        if ready:
            for files, hole in disk.images():
                cases.setdefault(Case(files, states, issued, hole), (index, op))
    if final is not None:
        assert {k: disk.contents[i] for k, i in disk.live.items()} == final
    assert ready and len(states) == 1 and cases
    return cases


def probe(case):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        materialize(root, case.image)
        result = run(root, "probe", str(case.issued))
        if result == ["corrupt"]:
            return "corrupt"
        first, second, after_write = result
        assert first == second, result
        _, seq, *values = first.split()
        assert after_write.split() == ["state", str(int(seq) + 1), *values], result
        return first


def check(label, cases):
    recovered = {}
    for case, (index, op) in cases.items():
        try:
            state = probe(case)
            allowed = ("corrupt",) if case.hole else case.states
            assert state in allowed, (state, allowed)
            if not case.hole:
                recovered[case.image, case.issued] = state
        except Exception as error:
            sizes = {k: len(v) for k, v in case.image}
            raise RuntimeError(f"{label} event {index} {op} files={sizes}") from error
    print(f"{label} PASS: {len(cases)} cases, {sum(c.hole for c in cases)} with holes", flush=True)
    return recovered


def interrupt_recovery(recovered):
    cases = {}
    operations = set()
    for (image, issued), state in recovered.items():
        initial, events, final = trace("recover", image)
        for line in events:
            if line.startswith("unlink "):
                operations.add(line.split("-")[0])
            elif line.startswith("truncate "):
                operations.add("truncate")
        # Recovery has already chosen a unique outcome, even for an in-flight commit.
        cases.update(replay(initial, events, image, (state,), issued, final))
    assert {"truncate", "unlink CURRENT.tmp", "unlink map", "unlink seg"} <= operations, operations
    check("recovery", cases)


def negative_controls(events, baseline):
    # Remove a barrier only from the recorded history. Require a specific
    # durability violation, never an arbitrary driver failure.
    def omit_sync(before, prefix):
        end = next(i for i, e in enumerate(events) if e.startswith(before))
        i = max(j for j in range(end) if events[j].startswith(prefix))
        altered = replay({}, events[:i] + events[i+1:])
        return [c for c in altered if c not in baseline and not c.hole]

    lost = omit_sync("durable", "sync ")
    assert any(c.states[0].startswith("state 1 ") and probe(c) == "state 0" for c in lost)
    stale = omit_sync("unlink seg-", "dir")
    assert any(probe(c) == "corrupt" for c in stale)
    print("negative controls PASS: missing commit sync and missing directory sync detected")


def rotation_protocol(events, baseline):
    segments = {}
    assert events.count("rename CURRENT.tmp CURRENT") == 2
    for i, line in enumerate(events):
        if not line.startswith("create seg-"):
            continue
        _, name, inode = line.split()
        number = int(name[4:], 16)
        segments[number] = inode
        if number == 1:
            continue
        prev = segments[number - 1]
        assert events[i+1].startswith(f"write {inode} 0 ")
        assert events[i+2:i+4] == [f"sync {inode}", "dir"]
        op, target, offset, data = events[i+4].split()
        assert (op, target) == ("write", prev)
        seal = bytes.fromhex(data)
        assert len(seal) == 16 and seal[4:8] == b"SEAL"
        assert int.from_bytes(seal[:4], "little") == number
        assert int.from_bytes(seal[8:12], "little") == int(offset)
        assert events[i+5] == f"sync {prev}"
        if number == 2:
            # Without the directory barrier a durable link may dangle.
            altered = replay({}, events[:i+3] + events[i+4:])
            assert any(c not in baseline and not c.hole and name not in dict(c.image)
                       and probe(c) == "corrupt" for c in altered)
    assert len(segments) == 7


def main():
    recovered = {}
    for scenario in ("lifecycle", "split", "sparse"):
        initial, events, final = trace(scenario)
        cases = replay(initial, events, final=final)
        recovered.update(check(scenario, cases))
        if scenario == "lifecycle":
            negative_controls(events, cases)
        elif scenario == "split":
            assert any(c.hole for c in cases)
        else:
            rotation_protocol(events, cases)
            assert len(final["CURRENT"]) == 92 and final["CURRENT"].startswith(FIXED)
            assert any(dict(c.image)["CURRENT"].startswith(FIXED)
                       and "seg-00000004" in dict(c.image) for c in cases)
    interrupt_recovery(recovered)


if __name__ == "__main__":
    main()

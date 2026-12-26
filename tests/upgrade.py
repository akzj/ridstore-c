"""Build v0.9.0 from the local Git tag without touching the worktree."""
from pathlib import Path
from subprocess import run
from tempfile import TemporaryDirectory


def call(*args):
    run(args, check=True)


with TemporaryDirectory() as tmp:
    path = Path(tmp)
    old = path / "old"
    old.mkdir()
    call("git", "archive", "-o", path / "old.tar", "v0.9.0")
    call("tar", "-xf", path / "old.tar", "-C", old)
    for backend in ("snapshot", "radix", "lsm"):
        db = path / backend
        folder = Path("build") if backend == "snapshot" else Path("build", backend)
        for action, tree in (("create", old), ("upgrade", Path.cwd())):
            flags = (["CPPFLAGS=-DRIDSTORE_SEGMENT_SIZE=131072 -DRIDSTORE_MAX_RECORD_SIZE=4096"]
                     if tree == old else [])
            call("make", "-sj4", "-C", tree, "MAPPING=" + backend, *flags, "all")
            call("cc", "-std=c17", "-pthread", "-I", tree / "include", "tests/upgrade.c",
                 tree / folder / "libridstore.a", "-o", path / "client")
            call(path / "client", action, db)
            current = (db / "CURRENT").read_bytes()
            assert len(list(db.glob("seg-*"))) >= 2
            assert current[6:8] == (b"02" if action == "create" else b"04")
        print("PASS v0.9.0 upgrade", backend)

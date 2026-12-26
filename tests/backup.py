"""Exercise the real offline CLI on a verified multigeneration store."""
import fcntl
import os
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(sys.argv[1])


def run(*args, ok=True):
    result = subprocess.run([root / "ridstore-tool", *args], capture_output=True)
    assert (result.returncode == 0 if ok else result.returncode == 1), (args, result)
    return result.stdout


def image(db):
    return {p.name: p.read_bytes() for p in db.iterdir()}


with tempfile.TemporaryDirectory() as directory:
    path = Path(directory)
    db, bak, restored = (path / n for n in ("db", "bak", "restored"))
    subprocess.run([root / "backend-test", "run", db], check=True, stdout=subprocess.DEVNULL)
    expected = image(db)
    report = run("inspect", db)
    (db / "unrelated").write_bytes(b"leave me")
    fd = os.open(db, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        run("backup", db, bak, ok=False)
    finally:
        os.close(fd)
    run("backup", db, db / "nested", ok=False)
    assert not bak.exists()
    assert run("backup", db, bak) == report
    assert run("verify", bak) == report
    assert image(db) == {**expected, "unrelated": b"leave me"}
    assert image(bak).keys() == expected.keys() | {"BACKUP"}
    before = image(bak)
    run("backup", db, bak, ok=False)
    run("restore", db, restored, ok=False)
    assert run("restore", bak, restored) == report
    assert image(restored) == expected and image(bak) == before
    run("restore", bak, restored, ok=False)
    assert image(restored) == expected
    for name in ("BACKUP", "CURRENT", next(n for n in expected if n.startswith("map-"))):
        data = before[name]
        (bak / name).write_bytes(data[:-1])
        run("verify", bak, ok=False)
        run("restore", bak, path / "bad", ok=False)
        assert not (path / "bad").exists() and not list(path.glob("bad.tmp.*"))
        (bak / name).write_bytes(data)
    assert run("verify", bak) == report
print("PASS offline backup, restore, lock, corruption and destination protection")

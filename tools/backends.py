"""Compare independent statically linked binaries. No persistent test directories."""
import subprocess
import sys
import tempfile
from pathlib import Path

roots = [Path("build"), Path("build/radix"), Path("build/lsm")]


def invoke(root, action, db):
    return subprocess.check_output([root / "backend-test", action, db])


def image(db):
    return {p.name: p.read_bytes() for p in db.iterdir()}


def check():
    for action in ("empty", "run"):
        expected = None
        for root in roots:
            with tempfile.TemporaryDirectory() as tmp:
                db = Path(tmp) / "db"
                result = invoke(root, action, db)
                if expected is not None and result != expected:
                    raise RuntimeError(f"divergent history: {root}")
                expected = result
                before = image(db)
                for other in roots:
                    if root != other:
                        invoke(other, "reject", db)
                        if image(db) != before:
                            raise RuntimeError(f"incompatible open modified {db}")
    print("PASS shared model, commit sequence, live count and 12 incompatible opens")


def bench(n):
    print("backend,pattern,records,get_p50_us,get_p99_us,get_p999_us,map_pages_per_get,"
          "batch_avg_ms,checkpoint_median_ms,checkpoint_max_ms,map_written,heap_peak", flush=True)
    for pattern in ("clustered", "scattered"):
        for root in roots:
            with tempfile.TemporaryDirectory() as tmp:
                subprocess.run([root / "mapping-bench", Path(tmp) / "db", n, pattern], check=True)


if __name__ == "__main__":
    if len(sys.argv) == 1:
        check()
    else:
        bench(sys.argv[1])

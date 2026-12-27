"""Build each dense fixture once. Reuse the root with a fresh cache and overlay per trial."""
import argparse
import itertools
import subprocess
import tempfile
from pathlib import Path

patterns = ["sequential", "uniform", "hot", "local"]
parser = argparse.ArgumentParser()
parser.add_argument("binary", type=Path)
parser.add_argument("--records", type=int, nargs="+", default=[1000000])
parser.add_argument("--pattern", choices=patterns, nargs="+", default=patterns)
parser.add_argument("--threads", type=int, nargs="+", default=[1, 8, 32])
parser.add_argument("--cache", type=int, nargs="+", default=[0, 1, 4, 16, 64], help="MiB")
parser.add_argument("--write", type=int, nargs="+", default=[0], help="write percentage")
parser.add_argument("--ops", type=int, default=65536)
parser.add_argument("--repeat", type=int, default=1)
args = parser.parse_args()
for values, low, high in [(args.records, 4096, 100000000), (args.threads, 1, 32),
                          (args.cache, 0, 128), (args.write, 0, 100), ([args.ops], 1024, 4000000),
                          ([args.repeat], 1, 1000)]:
    if not all(low <= v <= high for v in values):
        parser.error(f"expected values between {low} and {high}, got {values}")
if any(args.ops % (32 * t) for t in args.threads):
    parser.error("--ops must be divisible by 32 times each thread count")
print("backend,records,pattern,threads,cache_mib,write_pct,repeat,ops,writes,ops_s,cpu_ns_op,"
      "p50_ns,p99_ns,hits,misses,page_reads,busy,evictions,directory_bytes,cache_bytes,delta_bytes",
      flush=True)
for n in args.records:
    with tempfile.TemporaryDirectory() as tmp:
        cases = []
        for rep in range(1, args.repeat + 1):
            caches = args.cache if rep % 2 else reversed(args.cache)
            for pattern, threads, pct, mib in itertools.product(
                    args.pattern, args.threads, args.write, caches):
                cases.append(f"{patterns.index(pattern)} {threads} {mib} {pct} {args.ops} {rep}\n")
        subprocess.run([args.binary.resolve(), Path(tmp) / "fixture", str(n)],
                       input="".join(cases), text=True, check=True)

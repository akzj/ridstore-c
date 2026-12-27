"""Exercise the Writer on fresh databases. Emit one CSV row per measured run."""
import argparse
import itertools
import subprocess
import tempfile
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("binary", type=Path)
parser.add_argument("backend", choices=["snapshot", "radix", "lsm"])
parser.add_argument("--work", nargs="+", choices=["insert", "overwrite", "striped", "mixed"],
                    default=["overwrite"])
parser.add_argument("--bytes", nargs="+", type=int, default=[64, 4096])
parser.add_argument("--batch", nargs="+", type=int, default=[1, 100])
parser.add_argument("--threads", nargs="+", type=int, default=[1, 8])
parser.add_argument("--queue-bytes", nargs="+", type=int, default=[0], help="0 uses engine default")
parser.add_argument("--repeat", type=int, default=1)
parser.add_argument("--commits", type=int, default=2048, help="target total commits per case")
parser.add_argument("--mib", type=int, default=64, help="maximum measured payload per case")
parser.add_argument("--mapping-cache-bytes", type=int, default=0)
parser.add_argument("--depth", type=int, nargs="+", default=[0],
                    help="async submissions per wait per worker, 0 uses synchronous commit")
parser.add_argument("--combined", action="store_true", help="submit the last Put with async commit")
parser.add_argument("--vector", type=int, default=0, help="Puts per rs_putv, 0 uses rs_put")
args = parser.parse_args()
if not 0 <= args.mapping_cache_bytes <= 2147483647:
    parser.error("expected mapping cache bytes 0..2147483647")
if min(args.repeat, args.commits, args.mib) < 1:
    parser.error("repeat, commits and mib must be positive")
cases = list(itertools.product(args.work, args.bytes, args.batch, args.threads, args.queue_bytes, args.depth))
for work, size, batch, threads, queue_bytes, depth in cases:
    if not (16 <= size <= 1048576 and 1 <= batch <= 4096 and 1 <= threads <= 32):
        parser.error("expected bytes 16..1048576, batch 1..4096, threads 1..32")
    if not 0 <= args.vector <= batch or (args.combined and args.vector):
        parser.error("--vector must be between 0 and batch, and excludes --combined")
    if args.combined and not depth:
        parser.error("--combined requires positive --depth")
    if depth < 0 or depth * threads > 256 or (work == "mixed" and depth > 1):
        parser.error("depth must be nonnegative, depth x threads <= 256, mixed depth <= 1")
    if not 0 <= queue_bytes <= 2147483647:
        parser.error("expected queue_bytes 0..2147483647")
    if size * batch * threads > args.mib * 1048576:
        parser.error(f"one round ({size} x {batch} x {threads}) exceeds --mib")
profile = args.binary.name == "writer-profile"
fields = ("backend,mode,repeat,work,bytes,batch,threads,queue_bytes,commits,puts_s,commits_s,mib_s,"
          "cpu_cores,put_loop_ns,batch_p50_us,batch_p99_us,batch_p999_us,"
          "commit_p50_us,commit_p99_us,commit_p999_us,group_size,group_sync_pct,"
          "log_amp,queue_waits,buffer_writes,checkpoints,idle_publish_pct,begin_ns")
if profile:
    fields += (",payload_copies,lock_ns,queue_ns,enqueue_copy_ns,encode_ns,append_copy_ns,admission_ns,"
               "pwrite_ns,fsync_ns,puts_per_drain,pread_per_million,pwrite_per_million,"
               "fsync_per_million,write_amp,enqueue_crc_ns,submit_pct,round_end_pct,"
               "busy_notify_pct,busy_signal_coverage_pct,busy_signal_ns,"
               "window_fences,budget_fences,capacity_fence_pct,"
               "begin_lock_ns,batch_return_ns,batch_return_pct,submit_lock_ns")
fields += ",mapping_cache_bytes,mapping_hits,mapping_misses,combined,depth,vector"
print(fields, flush=True)
for iteration in range(1, args.repeat + 1):
    for work, size, batch, threads, queue_bytes, depth in cases:
        rounds = min((args.commits + threads - 1) // threads,
                     args.mib * 1048576 // (size * batch * threads))
        if rounds > 1000000 or rounds * batch > 4294967295:
            parser.error("too many rounds per thread")
        with tempfile.TemporaryDirectory() as tmp:
            cmd = [args.binary.resolve(), Path(tmp) / "db", work, str(size), str(batch),
                   str(threads), str(rounds), str(queue_bytes), str(args.mapping_cache_bytes), str(depth),
                   str(int(args.combined)), str(args.vector)]
            try:
                row = subprocess.check_output(cmd, text=True).strip()
            except subprocess.CalledProcessError as exc:
                if exc.returncode == 2:
                    parser.error("reduce --vector or increase --queue-bytes")
                raise
        mode = "profile" if profile else "release"
        line = f"{args.backend},{mode},{iteration},{row}"
        if line.count(",") != fields.count(","):
            raise ValueError(line)
        print(line, flush=True)

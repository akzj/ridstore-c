"""Check direct module dependencies and public symbol ownership in a normal C build."""

import re
import subprocess
import sys
from pathlib import Path

# Each line lists the providers a consumer may call, including public API calls.
layers = {
    "base": "codec io budget",
    "mapping": "mapping delta snapshot radix lsm cache runs",
    "storage": "flusher segment segment_cache retirement manifest log admission index",
    "transaction": "allocator history commit batch",
    "engine": "publication channel checkpoint writer recovery gc relocation maintenance store",
    "api": "read write async stats",
}
locations = {name: layer for layer, names in layers.items() for name in names.split()}
allowed = {
    "codec": "", "io": "", "budget": "", "admission": "",
    "segment": "budget codec io",
    "segment_cache": "segment budget io",
    "retirement": "segment segment_cache io",
    "manifest": "segment budget codec io",
    "flusher": "io",
    "log": "flusher segment segment_cache budget codec io manifest",
    "snapshot": "budget codec io cache",
    "cache": "budget",
    "delta": "budget",
    "mapping": "delta budget codec snapshot",
    "index": "segment codec log mapping snapshot",
    "allocator": "log admission",
    "history": "budget",
    "commit": "budget codec mapping index log segment history",
    "batch": "allocator admission budget commit log segment history",
    "checkpoint": "commit mapping io log manifest admission",
    "channel": "budget flusher codec",
    "publication": "commit channel log flusher",
    "writer": "batch channel checkpoint publication commit io log",
    "read": "segment_cache log index io",
    "write": "batch channel",
    "async": "batch budget channel",
    "stats": "segment_cache batch mapping publication",
    "recovery": "history segment budget codec io log manifest mapping index snapshot",
    "gc": "segment retirement checkpoint log index relocation",
    "relocation": "batch budget log channel",
    "maintenance": "checkpoint io gc",
    "store": "publication flusher log commit history channel segment_cache retirement batch budget checkpoint io maintenance recovery writer mapping cache",
}

# nm cannot detect direct access through the shared store definition.
# Keep embedded transaction state local even in private inline helpers.
fields = {"publication": "publication", "batches": "batch", "commits": "commit", "history": "history"}
# Only the shared composition root may cross back into engine from below.
headers = {
    "base": {"base"},
    "mapping": {"base", "mapping"},
    "storage": {"base", "mapping", "storage"},
    "transaction": {"base", "mapping", "storage", "transaction"},
    "engine": set(layers) - {"api"},
    "api": set(layers),
}
for path in Path("src").rglob("*.[ch]"):
    source = path.read_text()
    layer = path.parent.name
    if layer not in headers:
        sys.exit(f"{path}: unknown layer")
    independent = layer in ("base", "mapping") or path.stem in (
        "segment", "segment_cache", "retirement", "storage_state", "txn_state", "engine_state"
    )
    if independent and re.search(r"\brs_store\b", source):
        sys.exit(f"{path}: standalone components cannot depend on rs_store")
    for dep in re.findall(r'^\s*#\s*include\s*[<"]([^">]+)', source, re.M):
        if dep == "ridstore.h" or (not (Path("src") / dep).exists() and not dep.startswith(".")):
            continue
        if independent and dep.split("/")[0] != "base" and layer != "mapping":
            if dep not in {"storage/storage_state.h", "storage/segment.h", "storage/segment_cache.h", "storage/retirement.h"} or layer != "storage":
                sys.exit(f"{path}: forbidden dependency {dep}")
        if not independent and dep == "engine/internal.h":
            continue
        if ".." in Path(dep).parts or dep.split("/")[0] not in headers[layer]:
            sys.exit(f"{path}: forbidden dependency {dep}")
    if path.stem not in {"store", "flusher"} and re.search(r"->flusher\b", source):
        sys.exit(f"{path}: access synchronization results through flusher.h")
    if path.stem not in {"internal", "store", "stats"} and re.search(r"->failure\b", source):
        sys.exit(f"{path}: use rsi_fail and rsi_failed")
    for field, owner in fields.items():
        if path.stem == owner:
            continue
        if re.search(r"(?:->|\.)\s*" + field + r"\b", source):
            sys.exit(f"{path}: access {field} through {owner}.h")

selected = {Path(arg).stem for arg in sys.argv[1:]} & {"radix", "lsm", "snapshot"}
if len(selected) != 1:
    sys.exit("select exactly one persistent backend")
backend = selected.pop()
if backend != "snapshot":
    allowed.pop("snapshot")
    for name in allowed:
        allowed[name] = allowed[name].replace("snapshot", backend + " runs")
    allowed[backend] = "budget codec io cache"
    allowed["runs"] = backend + " budget codec io"
sources = {p.relative_to("src").as_posix() for p in Path("src").rglob("*.c")}
expected = {f"{layer}/{name}.c" for name, layer in locations.items()}
if sources != expected:
    sys.exit(f"unaccounted sources: {sources ^ expected}")
if set(allowed) - locations.keys():
    sys.exit("missing module location")

# Keep the allowed graph acyclic even when optimization removes a call.
pending = dict(allowed)
while pending:
    leaves = [name for name, deps in pending.items() if pending.keys().isdisjoint(deps.split())]
    if not leaves:
        sys.exit(f"cyclic module dependencies among {sorted(pending)}")
    for name in leaves:
        del pending[name]

public = set(re.findall(r"\b(rs_\w+)\s*\(", Path("include/ridstore.h").read_text()))
api = {
    "store": "defaults create create_ex open open_ex close verify",
    "read": "get",
    "write": "begin allocate allocate_range put putv delete expect batch_wait commit abort",
    "async": "commit_group_create commit_async put_commit_async commit_wait commit_group_destroy",
    "stats": "status count_live",
    "maintenance": "set_background_gc",
    "batch": "batch_id batch_status",
    "gc": "compact",
    "checkpoint": "checkpoint",
}
ownership = {"rs_" + fn: module for module, names in api.items() for fn in names.split()}
if public != ownership.keys():
    sys.exit(f"unaccounted public API: {public ^ ownership.keys()}")
owners = {}
imports = {}
for path in map(Path, sys.argv[1:]):
    if path.parent.name != locations.get(path.stem) or path.stem in imports:
        sys.exit(f"unexpected module object: {path}")
    imports[path.stem] = set()
    for line in subprocess.check_output(["nm", "-g", str(path)], text=True).splitlines():
        match = re.search(r"\b([UT]) _?(\w+)$", line)
        if not match:
            continue
        kind, symbol = match.groups()
        if kind == "U":
            imports[path.stem].add(symbol)
        else:
            if symbol in owners:
                sys.exit(f"duplicate symbol {symbol}")
            if symbol not in public and not symbol.startswith("rsi_"):
                sys.exit(f"{path}: undeclared external function {symbol}")
            if symbol in public and ownership[symbol] != path.stem:
                sys.exit(f"{path}: {symbol} belongs to {ownership[symbol]}")
            owners[symbol] = path.stem

if set(imports) != set(allowed):
    sys.exit(f"unaccounted modules: {set(imports) ^ set(allowed)}")
if public - owners.keys():
    sys.exit(f"missing public functions: {public - owners.keys()}")
for name, symbols in imports.items():
    for symbol in symbols - owners.keys():
        if symbol.startswith(("rs_", "rsi_")):
            sys.exit(f"{name}: unresolved internal dependency {symbol}")
    for symbol in symbols & owners.keys():
        provider = owners[symbol]
        if name == "channel" and provider == "codec" and symbol != "rsi_crc":
            sys.exit("channel may checksum payloads but cannot interpret log records")
        if provider != name and provider not in allowed[name].split():
            sys.exit(f"{name} -> {provider} via {symbol} violates module boundary")

print(f"PASS: {len(imports)} modules, {len(public)} public functions")

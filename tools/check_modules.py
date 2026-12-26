"""Check direct module dependencies and public symbol ownership in a normal C build."""

import re
import subprocess
import sys
from pathlib import Path

# Each line lists the providers a consumer may call, including public API calls.
allowed = {
    "codec": "",
    "io": "",
    "budget": "",
    "segment": "budget codec io",
    "manifest": "segment budget codec io",
    "log": "segment budget codec io manifest",
    "snapshot": "budget codec io log segment",
    "mapping": "budget codec snapshot segment",
    "history": "budget",
    "commit": "budget codec mapping log segment history",
    "batch": "budget commit log segment history",
    "checkpoint": "mapping segment budget io log manifest snapshot",
    "channel": "budget",
    "writer": "batch channel checkpoint io log commit",
    "read": "segment io batch log mapping",
    "recovery": "history segment budget codec io log manifest mapping snapshot",
    "maintenance": "segment batch budget checkpoint io log mapping writer",
    "store": "commit history channel segment batch budget checkpoint io log maintenance recovery writer snapshot",
}

# nm cannot detect direct access through the shared store definition.
# Keep embedded transaction state local even in private inline helpers.
fields = {"batches": "batch", "commits": "commit", "history": "history"}
for path in Path("src").glob("*.[ch]"):
    source = path.read_text()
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
    allowed[backend] = "budget codec io log segment"
    allowed["runs"] = backend + " budget codec io log segment"
sources = {path.stem for path in Path("src").glob("*.c")}
sources -= {"snapshot", "radix", "lsm", "runs"} - set(allowed)
if sources != set(allowed):
    sys.exit(f"unaccounted sources: {sources ^ set(allowed)}")

# Keep the allowed graph acyclic even when optimization removes a call.
pending = dict(allowed)
while pending:
    leaves = [name for name, deps in pending.items() if pending.keys().isdisjoint(deps.split())]
    if not leaves:
        sys.exit(f"cyclic module dependencies among {sorted(pending)}")
    for name in leaves:
        del pending[name]

public = set(re.findall(r"\b(rs_\w+)\s*\(", Path("include/ridstore.h").read_text()))
owners = {}
imports = {}
for path in map(Path, sys.argv[1:]):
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
        if provider != name and provider not in allowed[name].split():
            sys.exit(f"{name} -> {provider} via {symbol} violates module boundary")

print(f"PASS: {len(imports)} modules, {len(public)} public functions")

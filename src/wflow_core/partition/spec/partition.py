#!/usr/bin/env python3
"""Export `partition.qnt`'s reachable state graph as `partition.graph.json`.

    python3 partition.py regen
    python3 partition.py regen --check
"""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
MAIN = "graphPartition"
OUT = HERE / "partition.graph.json"


def wrapper(main: str) -> str:
    prefix = f"{main}_partition_"
    return f"""---- MODULE PartitionEdges ----
EXTENDS {main}, TLC
View == <<{prefix}st>>
EdgeNext == q_step /\\ PrintT(<<"EDGE", {prefix}st, {prefix}lastEvent', {prefix}lastOut', {prefix}st'>>)
====
"""


CFG = "INIT q_init\nNEXT EdgeNext\nVIEW View\n"


def find_jar() -> Path:
    if jar := os.environ.get("APALACHE_JAR"):
        return Path(jar)
    quint = Path(subprocess.check_output(["which", "quint"], text=True).strip()).resolve()
    jars = sorted(quint.parent.parent.glob("share/quint/apalache-dist-*/apalache/lib/apalache.jar"))
    assert jars, "no apalache.jar next to quint; set APALACHE_JAR"
    return jars[-1]


def tlc_edges(main: str) -> tuple[list[str], str]:
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        for _ in range(30):
            done = subprocess.run(
                ["quint", "compile", "--target=tlaplus", f"--main={main}", "--step=anyStep",
                 str(HERE / "partition.qnt")],
                capture_output=True, text=True,
            )
            if done.returncode == 0 and done.stdout.rstrip().endswith("=" * 8):
                break
            time.sleep(2)
        else:
            sys.exit(f"quint compile of {main} failed:\n{done.stderr[-2000:]}")
        (tmp / f"{main}.tla").write_text(done.stdout.replace(":=", "="))
        (tmp / "PartitionEdges.tla").write_text(wrapper(main))
        (tmp / "PartitionEdges.cfg").write_text(CFG)
        out = subprocess.run(
            ["java", "-Xmx4G", "-Xss515m", "-XX:+UseParallelGC", "-cp", str(find_jar()), "tlc2.TLC",
             "-deadlock", "-workers", "1", "-metadir", str(tmp / "meta"), "PartitionEdges.tla"],
            cwd=tmp, check=True, capture_output=True, text=True,
        ).stdout
    assert '<< "EDGE",' in out, "TLC printed no edge:\n" + out[-3000:]
    chunks = re.split(r'(?m)^(?=<< "EDGE",)', out)
    return [c for c in chunks if c.startswith('<< "EDGE",')], out


TOKEN = re.compile(r'\s*(<<|>>|\|->|:>|@@|"[^"]*"|-?\d+|[A-Za-z_]\w*|[\[\]{}(),])')


def parse(text: str):
    toks = TOKEN.findall(text)
    pos = 0

    def peek():
        return toks[pos] if pos < len(toks) else None

    def take(expect=None):
        nonlocal pos
        t = toks[pos]
        pos += 1
        assert expect is None or t == expect, (expect, t)
        return t

    def seq(close):
        items = []
        while peek() != close:
            items.append(value())
            if peek() == ",":
                take()
        take(close)
        return items

    def value():
        t = take()
        if t == "<<":
            return ("seq", seq(">>"))
        if t == "{":
            return ("set", seq("}"))
        if t == "[":
            rec = {}
            while peek() != "]":
                k = take()
                take("|->")
                rec[k] = value()
                if peek() == ",":
                    take()
            take("]")
            return ("rec", rec)
        if t == "(":
            fn = {}
            while True:
                k = value()
                take(":>")
                fn[k] = value()
                if peek() == "@@":
                    take()
                    continue
                break
            take(")")
            return ("fn", fn)
        if t.startswith('"'):
            return t[1:-1]
        if t in ("TRUE", "FALSE"):
            return t == "TRUE"
        return int(t)

    return value()


def plain(v):
    if isinstance(v, tuple):
        kind, body = v
        if kind == "seq":
            return [plain(x) for x in body]
        if kind == "set":
            return sorted((plain(x) for x in body), key=json.dumps)
        if kind == "rec":
            return {k: plain(x) for k, x in body.items()}
        if kind == "fn":
            return {"fn": [[k, plain(x)] for k, x in sorted(body.items(), key=lambda kv: kv[0])]}
    return v


def canon(x) -> str:
    return json.dumps(x, sort_keys=True, separators=(",", ":"))


def node_str(s: dict) -> str:
    return (
        f"e{s['epoch']}:{s['phase']}:i{s['incarnation']}:"
        f"le{s['leaseEpoch']}:lg{s['leaseGen']}:g{s['lastGen']}:"
        f"st{s['steps']}:r{s['retries']}:w{s['waitKind']}:"
        f"sq{int(s['signalQueued'])}:ss{int(s['signalSeen'])}:"
        f"pr{int(s['promiseResolved'])}:d{int(s['due'])}"
    )


def build() -> dict:
    edge_lines, log = tlc_edges(MAIN)
    raw = []
    for line in edge_lines:
        _, s, ev, out, s2 = plain(parse(line))
        raw.append((node_str(s), ev, out, node_str(s2)))
    init = raw[0][0]
    nodes = sorted({r[0] for r in raw} | {r[3] for r in raw})
    nodes.remove(init)
    nodes.insert(0, init)
    events = sorted({canon(r[1]) for r in raw})
    outcomes = sorted({canon(r[2]) for r in raw})
    ni = {n: i for i, n in enumerate(nodes)}
    ei = {e: i for i, e in enumerate(events)}
    oi = {o: i for i, o in enumerate(outcomes)}
    edges = [dict() for _ in nodes]
    for src, ev, out, dst in raw:
        slot = edges[ni[src]]
        ek = ei[canon(ev)]
        val = [oi[canon(out)], ni[dst]]
        assert slot.get(ek, val) == val, f"nondeterministic edge at {src} on {ev}"
        slot[ek] = val
    m = re.search(r"(\d+) states generated, (\d+) distinct states found", log)
    return {
        "generated_by": "partition.py regen",
        "module": MAIN,
        "stats": {
            "nodes": len(nodes),
            "edges": sum(len(e) for e in edges),
            "tlc_generated": int(m.group(1)) if m else None,
            "tlc_distinct": int(m.group(2)) if m else None,
        },
        "nodes": nodes,
        "events": [json.loads(e) for e in events],
        "outcomes": [json.loads(o) for o in outcomes],
        "edges": [[[k, v[0], v[1]] for k, v in sorted(e.items())] for e in edges],
    }


def dump_compact(graph: dict) -> str:
    lines = ["{"]
    keys = list(graph.keys())
    for i, k in enumerate(keys):
        comma = "," if i + 1 < len(keys) else ""
        if k in ("nodes", "events", "outcomes", "edges"):
            lines.append(f' "{k}": [')
            items = graph[k]
            for j, item in enumerate(items):
                ic = "," if j + 1 < len(items) else ""
                lines.append("  " + json.dumps(item, separators=(",", ":")) + ic)
            lines.append(f" ]{comma}")
        else:
            lines.append(f' "{k}": ' + json.dumps(graph[k], separators=(",", ":")) + comma)
    lines.append("}")
    return "\n".join(lines) + "\n"


def main():
    check = "--check" in sys.argv
    data = dump_compact(build())
    if check:
        if not OUT.exists() or OUT.read_text() != data:
            sys.exit(f"{OUT} is stale; run `python3 partition.py regen`")
        print(f"OK: {OUT.name} is up to date")
    else:
        OUT.write_text(data)
        summary = json.loads(data)["stats"]
        print(f"Wrote {OUT.name}: {summary}")


if __name__ == "__main__":
    main()

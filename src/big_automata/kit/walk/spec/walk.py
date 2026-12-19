#!/usr/bin/env python3
"""Export `walk.qnt`'s graph configuration's whole reachable state graph as `walk.graph.json`.

    python3 walk.py regen          # rewrite the fixture (run inside `nix develop`)
    python3 walk.py regen --check  # fail if the checked-in fixture is stale

How: `quint compile --target=tlaplus` turns the model into TLA+; TLC (bundled in Apalache's jar,
which ships with quint) enumerates it with `VIEW <<st>>`, so a node is the machine and world state
alone; a wrapper module `PrintT`s every (state, event, commands, next state) it evaluates; this
script parses those lines. The arrangement is that of `big_hive/document/spec/document.py`.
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
# The model modules to export, their fixtures, and what the Rust test needs to know of each
# (the constants of the module in `document.qnt`).
GRAPHS = [
    ("graphWalk", "walk.graph.json",
     {"keys": 2, "items": 4, "window": 3, "max_jobs": 1, "batch": 2, "fails": 1, "crashes": 1}),
]


def wrapper(main: str) -> str:
    prefix = f"{main}_walk_"
    return f"""---- MODULE WalkEdges ----
EXTENDS {main}, TLC
View == <<{prefix}st>>
EdgeNext == q_step /\\ PrintT(<<"EDGE", {prefix}st, {prefix}lastEvent', {prefix}lastCmds', {prefix}st'>>)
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
        # `quint compile` starts an Apalache server on a fixed port, so it fails while another
        # `quint` (a verify run, another checkout's) holds it: try again until the port is free.
        for attempt in range(90):
            done = subprocess.run(
                ["quint", "compile", "--target=tlaplus", f"--main={main}", "--step=anyStep",
                 str(HERE / "walk.qnt")],
                capture_output=True, text=True,
            )
            if done.returncode == 0 and done.stdout.rstrip().endswith("=" * 8):
                break
            time.sleep(20)
        else:
            sys.exit(f"quint compile of {main} failed:\n{done.stderr[-2000:]}")
        tla = done.stdout
        # Apalache's `:=` assignment is `=` for TLC.
        (tmp / f"{main}.tla").write_text(tla.replace(":=", "="))
        (tmp / "WalkEdges.tla").write_text(wrapper(main))
        (tmp / "WalkEdges.cfg").write_text(CFG)
        out = subprocess.run(
            ["java", "-Xmx8G", "-Xss515m", "-XX:+UseParallelGC", "-cp", str(find_jar()), "tlc2.TLC",
             "-deadlock", "-workers", "1", "-metadir", str(tmp / "meta"), "WalkEdges.tla"],
            cwd=tmp, check=True, capture_output=True, text=True,
        ).stdout
    assert '<< "EDGE",' in out, "TLC printed no edge:\n" + out[-3000:]
    # TLC pretty-prints each value over several lines; an edge starts at a line-initial `<<`.
    chunks = re.split(r'(?m)^(?=<< "EDGE",)', out)
    return [c for c in chunks if c.startswith('<< "EDGE",')], out


# ---- TLC value syntax -> Python ----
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

    # The chunk of the last edge runs on into TLC's summary; the value ends at its own `>>`.
    return value()


def plain(v):
    """Python data with sets as sorted lists, seqs as lists, functions as lists in key order."""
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


def ids(xs) -> str:
    return "".join(str(x) for x in sorted(xs)) or "-"


def seq(xs) -> str:
    return ".".join(str(x) for x in xs) or "-"


def pairs(fn):
    """A TLC function as `{key: value}`. TLC prints one whose domain is `1..n` as a sequence,
    and an empty one as the empty sequence."""
    if isinstance(fn, dict):
        return {k: v for k, v in fn["fn"]}
    return {i + 1: v for i, v in enumerate(fn)}


def node(s) -> str:
    """The node of a state, as the text `conformance.rs` projects the Rust machine and its
    driver to."""
    owed = pairs(s["owed"])
    slots = ",".join(f"{p}={ids(owed[p])}" for p in sorted(owed)) or "-"
    stage = {"idle": "i", "queued": "q", "out": "o", "delayed": "d", "held": "h", "writing": "w"}
    keys = []
    for k, key in sorted(pairs(s["ks"]).items()):
        text = stage[key["stage"]]
        if key["stage"] != "idle":
            h = key["hint"]
            text += f"[{h['from']}.{h['through']}.{ids(h['marks'])}]"
        if key["pend"]:
            h = key["ph"]
            text += f"|{h['from']}.{h['through']}.{ids(h['marks'])}"
        keys.append(f"{k}{text}")
    return (
        f"i{s['issued']} d{s['durable']} s{s['stored']} n{s['n']} b{s['breach']} r{s['read']} "
        f"f{s['failsLeft']} c{s['crashesLeft']} O{slots} K{' '.join(keys)} "
        f"S{seq(s['startable'])} W{seq(s['writing'])}"
    )


EVENT_FIELDS = {"page": ("a",), "job_done": ("a",), "job_failed": ("a",)}
CMD_FIELDS = {"Read": ("a",), "Run": ("a", "b", "c"), "Batch": ("b", "set")}


def event(e):
    return {"kind": e["kind"]} | {f: e[f] for f in EVENT_FIELDS.get(e["kind"], ())}


def cmds(cs):
    out = []
    for c in cs:
        out.append({"kind": c["kind"]} | {f: c[f] for f in CMD_FIELDS[c["kind"]]})
    return sorted(out, key=canon)


def build(main: str, config: dict) -> dict:
    edge_lines, log = tlc_edges(main)
    raw = []
    for line in edge_lines:
        _, s, ev, cs, s2 = plain(parse(line))
        raw.append((node(s), event(ev), cmds(cs), node(s2)))
    init = raw[0][0]
    # TLC's first edge is from the initial state.
    nodes = sorted({r[0] for r in raw} | {r[3] for r in raw})
    nodes.remove(init)
    nodes.insert(0, init)
    events = sorted({canon(r[1]) for r in raw})
    cmdsets = sorted({canon(r[2]) for r in raw})
    ni = {n: i for i, n in enumerate(nodes)}
    ei = {e: i for i, e in enumerate(events)}
    ci = {c: i for i, c in enumerate(cmdsets)}
    edges = [dict() for _ in nodes]
    for src, ev, cs, dst in raw:
        slot = edges[ni[src]]
        key = ei[canon(ev)]
        val = (ci[canon(cs)], ni[dst])
        assert slot.get(key, val) == val, "nondeterministic edge"
        slot[key] = val
    m = re.search(r"(\d+) states generated, (\d+) distinct states found", log)
    return {
        "generated_by": "walk.py regen; see README.md",
        "module": main,
        "config": config,
        "tlc": {"states_generated": int(m[1]), "distinct_states": int(m[2])},
        "nodes": nodes,
        "events": [json.loads(e) for e in events],
        "cmdsets": [json.loads(c) for c in cmdsets],
        # edges[node] is flat: [event index, command set index, next node] triples, by event.
        "edges": [[x for k in sorted(row) for x in (k, *row[k])] for row in edges],
    }


def dump(graph: dict) -> str:
    def line(x):
        return json.dumps(x, separators=(",", ":"))
    parts = [f'  "{k}": {line(graph[k])}' for k in ("generated_by", "module", "config", "tlc")]
    for k in ("nodes", "events", "cmdsets", "edges"):
        parts.append(f'  "{k}": [\n' + ",\n".join("    " + line(x) for x in graph[k]) + "\n  ]")
    return "{\n" + ",\n".join(parts) + "\n}\n"


def main():
    args = sys.argv[1:]
    if not args or args[0] != "regen":
        sys.exit(__doc__)
    only = [a for a in args[1:] if not a.startswith("--")]
    total = 0
    for module, fixture, config in GRAPHS:
        if only and module not in only:
            continue
        graph = build(module, config)
        text = dump(graph)
        total += len(text)
        n_edges = sum(len(row) // 3 for row in graph["edges"])
        print(f"{fixture}: {len(graph['nodes'])} nodes, {len(graph['events'])} events, "
              f"{n_edges} edges, {len(text) / 1e6:.2f} MB; TLC: {graph['tlc']}", file=sys.stderr)
        path = HERE / fixture
        if "--check" in args:
            if path.read_text() != text:
                sys.exit(f"{fixture} is stale: run `python3 walk.py regen`")
        else:
            path.write_text(text)
    print(f"total {total / 1e6:.2f} MB", file=sys.stderr)


main()

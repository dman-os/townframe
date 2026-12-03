#!/usr/bin/env python3
"""Export `boundary.qnt`'s `graph` configuration's whole reachable state graph as
`boundary.graph.json`.

    python3 boundary.py regen          # rewrite boundary.graph.json (run inside `nix develop`)
    python3 boundary.py regen --check  # fail if the checked-in fixture is stale
    python3 boundary.py regen graphLocked  # rewrite only that module's fixture

How: `quint compile --target=tlaplus` turns the model into TLA+; TLC (bundled in Apalache's jar,
which ships with quint) enumerates it with `VIEW <<mach, envr>>`, so a node is the machine and
environment state alone; a wrapper module `PrintT`s every (state, event, commands, next state)
it evaluates; this script parses those lines. TLC's own `-dump dot` is not enough: it merges
edges between the same two states and carries neither the event nor the commands.
"""

import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
# The model modules to export, their fixtures, and what the Rust test needs to know of each
# (`module graph` and `module graphDecrypt` of `boundary.qnt`).
GRAPHS = [
    ("graph", "boundary.graph.json", {"docs": 2, "slots": 2, "max_locked": 1, "decrypt": False}),
    ("graphDecrypt", "decrypt.graph.json", {"docs": 2, "slots": 1, "max_locked": 1, "decrypt": True}),
    ("graphServe", "serve.graph.json", {"docs": 2, "slots": 1, "max_locked": 1, "decrypt": False, "serve": True}),
    ("graphLocked", "locked.graph.json", {"docs": 2, "slots": 1, "max_locked": 1, "decrypt": False, "card": True, "found": True}),
]


def wrapper(main: str) -> str:
    prefix = f"{main}_boundary_"
    return f"""---- MODULE BoundaryEdges ----
EXTENDS {main}, TLC
View == <<{prefix}mach, {prefix}envr>>
EdgeNext == q_step /\\ PrintT(<<"EDGE", {prefix}mach, {prefix}envr, {prefix}lastEvent', {prefix}lastCmds', {prefix}mach', {prefix}envr'>>)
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
        tla = subprocess.run(
            ["quint", "compile", "--target=tlaplus", f"--main={main}", "--step=anyStep",
             str(HERE / "boundary.qnt")],
            check=True, capture_output=True, text=True,
        ).stdout
        # Apalache's `:=` assignment is `=` for TLC.
        (tmp / f"{main}.tla").write_text(tla.replace(":=", "="))
        (tmp / "BoundaryEdges.tla").write_text(wrapper(main))
        (tmp / "BoundaryEdges.cfg").write_text(CFG)
        run = subprocess.run(
            ["java", "-Xmx8G", "-Xss515m", "-XX:+UseParallelGC", "-cp", str(find_jar()), "tlc2.TLC",
             "-workers", "1", "-metadir", str(tmp / "meta"), "BoundaryEdges.tla"],
            cwd=tmp, capture_output=True, text=True,
        )
        # TLC's own diagnosis (an invariant, a type error in the model) is on its stdout.
        assert run.returncode == 0, f"TLC exited {run.returncode}:\n" + "\n".join(
            line for line in run.stdout.splitlines() if not line.startswith("<<")
        )[-3000:]
        out = run.stdout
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
            return [plain(x) for _, x in sorted(body.items(), key=lambda kv: kv[0])]
    return v


def canon(x) -> str:
    return json.dumps(x, sort_keys=True, separators=(",", ":"))


def node(m, env, config) -> str:
    """The node of a (machine, environment) pair, as the text `conformance.rs` projects the Rust
    machine and its driver to. A trapped machine is one node, whatever else it held."""
    if m["trapped"]:
        return "trapped"
    docs = "".join({"none": "n", "loading": "l", "loaded": "L"}[d] for d in m["docs"])
    slots = []
    for t, ep, landed, stale, rot in zip(m["enc"], env["ep"], env["landed"], env["stale"], env["rot"]):
        if t["phase"] == "free":
            slots.append("free")
        else:
            lost = "!" if t["lost"] else ""
            flags = ("L" if landed else "") + ("S" if stale else "") + ("R" if rot else "")
            slots.append(f"{t['phase']}@{t['doc']}{lost}[e{ep}{flags}]")
    dec = m["dec"]
    dec = "free" if dec["phase"] == "free" else f"{dec['phase']}@{dec['doc']}"
    # the serve slot is part of the node only where the configuration has one
    srv = f" srv={m['srv']}" if config.get("serve") else ""
    # the kinds of the locked operations are part of the node only where the configuration has them
    kinds = (f" qc={int(m['qcard'])} ac={int(m['acard'])} card={int(m['card'])}"
             if config.get("card") else "")
    kinds += f" qf={m['qf']} af={m['af']}" if config.get("found") else ""
    digits = lambda xs: "".join(str(x) for x in xs)
    return (f"docs={docs} ev={digits(m['evictWanted'])} enc={','.join(slots)} dec={dec}{srv}{kinds} "
            f"q={m['queued']} act={m['act']} epoch={digits(env['epoch'])} und={digits(env['underiv'])} "
            f"left={env['left']} "
            f"bump={digits(env['pendBump'])}")



# The fields of an event and of a command that mean something for its kind.
EVENT_FIELDS = {
    "req_enc": ("slot", "doc"), "req_dec": ("doc",), "req_srv": (), "req_card": (), "req_found": ("doc",), "req_locked": (),
    "hydrate": ("doc", "res"), "encrypt": ("slot", "res"), "decrypt": ("res",), "srv": ("res",),
    "apply": ("slot", "res"), "lock": (), "begin": ("res",), "run": ("res",),
    "commit": ("res",), "rollback": ("res",), "reopen": ("res",), "land": ("slot",),
    "settle": ("slot", "ok"), "evict": ("doc",), "lost": (),
}
CMD_FIELDS = {
    "Hydrate": ("doc",), "Encrypt": ("slot", "doc"), "Decrypt": ("doc",), "Serve": (), "Served": ("arg",),
    "ApplyEncrypt": ("slot",), "DropEncrypt": ("slot",), "Evict": ("doc",),
    "AcquireLock": (), "Begin": (), "Run": (), "Commit": (), "Rollback": (), "Reopen": (),
    "ReleaseLock": (), "Reply": ("arg",), "Encrypted": ("slot", "arg"), "Decrypted": ("arg",),
    "Trap": ("arg",),
}


def event(e):
    fields = EVENT_FIELDS[e["kind"]]
    out = {"kind": e["kind"]} | {f: e[f] for f in fields}
    if e["kind"] == "run" and e["res"] == "done":
        out |= {"hyd": e["hyd"], "bump": e["bump"]}
    return out


def cmds(cs):
    out = []
    for c in cs:
        o = {"kind": c["kind"]} | {f: c[f] for f in CMD_FIELDS[c["kind"]]}
        if c["kind"] == "Encrypted" and c["arg"] == "done":
            o["epoch"] = c["epoch"]
        if c["kind"] == "Reply" and c["arg"] == "found":
            o["doc"] = c["doc"]
        out.append(o)
    return sorted(out, key=canon)


def build(main: str, config: dict) -> dict:
    edge_lines, log = tlc_edges(main)
    raw = []
    for line in edge_lines:
        _, m, env, ev, cs, m2, env2 = plain(parse(line))
        raw.append((node(m, env, config), event(ev), cmds(cs), node(m2, env2, config)))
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
        "generated_by": "boundary.py regen; see README.md",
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
    # `regen graphLocked` rewrites only the named modules' fixtures, for a model under development
    only = [a for a in args[1:] if not a.startswith("--")]
    for module, fixture, config in GRAPHS:
        if only and module not in only:
            continue
        graph = build(module, config)
        text = dump(graph)
        n_edges = sum(len(row) // 3 for row in graph["edges"])
        print(f"{fixture}: {len(graph['nodes'])} nodes, {len(graph['events'])} events, "
              f"{n_edges} edges, {len(text) / 1e6:.2f} MB; TLC: {graph['tlc']}", file=sys.stderr)
        path = HERE / fixture
        if "--check" in args:
            if path.read_text() != text:
                sys.exit(f"{fixture} is stale: run `python3 boundary.py regen`")
        else:
            path.write_text(text)


main()

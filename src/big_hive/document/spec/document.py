#!/usr/bin/env python3
"""Export `document.qnt`'s graph configurations' whole reachable state graphs as
`*.graph.json`.

    python3 document.py regen          # rewrite the fixtures (run inside `nix develop`)
    python3 document.py regen --check  # fail if a checked-in fixture is stale

How: `quint compile --target=tlaplus` turns the model into TLA+; TLC (bundled in Apalache's jar,
which ships with quint) enumerates it with `VIEW <<st>>`, so a node is the machine and world state
alone; a wrapper module `PrintT`s every (state, event, commands, next state) it evaluates; this
script parses those lines. TLC's own `-dump dot` is not enough: it merges edges between the same
two states and carries neither the event nor the commands. The arrangement is that of
`keyhive_boundary/spec/boundary.py`.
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
    ("graphPark", "park.graph.json",
     {"remotes": 1, "nlocal": 0, "burst": 1, "writers": 1, "qcap": 1, "stale_max": 1, "members": 1,
      "toggle_readable": True, "interest": True, "fails": True, "undecided": False,
      "atomic_cancel": True, "stop_queued": False}),
    ("graphWrite", "write.graph.json",
     {"remotes": 0, "nlocal": 2, "burst": 2, "writers": 1, "qcap": 2, "stale_max": 1, "members": 1,
      "toggle_readable": False, "interest": False, "fails": True, "undecided": False,
      "atomic_cancel": True, "stop_queued": False}),
    ("graphWriters", "writers.graph.json",
     {"remotes": 0, "nlocal": 2, "burst": 1, "writers": 2, "qcap": 2, "stale_max": 1, "members": 0,
      "toggle_readable": False, "interest": False, "fails": True, "undecided": False,
      "atomic_cancel": True, "stop_queued": False}),
    ("graphMixed", "mixed.graph.json",
     {"remotes": 1, "nlocal": 1, "burst": 1, "writers": 1, "qcap": 1, "stale_max": 1, "members": 0,
      "toggle_readable": False, "interest": False, "fails": True, "undecided": False,
      "atomic_cancel": True, "stop_queued": False}),
    ("graphCancel", "cancel.graph.json",
     {"remotes": 1, "nlocal": 0, "burst": 1, "writers": 1, "qcap": 1, "stale_max": 1, "members": 1,
      "toggle_readable": False, "interest": True, "fails": True, "undecided": False,
      "atomic_cancel": False, "stop_queued": True}),
]


def wrapper(main: str) -> str:
    prefix = f"{main}_document_"
    return f"""---- MODULE DocumentEdges ----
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
                 str(HERE / "document.qnt")],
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
        (tmp / "DocumentEdges.tla").write_text(wrapper(main))
        (tmp / "DocumentEdges.cfg").write_text(CFG)
        out = subprocess.run(
            ["java", "-Xmx8G", "-Xss515m", "-XX:+UseParallelGC", "-cp", str(find_jar()), "tlc2.TLC",
             "-workers", "1", "-metadir", str(tmp / "meta"), "DocumentEdges.tla"],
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
            return [plain(x) for _, x in sorted(body.items(), key=lambda kv: kv[0])]
    return v


def canon(x) -> str:
    return json.dumps(x, sort_keys=True, separators=(",", ":"))


def ids(xs) -> str:
    return "".join(str(x) for x in sorted(xs)) or "-"


def seq(xs) -> str:
    return ".".join(str(x) for x in xs) or "-"


def node(s) -> str:
    """The node of a state, as the text `conformance.rs` projects the Rust machine and its
    driver to. A stopped machine is one node, whatever else it held."""
    if s["stopped"]:
        return "stopped"
    ph = {"cold": "c", "hyd": "h", "live": "l", "parked": "p"}[s["phase"]]
    rm = {"-": "-", "up": "u", "behind": "b", "applying": "a", "blocked": "k"}[s["remote"]]
    fr = {"cur": "c", "stale": "s", "pub": "p"}[s["frontier"]]
    pub = f"[{s['pubRev']}:{ids(s['pubHeads'])}]" if s["frontier"] == "pub" else ""
    wb = s["wb"]
    w = {"idle": "i", "enc": "e", "com": "m"}[s["writes"]]
    if s["writes"] != "idle":
        w += (f"[{wb['tk']}.{seq(wb['ids'])}.{wb['row']}.{'i' if wb['ingest'] else 'w'}"
              f".{wb['attempts']}@{wb['by']}]")
    queue = "|".join(f"{q['tk']}{'i' if q['ingest'] else 'w'}{seq(q['ids'])}@{q['by']}"
                     for q in s["queue"]) or "-"
    flag = lambda b: "1" if b else "0"
    tree = ".".join(ids(revision) for revision in s["tree"]) or "-"
    return (
        f"{ph}{rm} A{ids(s['applied'])}@{s['appliedRev']} K{s['known']} F{s['frev']}{fr}{pub} "
        f"M{ids(s['missing'])} W{w} Q{queue} "
        f"r{flag(s['reads'])}h{flag(s['h'])}i{flag(s['interest'])} T{ids(s['told'])} "
        f"S{s['stopping']} b{flag(s['backoff'])}a{flag(s['aw'])}R{flag(s['readable'])}V{s['cov']}"
        f"U{flag(s['aud'])}{flag(s['audIn'])}{flag(s['rebuild'])} "
        f"|T{tree} k{ids(s['keys'])} w{s['wfrev']} e{s['epoch']}/{s['encEp']} "
        f"s{ids(s['hsnap'])}/{ids(s['dsnap'])} H{ids(s['hubKeys'])}/{s['hubEpoch']} "
        f"d{flag(s['rd'])} n{s['nextId']} m{s['membersLeft']} q{flag(s['stopReq'])}"
    )


# The fields of an event and of a command that mean something for its kind.
EVENT_FIELDS = {
    "req_write": ("w",), "req_ingest": ("a", "w"), "remote_commit": ("a",), "key": ("a",), "member": ("a",),
    "hyd": ("res",), "dec": ("res",), "enc": ("res",), "com": ("res",), "pub": ("res",),
    "stop_ans": ("res",), "aud_ans": ("res",),
}
CMD_FIELDS = {
    "Hydrate": (), "Decrypt": ("a", "set"), "Prepare": ("w", "set"), "Commit": ("set", "b", "c"),
    "Settle": ("s",), "Reply": ("a", "s", "set"), "Ingested": ("a", "s"),
    "Notify": ("s", "set"), "Publish": ("a", "set"), "Cancel": (), "NewActor": ("w",), "Cover": (), "Audit": (),
    "Stopped": (), "StopRefused": (),
}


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
        "generated_by": "document.py regen; see README.md",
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
                sys.exit(f"{fixture} is stale: run `python3 document.py regen`")
        else:
            path.write_text(text)
    print(f"total {total / 1e6:.2f} MB", file=sys.stderr)


main()

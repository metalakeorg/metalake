"""Carga las 275 raise_<condición> emitidas en un Postgres 17 desechable y llama a cada una con sus parámetros
obligatorios (y la primera razón si es internal): cada una tiene que lanzar su SQLSTATE y llevar en D su condición.

    probar_todas.py <raise_todas.sql> <render.sql> <conditions.toml>
"""

import json
import subprocess
import sys
import time
import tomllib
from pathlib import Path

raise_sql, render_sql, conditions = (Path(a) for a in sys.argv[1:4])
NAME, SCHEMA = "metalake-transport-todas-pg", "metalake"
cat = tomllib.loads(conditions.read_text(encoding="utf-8"))["conditions"]


def sh(*args, inp=None):
    return subprocess.run(args, input=inp, capture_output=True, text=True, encoding="utf-8")


def psql(text):
    return sh("docker", "exec", "-i", NAME, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-qAt", inp=text)


def value(p):
    t = p["type"]
    if t in ("commit_seq", "number", "size"):
        return "7"
    if t == "list":
        return "array['a', 'b']"
    return "'x'"


sh("docker", "rm", "-f", NAME)
run = sh("docker", "run", "-d", "--name", NAME, "-e", "POSTGRES_PASSWORD=x", "postgres:17")
assert run.returncode == 0, run.stderr
try:
    for _ in range(60):
        # the image starts a server, initialises, stops it and starts the real one: wait for the second "ready"
        if sh("docker", "logs", NAME).stderr.count("ready to accept connections") >= 2 and psql("select 1").returncode == 0:
            break
        time.sleep(1)
    load = psql(f"create schema {SCHEMA};\n" + render_sql.read_text(encoding="utf-8").replace("@schema@", SCHEMA)
                + raise_sql.read_text(encoding="utf-8").replace("@schema@", SCHEMA))
    assert load.returncode == 0, load.stderr[-2000:]
    count = psql(f"select count(*) from pg_proc p join pg_namespace n on n.oid = p.pronamespace "
                 f"where n.nspname = '{SCHEMA}' and p.proname like 'raise\\_%'").stdout.strip()
    calls = ["create temp table got(name text, state text, detail text);"]
    expected = {}
    for name, c in cat.items():
        args = [f"{json.dumps(p['name'])} => {value(p)}" for p in c.get("params", []) if not p.get("optional")]
        want = name
        if c.get("class") == "internal":
            sub, sc = next(iter(c["sub"].items()))
            args += [f"{json.dumps(p['name'])} => {value(p)}" for p in sc.get("params", []) if not p.get("optional")]
            args.append(f"reason => '{sub}'")
            want = f"{name}.{sub}"
        expected[name] = (c["sqlstate"], want)
        calls.append(
            f"do $t$ declare s text; d text; begin perform {SCHEMA}.raise_{name.lower()}({', '.join(args)}); "
            f"exception when others then get stacked diagnostics s = returned_sqlstate, d = pg_exception_detail; "
            f"insert into got values ('{name}', s, d); end $t$;"
        )
    calls.append("select name, state, detail from got;")
    out = psql("\n".join(calls))
    assert out.returncode == 0, out.stderr[-2000:]
    rows = {}
    for line in out.stdout.splitlines():
        name, state, detail = line.split("|", 2)
        rows[name] = (state, json.loads(detail)["condition"])
    wrong = [f"{n}: {rows.get(n)} != {e}" for n, e in expected.items() if rows.get(n) != e]
    print(f"{count} funciones cargadas; {len(rows)} lanzadas; {len(wrong)} mal")
    for w in wrong[:20]:
        print("  ", w)
    sys.exit(1 if wrong or int(count) != len(cat) else 0)
finally:
    sh("docker", "rm", "-f", NAME)

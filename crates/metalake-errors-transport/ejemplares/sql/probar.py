"""Prueba de los ejemplares de SQL contra un Postgres 17 desechable en Docker: render da el mismo texto que
Condition::message() en Rust (los mensajes esperados son los de las pruebas de Rust), y cada raise_<condición> lanza
C, M y D como dice el contrato.

    probar.py        (levanta el contenedor metalake-transport-pg, prueba y lo borra)
"""

import json
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "metalake-transport-pg"
SCHEMA = "metalake"


def sh(*args, check=True):
    return subprocess.run(args, capture_output=True, text=True, encoding="utf-8", check=check)


def psql(sql):
    return sh("docker", "exec", "-i", NAME, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-v",
              "VERBOSITY=verbose", "-qAt", "-c", sql, check=False)


def load(file):
    text = (HERE / file).read_text(encoding="utf-8").replace("@schema@", SCHEMA)
    p = subprocess.run(["docker", "exec", "-i", NAME, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-q"],
                       input=text, capture_output=True, text=True, encoding="utf-8")
    assert p.returncode == 0, p.stderr


def raised(sql):
    """El ErrorResponse de una llamada: (C, M, D)."""
    err = psql(sql).stderr
    code = message = detail = None
    for line in err.splitlines():
        if line.startswith("ERROR:"):
            code, _, message = line[len("ERROR:"):].strip().partition(": ")
        elif line.startswith("DETAIL:"):
            detail = line[len("DETAIL:"):].strip()
    return code, message, detail


failures = []


def check(what, got, want):
    ok = got == want
    print(f"{'ok ' if ok else 'MAL'} {what}" + ("" if ok else f"\n     got  {got!r}\n     want {want!r}"))
    if not ok:
        failures.append(what)


sh("docker", "rm", "-f", NAME, check=False)
sh("docker", "run", "-d", "--name", NAME, "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:17")
try:
    for _ in range(60):
        # the image starts a server, initialises, stops it and starts the real one: wait for the second "ready"
        if sh("docker", "logs", NAME, check=False).stderr.count("ready to accept connections") >= 2:
            break
        time.sleep(1)
    time.sleep(2)
    psql(f"create schema {SCHEMA}")
    load("render.sql")
    load("raise.sql")

    # render: los mismos textos que Rust (tests/ui_api.rs, tests/fronteras.rs)
    def render(template, shown):
        out = psql(f"select {SCHEMA}.render($t${template}$t$, $j${json.dumps(shown)}$j$::jsonb)")
        assert out.returncode == 0, out.stderr
        return out.stdout.rstrip("\n")

    check("render: todos los parámetros",
          render("sequence out of range: table <table>, seq <seq>, stable <stable>, value <value>",
                 {"table": "demo.t", "seq": "999999", "stable": "4", "value": "999999"}),
          "sequence out of range: table demo.t, seq 999999, stable 4, value 999999")
    tnf = "table <table> not found (at statement start): ref <ref>[, namespace <namespace>][, pipeline <pipeline>][, seq <seq>][, tables <tables>]"
    check("render: un opcional presente, los demás fuera",
          render(tnf, {"table": "demo.missing", "ref": "main", "namespace": "demo"}),
          "table demo.missing not found (at statement start): ref main, namespace demo")
    esf = "engine statement failed[, engine <engine>][, url <url>][, status <status>]: <cause>"
    check("render: la coma pasa a dos puntos cuando el primer parámetro es opcional",
          render(esf, {"engine": "trino", "url": "http://trino:8080/v1/statement", "status": "200",
                       "cause": "SYNTAX_ERROR: line 1:1: mismatched input"}),
          "engine statement failed: engine trino, url http://trino:8080/v1/statement, status 200: SYNTAX_ERROR: line 1:1: mismatched input")
    check("render: sin opcionales", render(esf, {"cause": "x"}), "engine statement failed: x")
    check("render: un valor con comas no mueve la coma",
          render(esf, {"engine": "a, b", "cause": "c"}), "engine statement failed: engine a, b: c")

    # raise_<condición>: C, M y D
    code, message, detail = raised(f"select {SCHEMA}.raise_cannot_drop_ref('main')")
    check("raise_cannot_drop_ref: C", code, "55000")
    check("raise_cannot_drop_ref: M", message, "cannot drop ref main")
    check("raise_cannot_drop_ref: D", json.loads(detail or "null"),
          {"condition": "CANNOT_DROP_REF", "params": {"ref": "main"}})

    code, message, detail = raised(
        f"select {SCHEMA}.raise_table_not_found('demo.missing', 'main', namespace => 'demo', reason => 'AT_STATEMENT_START')")
    check("raise_table_not_found: C", code, "42P01")
    check("raise_table_not_found: M", message, "table demo.missing not found (at statement start): ref main, namespace demo")
    check("raise_table_not_found: D", json.loads(detail or "null"),
          {"condition": "TABLE_NOT_FOUND.AT_STATEMENT_START",
           "params": {"table": "demo.missing", "ref": "main", "namespace": "demo"}})

    code, message, detail = raised(
        f"select {SCHEMA}.raise_table_not_found('t', 'main', tables => array['a', 'b, c'])")
    check("raise_table_not_found con lista: M", message, "table t not found: ref main, tables a, b, c")
    check("raise_table_not_found con lista: D, la lista en su forma de cable (JSON), sin perder la coma de un elemento",
          json.loads(json.loads(detail or "null")["params"]["tables"]), ["a", "b, c"])

    code, message, _ = raised(f"select {SCHEMA}.raise_table_not_found('t', 'main', reason => 'NOWHERE')")
    check("raise_table_not_found: una razón que no existe es un error interno", code, "XX000")

    code, message, detail = raised(f"select {SCHEMA}.raise_table_snapshot_conflict('demo.t')")
    check("raise_table_snapshot_conflict: C", code, "40001")
    check("raise_table_snapshot_conflict: M", message, "table demo.t snapshot conflict")
finally:
    sh("docker", "rm", "-f", NAME, check=False)

print(f"{len(failures)} fallos")
sys.exit(1 if failures else 0)

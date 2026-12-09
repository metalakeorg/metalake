"""The vectors of the postgres boundary's encode (paso 8): each raise_<condition>, generated for every condition of the
catalog, gives the C, M and D its vector says, in a disposable Postgres 17.

    probar_vectores.py <raise.sql of every condition>
"""

import json
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME, SCHEMA = "metalake-transport-vectores-pg", "metalake"
raise_sql = Path(sys.argv[1])


def sh(*args, inp=None):
    return subprocess.run(args, input=inp, capture_output=True, text=True, encoding="utf-8")


def psql(text):
    return sh("docker", "exec", "-i", NAME, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-qAt", inp=text)


def q(s):
    return "'" + s.replace("'", "''") + "'"


vectors = [v for v in json.loads((HERE.parents[1] / "vectores.json").read_text(encoding="utf-8"))["vectors"]
           if v["boundary"] == "postgres" and "encode" in v["codec"]]
sh("docker", "rm", "-f", NAME)
assert sh("docker", "run", "-d", "--name", NAME, "-e", "POSTGRES_PASSWORD=x", "postgres:17").returncode == 0
try:
    # the image starts a server, initialises, stops it and starts the real one: wait for the second "ready"
    for _ in range(90):
        if sh("docker", "logs", NAME).stderr.count("ready to accept connections") >= 2 and psql("select 1").returncode == 0:
            break
        time.sleep(1)
    load = psql(f"create schema {SCHEMA};\n" + (HERE / "render.sql").read_text(encoding="utf-8").replace("@schema@", SCHEMA)
                + raise_sql.read_text(encoding="utf-8").replace("@schema@", SCHEMA))
    assert load.returncode == 0, load.stderr[-1500:]
    wrong = []
    for v in vectors:
        args = ", ".join(f"{json.dumps(k)} => {q(x)}" for k, x in v["params"].items())
        out = psql(f"do $t$ declare c text; m text; d text; begin perform {SCHEMA}.raise_{v['condition'].lower()}({args}); "
                   f"exception when others then get stacked diagnostics c = returned_sqlstate, m = message_text, "
                   f"d = pg_exception_detail; raise notice '%|%|%', c, m, d; end $t$;")
        notice = next((l for l in out.stderr.splitlines() if l.startswith("NOTICE:")), "")
        c, m, d = notice.removeprefix("NOTICE:").strip().split("|", 2)
        want = v["slot"]
        if (c, m) != (want["C"], want["M"]) or json.loads(d) != json.loads(want["D"]):
            wrong.append(f"{v['id']}: {(c, m, d)}")
    print(f"{len(vectors)} vectores de postgres (encode); {len(wrong)} mal")
    for w in wrong:
        print("  ", w)
    sys.exit(1 if wrong or not vectors else 0)
finally:
    sh("docker", "rm", "-f", NAME)

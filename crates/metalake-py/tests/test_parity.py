"""Checks that each command and each option of the command line has an equivalent in the Python API.

The test reads the commands and the options from the `--help` output of each command, and fails if one has no
equivalent. The `metalake-client` tests check the behavior. The test excludes the commands that run in the
foreground, `iceberg serve` and `ui`, and the terminal options, such as `--format`. Python methods without a command,
such as `append`, are intentional.
"""

import inspect
import re

import pytest

import metalake

Lake = metalake.Lake

FACES = {
    ("init",): (metalake.init, {}),
    ("status",): (Lake.status, {}),
    ("sql",): (Lake.sql, {}),
    ("refs",): (Lake.refs, {}),
    ("branch", "list"): (Lake.refs, {}),
    ("branch", "create"): (Lake.branch, {"from": "start"}),
    ("branch", "delete"): (Lake.delete_branch, {}),
    ("tag", "list"): (Lake.refs, {}),
    ("tag", "create"): (Lake.tag, {"from": "start"}),
    ("tag", "delete"): (Lake.delete_tag, {}),
    ("merge",): (Lake.merge, {"table": "tables"}),
    ("register",): (Lake.register, {"as": "table", "ref": "on"}),
    ("register-schema",): (Lake.register_schema, {"as": "schema", "ref": "on"}),
    ("log",): (Lake.log, {}),
    ("migrate",): (metalake.migrate, {}),
    ("retain",): (Lake.retain, {}),
    ("maintain",): (Lake.maintain, {"ref": "on"}),
    ("stop",): (metalake.stop, {}),
    ("iceberg", "on-commit"): (metalake.Iceberg.on_commit, {"ref": "on"}),
    ("iceberg", "on-load"): (metalake.Iceberg.on_load, {"ref": "on"}),
    ("iceberg", "status"): (metalake.Iceberg.status, {"ref": "on"}),
    ("changes",): (metalake.Table.changes, {}),
    ("follow",): (metalake.Table.follow, {"latest": "start"}),
    ("ingest",): (metalake.Table.writer, {}),
    ("pipeline", "create"): (Lake.create_pipeline, {}),
    ("pipeline", "list"): (Lake.pipelines, {}),
    ("pipeline", "describe"): (Lake.pipeline, {}),
    ("pipeline", "suspend"): (metalake.Pipeline.suspend, {}),
    ("pipeline", "resume"): (metalake.Pipeline.resume, {}),
    ("pipeline", "drop"): (metalake.Pipeline.drop, {}),
    ("iceberg", "stop"): (metalake.Iceberg.stop, {}),
    ("iceberg", "connect"): (metalake.Iceberg.properties, {}),
    ("engine", "add"): (Lake.add_engine, {}),
    ("engine", "list"): (Lake.engines, {}),
    ("engine", "remove"): (Lake.remove_engine, {}),
    ("engine", "check"): (metalake.Engine.check, {}),
    ("credential", "add"): (Lake.add_credential, {"option": "options", "option-env": "options_env"}),
    ("credential", "list"): (Lake.credentials, {}),
    ("credential", "remove"): (Lake.remove_credential, {}),
}

TERMINAL = {"help", "version", "lake", "format", "yes"}
FOREGROUND = {("iceberg", "serve"), ("ui",)}
ELSEWHERE = {
    ("retain", "grace"): Lake.grace,
    ("sql", "file"): Lake.sql,
    ("follow", "position-file"): metalake.Table.follow,
    ("ingest", "input"): metalake.Writer.write,
    ("ingest", "version-column"): metalake.Writer.write,
    ("ingest", "batch-lines"): metalake.Writer.write,
    ("pipeline", "file"): Lake.create_pipeline,
    ("iceberg", "ref"): Lake.on,
    ("changes", "ref"): Lake.on,
    ("follow", "ref"): Lake.on,
    ("ingest", "ref"): Lake.on,
    ("pipeline", "ref"): Lake.on,
}


def said(capfd, *args):
    capfd.readouterr()
    assert metalake._cli(["metalake", *args, "--help"]) == 0
    return capfd.readouterr().out


def verbs(text):
    listed = text.split("Commands:")[1].split("\n\n")[0] if "Commands:" in text else ""
    names = [line.split()[0] for line in listed.splitlines() if line.strip()]
    return [name for name in names if name != "help"]


def flags(text):
    return set(re.findall(r"--([a-z][a-z-]*)", text)) - TERMINAL


def commands(capfd):
    for verb in verbs(said(capfd)):
        below = verbs(said(capfd, verb))
        if below:
            yield from ((verb, name) for name in below)
        else:
            yield (verb,)


def test_cli_verbs_in_python(capfd):
    assert set(commands(capfd)) - FOREGROUND == set(FACES)


def test_cli_verb_discovery(capfd):
    found = set(commands(capfd))
    assert ("merge",) in found and ("branch", "create") in found and len(found) >= 12


@pytest.mark.parametrize("command", FACES, ids=" ".join)
def test_cli_options_in_python(capfd, command):
    face, renamed = FACES[command]
    parameters = set(inspect.signature(face).parameters)
    for flag in flags(said(capfd, *command)):
        if (command[0], flag) in ELSEWHERE:
            continue
        name = renamed.get(flag, flag.replace("-", "_"))
        assert name in parameters, f"{' '.join(command)} --{flag} has no `{name}` in Python"


def test_cli_aliases_callable():
    assert all(callable(face) for face in ELSEWHERE.values())

"""Q5's runner without a catalog: the order of the blocks and the commands it gives each client."""

from __future__ import annotations

from types import SimpleNamespace

import runner


def test_order_is_seeded_and_complete():
    a = runner.order([1, 10, 100, 1000], 20261211)
    assert a == runner.order([1, 10, 100, 1000], 20261211)
    assert sorted(a) == sorted((s, k) for s in "MP" for k in (1, 10, 100, 1000))


def args(**over):
    base = dict(direct=False, m_binary="q5-commit-m", jar="/opt/q5/q5-commit-p.jar", commits="/work/commits",
                commits_host="/host/commits", commits_reach="/commits", pg_port=5432, s3_port=443, network="q5",
                container_env_file=None, image="q5-harness")
    return SimpleNamespace(**(base | over))


def test_clients_run_in_their_own_namespace():
    m = runner.Clients(args()).command("M", "seed", "--k", "1")
    assert m[:2] == ["docker", "run"] and "NET_ADMIN" in m and m[m.index("q5-harness") + 1] == "commit-entry.sh"
    assert m[-4:] == ["q5-commit-m", "seed", "--k", "1"]
    p = runner.Clients(args()).command("P", "run")
    assert p[-4:] == ["java", "-jar", "/opt/q5/q5-commit-p.jar", "run"]


def test_direct_runs_plain_processes():
    assert runner.Clients(args(direct=True, m_binary="target/q5-commit-m")).command("M", "check") == [
        "target/q5-commit-m", "check"]

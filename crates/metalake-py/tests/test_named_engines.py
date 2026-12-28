"""Tests of the external engines in `metalake.toml`: registration without a running engine, list, search and removal. An
invalid configuration is not stored. The file contains the name of the environment variable, but not the secret."""

import pytest

import metalake


@pytest.fixture(scope="module")
def directory(tmp_path_factory):
    directory = tmp_path_factory.mktemp("engines")
    yield directory
    metalake._cli(["metalake", "--lake", str(directory / "lake"), "stop"])


@pytest.fixture(scope="module")
def lake(directory):
    return metalake.init(directory / "lake")


@pytest.fixture(autouse=True)
def no_engine_named(lake):
    """Removes the external engines before each test."""
    for engine in lake.engines():
        lake.remove_engine(engine.name)


def test_named_listed_found_and_forgotten(lake, directory):
    added = lake.add_engine(
        "trino_prod", url="https://trino.example:8443", user="ana", token_env="TRINO_TOKEN"
    )
    assert (added.name, added.type, added.url, added.user) == ("trino_prod", "trino", "https://trino.example:8443", "ana")
    assert added.auth == "token from $TRINO_TOKEN"
    assert added.catalog == "lake"

    written = (directory / "metalake.toml").read_text()
    assert "[engines.trino_prod]" in written
    assert 'token_env = "TRINO_TOKEN"' in written

    assert [e.name for e in lake.engines()] == ["trino_prod"]
    assert lake.engine("trino_prod").url == "https://trino.example:8443"

    with pytest.raises(metalake.UsageError, match="engine trino_prod already exists"):
        lake.add_engine("trino_prod", url="https://other:8443", user="ana")
    assert lake.add_engine("trino_prod", url="https://other:8443", user="ana", replace=True).url == "https://other:8443"

    lake.remove_engine("trino_prod")
    assert lake.engines() == []
    with pytest.raises(metalake.UsageError, match="engine trino_prod not found"):
        lake.engine("trino_prod")


@pytest.mark.parametrize(
    ("name", "kwargs", "says"),
    [
        ("Trino-Prod", {"url": "https://t:8443", "user": "ana"}, r"name \(malformed\)"),
        ("t", {"url": "ftp://t", "user": "ana"}, r"url \(unsupported scheme\)"),
        ("t", {"url": "https://t:8443"}, r"credential \(missing user\)"),
        ("t", {"url": "https://t:8443", "user": "ana", "type": "oracle"}, r"option value \(unsupported value\)"),
    ],
)
def test_refused_before_it_is_written(lake, name, kwargs, says):
    with pytest.raises(metalake.UsageError, match=says):
        lake.add_engine(name, **kwargs)
    assert lake.engines() == []

"""Connections of external engines to the lake, from the profile of each engine. `lake.iceberg` calls these functions.

Each engine requires its Python library. MetaLake does not install the libraries, and imports each one on its first
use. The functions return the native object of the engine.
"""

import json
import threading
from types import SimpleNamespace
import warnings
from typing import Any

from ._metalake import _raised


NOTE_ACTIONS = ("install", "upgrade", "configure", "set")


def _condition(name, params, note=None):
    """Returns the exception of a condition, with its message rendered by the extension. The note of the exception (PEP
    678) contains the solution, in the format `action: value`."""
    wire = {
        key: json.dumps(list(value)) if isinstance(value, (list, tuple)) else str(value)
        for key, value in params.items()
    }
    exception = _raised(name, wire)
    if note:
        assert note.split(": ", 1)[0] in NOTE_ACTIONS, note
        exception.add_note(note)
    return exception

SPARK_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
HADOOP_CLASSPATH = "HADOOP_CLASSPATH"


def _engine(module, method, extra):
    """Imports the module of an engine. If the library is not installed, raises an exception with the `pip` command."""
    import importlib

    try:
        return importlib.import_module(module)
    except ImportError as missing:
        raise _condition(
            "PYTHON_LIBRARY_NOT_INSTALLED.MISSING",
            {"library": module, "operation": f"iceberg.{method}", "extra": extra},
            f"install: pip install 'metalake[{extra}]'",
        ) from missing


def pyiceberg(profile):
    """Returns a PyIceberg catalog of the lake, with the name in the profile."""
    catalog = _engine("pyiceberg.catalog", "pyiceberg", "pyiceberg")
    return catalog.load_catalog(profile.name, **profile.properties)


def duckdb(profile, connection):
    """Attaches the lake to `connection`, or to a new DuckDB connection."""
    if connection is None:
        connection = _engine("duckdb", "duckdb", "duckdb").connect()
    for statement in profile.statements:
        connection.execute(statement)
    return connection


def spark(profile, session):
    """Connects `session` to the lake. The default is the active SparkSession, or a new local session with the Iceberg
    library."""
    pyspark = _engine("pyspark", "spark", "spark")
    _same_version("Spark", pyspark.__version__, profile, "iceberg-spark-runtime-")
    from pyspark.sql import SparkSession

    if session is None:
        session = SparkSession.getActiveSession()
    if session is None:
        builder = SparkSession.builder.appName("metalake")
        for key, value in {**profile.startup, **profile.properties}.items():
            builder = builder.config(key, value)
        return builder.getOrCreate()
    _iceberg_in(session, profile)
    for key, value in profile.properties.items():
        session.conf.set(key, value)
    return session


def _iceberg_in(session, profile):
    """Checks that a running SparkSession has the Iceberg library. Spark loads the library only at startup, but accepts
    new catalogs later."""
    jvm = getattr(session, "_jvm", None)
    if jvm is None:
        return
    try:
        jvm.org.apache.spark.util.Utils.classForName("org.apache.iceberg.spark.SparkCatalog", True, False)
    except Exception:
        start = ", ".join(f"{key}={value}" for key, value in profile.startup.items())
        raise _condition("ENGINE_LAKE_NOT_CONFIGURED", {"engine": "spark"}, f"configure: {start}") from None
    if SPARK_EXTENSIONS not in (session.conf.get("spark.sql.extensions", "") or ""):
        warnings.warn(
            f"metalake: spark extensions not set, value {SPARK_EXTENSIONS}",
            stacklevel=3,
        )


def flink(profile, environment, streaming):
    """Adds the catalog of the lake to `environment`, or to a new TableEnvironment in batch mode, or in streaming mode
    with `streaming`."""
    table = _engine("pyflink.table", "flink", "flink")
    import pyflink.version

    _same_version("Flink", pyflink.version.__version__, profile, "iceberg-flink-runtime-")
    _classpath_for(profile)
    if environment is None:
        mode = table.EnvironmentSettings.in_streaming_mode() if streaming else table.EnvironmentSettings.in_batch_mode()
        environment = table.TableEnvironment.create(mode)
    _classpath_in(profile)
    for statement in profile.statements:
        environment.execute_sql(statement).wait()
    return environment


FLINK_CLASSES = ("org.apache.iceberg.rest.RESTCatalog", "org.apache.hadoop.conf.Configuration")


def _classpath_for(profile):
    """Adds the libraries of the lake to the startup classpath of the PyFlink JVM, if the JVM is not running. Flink
    loads the Hadoop classes and the Iceberg catalog only from this classpath."""
    import os

    from pyflink import java_gateway

    if java_gateway._gateway is not None:
        return
    held = os.environ.get(HADOOP_CLASSPATH, "")
    wanted = profile.startup[HADOOP_CLASSPATH]
    if wanted not in held:
        os.environ[HADOOP_CLASSPATH] = os.pathsep.join(part for part in (held, wanted) if part)
    options = profile.startup.get("JVM_ARGS")
    held = os.environ.get("JVM_ARGS", "")
    if options and options not in held:
        os.environ["JVM_ARGS"] = " ".join(part for part in (held, options) if part)


def _classpath_in(profile):
    """Checks that the classpath of a running Flink JVM contains the libraries of the lake. Otherwise, raises an
    exception with the required classpath."""
    from pyflink.java_gateway import get_gateway

    jvm = get_gateway().jvm
    for name in FLINK_CLASSES:
        try:
            jvm.java.lang.Class.forName(name)
        except Exception:
            raise _condition(
                "ENGINE_LAKE_NOT_CONFIGURED",
                {"engine": "flink"},
                f"set: {HADOOP_CLASSPATH}={profile.startup[HADOOP_CLASSPATH]}",
            ) from None


def _same_version(engine, installed, profile, runtime):
    """Checks that the minor version of the engine is the version of the Iceberg library in the profile."""
    named = next(artifact for artifact in profile.artifacts if runtime in artifact)
    built = named.split(runtime)[1].split("_")[0].split(":")[0]
    if not installed.startswith(built + "."):
        raise _condition(
            "PYTHON_LIBRARY_NOT_INSTALLED.TOO_OLD",
            {"library": engine, "expected": built, "value": installed},
            f"install: {engine} {built}",
        )


_local: dict[tuple[str, ...], Any] = {}
_local_lock = threading.Lock()


def run_local(engine, setup, sql):
    """Runs a statement on a local engine, and returns the rows as Arrow data. The first call connects the engine with
    the statements in `setup`."""
    if engine != "duckdb":
        raise _condition("ENGINE_NOT_FOUND.USING", {"engine": engine, "engines": ["duckdb"]})
    duckdb_module = _using("duckdb")
    pyarrow = _using("pyarrow")
    with _local_lock:
        key = tuple(setup)
        connection = _local.get(key)
        if connection is None:
            connection = duckdb(SimpleNamespace(statements=setup), duckdb_module.connect())
            _local[key] = connection
        relation = connection.sql(sql)
        if relation is None:
            return pyarrow.table({})
        return _arrow_of(relation)


def _arrow_of(relation):
    """Returns the rows of a DuckDB relation as Arrow data, with the Arrow PyCapsule interface or with the method of the
    installed DuckDB version."""
    if hasattr(relation, "__arrow_c_stream__"):
        return relation
    for name in ("to_arrow_table", "fetch_arrow_table", "arrow"):
        if hasattr(relation, name):
            return getattr(relation, name)()
    raise _condition(
        "PYTHON_LIBRARY_NOT_INSTALLED.TOO_OLD",
        {"library": "duckdb", "extra": "duckdb"},
        'upgrade: pip install -U "metalake[duckdb]"',
    )


def _using(module):
    """Imports a module for `USING duckdb`. If it is not installed, raises an exception with the `pip` command for the
    current Python environment."""
    import importlib
    import sys

    try:
        return importlib.import_module(module)
    except ImportError as missing:
        raise _condition(
            "PYTHON_LIBRARY_NOT_INSTALLED.MISSING",
            {"library": module, "operation": "USING duckdb", "extra": "duckdb"},
            f'install: {sys.executable} -m pip install "metalake[duckdb]"',
        ) from missing

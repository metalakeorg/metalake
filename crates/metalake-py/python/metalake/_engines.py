# Engines from a lake's profile, imported lazily (MetaLake installs none); returns the engine's own object.

import threading
from types import SimpleNamespace
import warnings
from typing import Any

from .errors import UsageError

SPARK_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
HADOOP_CLASSPATH = "HADOOP_CLASSPATH"


def _engine(module, method, extra):
    import importlib

    try:
        return importlib.import_module(module)
    except ImportError as missing:
        raise ImportError(
            f"lake.iceberg.{method}() needs {module}: pip install 'metalake[{extra}]'"
        ) from missing


def pyiceberg(profile):
    catalog = _engine("pyiceberg.catalog", "pyiceberg", "pyiceberg")
    return catalog.load_catalog(profile.name, **profile.properties)


def duckdb(profile, connection):
    if connection is None:
        connection = _engine("duckdb", "duckdb", "duckdb").connect()
    for statement in profile.statements:
        connection.execute(statement)
    return connection


def spark(profile, session):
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
    # Spark loads a catalog from the session config the first time it is named
    for key, value in profile.properties.items():
        session.conf.set(key, value)
    return session


def _iceberg_in(session, profile):
    # a running session takes a catalog but not Iceberg's classes (fixed at start)
    jvm = getattr(session, "_jvm", None)
    if jvm is None:
        # Spark Connect: classpath is the server's
        return
    try:
        jvm.org.apache.spark.util.Utils.classForName("org.apache.iceberg.spark.SparkCatalog", True, False)
    except Exception:
        start = "".join(f"\n    .config({key!r}, {value!r})" for key, value in profile.startup.items())
        raise UsageError(f"this SparkSession started without Iceberg; start it with:{start}") from None
    if SPARK_EXTENSIONS not in (session.conf.get("spark.sql.extensions", "") or ""):
        warnings.warn(
            f"MERGE INTO and Iceberg's procedures need spark.sql.extensions={SPARK_EXTENSIONS} as the session starts",
            stacklevel=3,
        )


def flink(profile, environment, streaming):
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
    # Flink loads Hadoop and Iceberg classes only from the startup classpath
    import os

    from pyflink import java_gateway

    if java_gateway._gateway is not None:
        return
    held = os.environ.get(HADOOP_CLASSPATH, "")
    wanted = profile.startup[HADOOP_CLASSPATH]
    if wanted not in held:
        os.environ[HADOOP_CLASSPATH] = os.pathsep.join(part for part in (held, wanted) if part)
    # GCS: no quota-project file
    options = profile.startup.get("JVM_ARGS")
    held = os.environ.get("JVM_ARGS", "")
    if options and options not in held:
        os.environ["JVM_ARGS"] = " ".join(part for part in (held, options) if part)


def _classpath_in(profile):
    from pyflink.java_gateway import get_gateway

    jvm = get_gateway().jvm
    for name in FLINK_CLASSES:
        try:
            jvm.java.lang.Class.forName(name)
        except Exception:
            raise UsageError(
                f"this Flink started without the lake's jars ({name}); start it with "
                f"{HADOOP_CLASSPATH}={profile.startup[HADOOP_CLASSPATH]}"
            ) from None


def _same_version(engine, installed, profile, runtime):
    # minor version must match the Iceberg runtime's
    named = next(artifact for artifact in profile.artifacts if runtime in artifact)
    built = named.split(runtime)[1].split("_")[0].split(":")[0]
    if not installed.startswith(built + "."):
        raise UsageError(f"{engine} {installed} is installed; the lake's Iceberg runtime is for {engine} {built}")


# one DuckDB connection per lake in the worker, one statement at a time
_local: dict[tuple[str, ...], Any] = {}
_local_lock = threading.Lock()


def run_local(engine, setup, sql):
    if engine != "duckdb":
        raise UsageError(f"USING {engine}: the engines that run here are duckdb")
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
    if hasattr(relation, "__arrow_c_stream__"):
        return relation
    for name in ("to_arrow_table", "fetch_arrow_table", "arrow"):
        if hasattr(relation, name):
            return getattr(relation, name)()
    raise UsageError("this DuckDB answers no Arrow: pip install -U \"metalake[duckdb]\"")


def _using(module):
    import importlib
    import sys

    try:
        return importlib.import_module(module)
    except ImportError as missing:
        raise ImportError(
            f"USING duckdb needs {module}, which this metalake's Python does not have: "
            f"{sys.executable} -m pip install \"metalake[duckdb]\""
        ) from missing

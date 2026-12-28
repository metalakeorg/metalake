<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/metalake-dark.svg">
    <img src=".github/metalake-light.svg" height="120" alt="MetaLake">
  </picture>
</h1>

<div align="center">

[![Tests](https://img.shields.io/github/actions/workflow/status/metalakeorg/metalake/protocol.yml?branch=main&logo=github&label=MetaLake%20Tests)](https://github.com/metalakeorg/metalake/actions/workflows/protocol.yml)
[![License](https://img.shields.io/github/license/metalakeorg/metalake?label=license&color=brightgreen)](https://github.com/metalakeorg/metalake/blob/main/LICENSE)
[![PyPI](https://img.shields.io/pypi/v/metalake?label=pypi&color=blue)](https://pypi.org/project/metalake/)
[![Downloads](https://img.shields.io/pypi/dm/metalake?label=downloads)](https://pypistats.org/packages/metalake)

</div>

MetaLake is an open-source lakehouse table format that stores table metadata in a PostgreSQL database. MetaLake manages large volumes of analytical data in existing data lakes, such as Amazon S3, Azure Data Lake Storage, Google Cloud Storage and HDFS, with ACID commits across any set of tables, consistent snapshot reads as of any commit, strong write-integrity guarantees through server-side validation against MetaLake's [specification](spec/metalake-v0.1.md), lake-wide branches, tags, metadata indexes that accelerate scan planning over tables with millions of files, and a change data feed that allows consumers to track row-level changes in commit order.

MetaLake applies to a wide variety of use cases across many industries. Examples include:

* To run BI and regulatory reporting workloads on claims and transactions, such as in insurance and banking.
* To version machine learning datasets of patient records and credit histories, such as in healthcare and consumer lending.
* To incrementally update delivery and toll metrics, such as in logistics and transport.
* To migrate Hive Parquet data lakes to ACID tables in place, such as in telecommunications and mobility services.
* To update orders, sales and inventory in multi-table transactions, such as in retail and e-commerce.
* To continuously ingest telemetry from vehicles and IoT devices, such as in the automotive and energy industries.
* To run agentic workflows on portfolio holdings and clinical trial data in isolated branches, such as in financial services and pharmaceuticals.

## Install MetaLake

MetaLake requires Python 3.11 or later and runs on Linux with glibc 2.34 or later, macOS 11 or later, and Windows. Install it with pip:

```shell
pip install metalake
```

## Create a lake

A lake consists of a catalog in PostgreSQL and a [warehouse](https://metalake.org/docs/user-guide/storage.html#warehouse), the storage location of the data files. To create a local lake, run:

```shell
metalake init ./lake
```

`init` starts a PostgreSQL server in `./lake`, and writes the configuration file `metalake.toml` in the current directory. Run the other `metalake` commands in the same directory. On Linux and macOS, PostgreSQL requires a non-root user.

To show the status of the lake, run:

```shell
metalake status
```

```
local      /home/you/lake
schema     metalake
warehouse  file:///home/you/lake/data/
format     0
writer     5
protocol   4
refs       main (branch)
```

`refs` lists the branches and tags of the lake. A new lake has a single branch, `main`.

## Stop the lake

The PostgreSQL server of a local lake keeps running in the background. To stop it, run:

```shell
metalake stop
```

The next command restarts the server automatically.

To delete the lake, stop the server, then delete `./lake` and `metalake.toml`. Do not move `./lake`, as the catalog stores the absolute path of the [warehouse](https://metalake.org/docs/user-guide/storage.html#warehouse).

## Iceberg compatibility

Engines that support Apache Iceberg access MetaLake tables through [a server that implements the Iceberg REST catalog specification](https://metalake.org/docs/iceberg/rest-server.html), enabling multi-engine interoperability.

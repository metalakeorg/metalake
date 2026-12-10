"""What Q4's local tests share: the stand-in's lake, two small levels generated and loaded into it once per session."""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pyarrow.fs as pafs
import pytest

import generate
import seed

HERE = Path(__file__).parent
PREREG = HERE / "preregistration.toml"
LEVELS = {1: 20_000_000, 10: 200_000_000}  # 1,000 files of 20 and 200 kB


@pytest.fixture(scope="session")
def lake(tmp_path_factory) -> dict:
    """A fresh catalog schema and prefix, two small levels generated and loaded into it."""
    run = uuid.uuid4().hex[:8]
    bucket, catalog = os.environ["Q1_BUCKET"], os.environ["Q1_CATALOG"]
    pafs.S3FileSystem(
        endpoint_override=os.environ["AWS_ENDPOINT_URL"].split("://")[1], scheme="http", allow_bucket_creation=True
    ).create_dir(bucket)
    out = f"s3://{bucket}/{run}"
    schema = f"q1_{run}"
    import metalake

    work = tmp_path_factory.mktemp("work")
    # init writes metalake.toml where it runs: there, not in the repository.
    here = os.getcwd()
    os.chdir(work)
    try:
        metalake.init(catalog, f"{out}/warehouse", schema=schema).close()
    finally:
        os.chdir(here)
    labels, manifests, loaded = [], {}, {}
    for level, target in LEVELS.items():
        manifests[level] = generate.main(
            ["--prereg", str(PREREG), "--level", str(level), "--out", out, "--work", str(work), "--jobs", "4",
             "--target-bytes", str(target)]
        )
        label = f"{level}gb-test"
        loaded[level] = seed.main(
            ["--prereg", str(PREREG), "--catalog", catalog, "--schema", schema, "--out", out, "--label", label]
        )
        labels.append(label)
    return {"out": out, "catalog": catalog, "schema": schema, "labels": labels, "manifests": manifests,
            "loaded": loaded}

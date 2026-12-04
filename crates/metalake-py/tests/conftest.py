import _thread
import contextlib
import os
import subprocess
import threading

import pytest


@pytest.fixture
def on_ref():

    @contextlib.contextmanager
    def on(lake, ref, at=None):
        if at is None:
            lake.on(ref)
        else:
            lake.sql(f"use branch {ref} as of {at}")
        try:
            yield
        finally:
            lake.on("main")

    return on


@pytest.fixture
def interrupt_polars():
    # Polars 1 holds the GIL while reading, so a Python timer may never fire: interrupt from outside.
    # Not on Windows (no per-process signal).
    polars = pytest.importorskip("polars")
    holds_the_gil = int(polars.__version__.split(".")[0]) < 2
    if holds_the_gil and os.name == "nt":
        pytest.skip("Polars 1 holds the GIL, and Windows cannot signal one process from outside")

    @contextlib.contextmanager
    def interrupt():
        if holds_the_gil:
            sender = subprocess.Popen(["sh", "-c", f"sleep 1; kill -INT {os.getpid()}"])
            finished = sender.wait
        else:
            sender = threading.Timer(1, _thread.interrupt_main)
            sender.start()
            finished = sender.join
        try:
            yield
        finally:
            finished()

    return interrupt

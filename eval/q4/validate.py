"""Q4's validity rule (preregistration.toml [validity]): a run is valid when q1-scan answered without error and its
row is the generator's expected sums, the integer sums exactly and sum(x) within a relative 1e-9. sum(id) passes
int64 at 1 TB, where DataFusion's sum wraps: it is checked exactly modulo 2^64."""

from __future__ import annotations

import math

REL_TOL = 1e-9


def int64(value: int) -> int:
    """`value` as a wrapping int64 sum holds it: modulo 2^64, signed."""
    return (value + (1 << 63)) % (1 << 64) - (1 << 63)


def expected_row(manifest: dict) -> list:
    e = manifest["expected"]
    return [int64(e["sum_id"]), e["sum_x"], e["sum_y"], e["sum_length_s"]]


def check(answer: dict, manifest: dict) -> tuple[bool, str | None]:
    """Whether a run is valid, and why not."""
    if "error" in answer:
        return False, f"error: {answer['error']}"
    row = answer.get("row")
    if not isinstance(row, list) or len(row) != 4:
        return False, f"a row of 4 sums expected, got {row!r}"
    sum_id, sum_x, sum_y, sum_length = row
    want_id, want_x, want_y, want_length = expected_row(manifest)
    if (sum_id, sum_y, sum_length) != (want_id, want_y, want_length):
        return False, f"integer sums {(sum_id, sum_y, sum_length)} != {(want_id, want_y, want_length)}"
    if not isinstance(sum_x, (int, float)) or not math.isclose(sum_x, want_x, rel_tol=REL_TOL):
        return False, f"sum(x) {sum_x!r} differs from {want_x!r} beyond {REL_TOL}"
    return True, None

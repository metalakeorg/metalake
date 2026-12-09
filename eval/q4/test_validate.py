"""The validity rule on answers built here: sum(id) past int64 is checked modulo 2^64, as DataFusion's sum wraps."""

from __future__ import annotations

import validate

MANIFEST = {"expected": {"sum_id": 437_504_764_808_897_200_000, "sum_x": 1.5e10, "sum_y": 1_550_862_730_047_204,
                         "sum_length_s": 473_288_960_000}}


def answer(sum_id: int) -> dict:
    e = MANIFEST["expected"]
    return {"row": [sum_id, e["sum_x"], e["sum_y"], e["sum_length_s"]]}


def test_a_wrapped_sum_is_valid():
    wrapped = validate.int64(MANIFEST["expected"]["sum_id"])
    assert -(1 << 63) <= wrapped < 1 << 63
    assert validate.check(answer(wrapped), MANIFEST) == (True, None)


def test_an_unwrapped_or_wrong_sum_is_invalid():
    assert not validate.check(answer(MANIFEST["expected"]["sum_id"]), MANIFEST)[0]
    assert not validate.check(answer(validate.int64(MANIFEST["expected"]["sum_id"]) + 1), MANIFEST)[0]


def test_sums_within_int64_are_unchanged():
    assert validate.int64(4_375_047_648_088_972_000) == 4_375_047_648_088_972_000

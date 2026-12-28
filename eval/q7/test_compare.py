from __future__ import annotations

import pyarrow as pa
import pyarrow.ipc as ipc
import pytest

import compare


def write(path, columns: dict, types=None):
    table = pa.table(columns) if types is None else pa.table(columns, schema=types)
    with ipc.new_file(path, table.schema) as writer:
        writer.write_table(table)


@pytest.fixture
def cases(tmp_path):
    for case in ("a", "b"):
        (tmp_path / case).mkdir()
    return tmp_path / "a", tmp_path / "b"


def test_rows_in_another_order_and_string_type_are_the_same(cases):
    a, b = cases
    write(a / "q1.arrow", {"s": ["x", None, "y"], "v": [0.1 + 0.2, 1.0, None]},
          pa.schema([("s", pa.string_view()), ("v", pa.float64())]))
    write(b / "q1.arrow", {"s": ["y", "x", None], "v": [None, 0.3, 1.0]})
    assert compare.main(["results", str(a), str(b)])["differ"] == {}


@pytest.mark.parametrize("other", [{"v": [1, 3]}, {"v": [1]}, {"v": [1, None]}])
def test_an_altered_result_is_found(cases, other):
    a, b = cases
    write(a / "q1.arrow", {"v": [1, 2]})
    write(b / "q1.arrow", other)
    with pytest.raises(SystemExit):
        compare.main(["results", str(a), str(b)])
    assert "q1" in compare.compare("results", a, b)["differ"]


def test_a_float_beyond_the_tolerance_is_found(cases):
    a, b = cases
    write(a / "q1.arrow", {"v": [1.0]})
    write(b / "q1.arrow", {"v": [1.0 + 1e-8]})
    assert compare.compare("results", a, b)["differ"]


def test_a_missing_result_is_found(cases):
    a, b = cases
    write(a / "q1.arrow", {"v": [1]})
    with pytest.raises(SystemExit):
        compare.main(["results", str(a), str(b)])


PLAN = """SortPreservingMergeExec: [x@0 ASC]
  HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(d_date_sk@0, ss_sold_date_sk@0)]
    FilterExec: d_year@1 = 2000
      DataSourceExec: file_groups={1 group: [[b/q7/data/date_dim/data_0.parquet]]}, projection=[d_date_sk]
    DataSourceExec: file_groups={8 groups: [[b/q7/data/store_sales/data_0.parquet, ...], ...]}, projection=[ss_sold_date_sk]
"""


def test_a_plan_is_its_joins_and_tables():
    assert compare.shape(PLAN) == "HashJoinExec:Inner(date_dim, store_sales)"


def test_a_table_whose_files_were_all_pruned_keeps_its_name():
    pruned = PLAN.replace("[[b/q7/data/date_dim/data_0.parquet]]}", "[[]]}, metalake=date_dim")
    assert compare.shape(pruned) == compare.shape(PLAN)


def test_a_swapped_join_is_another_plan(cases):
    a, b = cases
    (a / "q1.txt").write_text(PLAN)
    swapped = PLAN.replace("date_dim", "?").replace("store_sales", "date_dim").replace("?", "store_sales")
    (b / "q1.txt").write_text(swapped)
    assert compare.main(["plans", str(a), str(b)])["differ"]["q1"]

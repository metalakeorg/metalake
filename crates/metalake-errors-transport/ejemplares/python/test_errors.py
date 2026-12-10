"""The Python side of the python exemplar: the classes, their hierarchy, lookup and what is kept from before.

    python test_errors.py
"""

import json
import sys
import tomllib
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from metalake import errors  # noqa: E402
from metalake._conditions import CONDITIONS  # noqa: E402
from metalake.errors import (  # noqa: E402
    ConflictError,
    MetaLakeError,
    SequenceOutOfRange,
    TableNotFound,
    TableSnapshotConflict,
    UnknownOutcomeError,
    UsageError,
    lookup,
)


def raised(cls, condition, params, message="m"):
    return cls(message, condition=condition, params=params, instance="0" * 32, site="f.rs:1")


class Errors(unittest.TestCase):
    def test_a_condition_is_its_kind_and_a_value_error_when_it_is_usage(self):
        e = raised(SequenceOutOfRange, "SEQUENCE_OUT_OF_RANGE", {"table": "demo.t"})
        self.assertIsInstance(e, UsageError)
        self.assertIsInstance(e, ValueError)
        self.assertIsInstance(e, MetaLakeError)
        self.assertEqual((e.name, e.sqlstate, e.kind, e.retry, e.http, e.class_),
                         ("SEQUENCE_OUT_OF_RANGE", "22023", "usage", "never", 400, "condition"))
        self.assertIsInstance(raised(TableSnapshotConflict, "TABLE_SNAPSHOT_CONFLICT", {}), ConflictError)

    def test_reason_and_params(self):
        e = raised(TableNotFound, "TABLE_NOT_FOUND.AT_SEQUENCE", {"table": "t", "ref": "main"})
        self.assertEqual(e.reason, "AT_SEQUENCE")
        self.assertEqual(e.params, {"table": "t", "ref": "main"})
        self.assertIsNone(raised(TableNotFound, "TABLE_NOT_FOUND", {}).reason)

    def test_lookup(self):
        self.assertIs(lookup("TABLE_NOT_FOUND.IN_ANY_BRANCH"), TableNotFound)
        with self.assertRaises(KeyError):
            lookup("NO_SUCH_CONDITION")

    def test_kept_from_before(self):
        e = raised(TableSnapshotConflict, "TABLE_SNAPSHOT_CONFLICT", {})
        self.assertEqual((e.code, e.retryable, e.rule), ("40001", True, "CMT-6"))
        self.assertFalse(raised(SequenceOutOfRange, "SEQUENCE_OUT_OF_RANGE", {}).retryable)

    def test_catching_by_kind(self):
        with self.assertRaises(UnknownOutcomeError):
            raise lookup("ENGINE_UNAVAILABLE")("m", condition="ENGINE_UNAVAILABLE", params={}, instance="", site="")

    def test_the_base_of_each_class_is_the_contracts(self):
        contract = Path(__file__).resolve().parents[2] / "transport.toml"
        rows = tomllib.loads(contract.read_text(encoding="utf-8"))["boundary"]["python"]["project"]
        base = {kind: row["clase"] for row in rows for kind in row["is"]}
        for cls in CONDITIONS.values():
            self.assertIs(cls.__mro__[1], getattr(errors, base[cls.kind]), cls.__name__)

    def test_the_classes_are_the_canonical_conditions(self):
        canon = json.loads((Path(__file__).resolve().parents[1] / "condiciones.json").read_text(encoding="utf-8"))
        self.assertEqual(sorted(CONDITIONS), sorted(canon["catalogo"] + canon["pruebas"]))


if __name__ == "__main__":
    unittest.main()

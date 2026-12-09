"""The vectors of the python boundary (paso 8): each condition's class, and the class of its kind, are what
`vectores.json` (the contract's `[vector]` rows) says.

    python test_vectors.py
"""

import json
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from metalake.errors import lookup  # noqa: E402


class Vectors(unittest.TestCase):
    def test_the_python_vectors(self):
        vectors = json.loads((HERE.parents[1] / "vectores.json").read_text(encoding="utf-8"))["vectors"]
        mine = [v for v in vectors if v["boundary"] == "python"]
        self.assertGreaterEqual(len(mine), 2)
        for v in mine:
            cls = lookup(v["condition"])
            self.assertEqual(f"{cls.__name__}({cls.__mro__[1].__name__})", v["slot"]["clase"], v["id"])
            e = cls("m", condition=v["condition"], params=v["params"], instance="0" * 32, site="f.rs:1")
            self.assertEqual(e.params, v["params"], v["id"])


if __name__ == "__main__":
    unittest.main()

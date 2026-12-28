"""Measures the load of the `db.long` table for the `z5_window_cost` and `z12_materialize_cost` tests: the time of each
load in milliseconds, and the size of the last one in bytes."""

import json
import sys
import time
import urllib.request

uri, times = sys.argv[1], int(sys.argv[2])
url = f"{uri}/v1/namespaces/db/tables/long"
taken, size = [], 0
for _ in range(times):
    start = time.perf_counter()
    with urllib.request.urlopen(url, timeout=3600) as answer:
        size = len(answer.read())
    taken.append((time.perf_counter() - start) * 1000)
print(json.dumps({"ms": taken, "bytes": size}))

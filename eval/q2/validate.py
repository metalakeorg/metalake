"""Q2's validity, as the pre-registration's [validity] says it: a run is valid when it planned the files its query and
size select, and failed nothing. Case M's requests to the store are its control: reported, never a reason to repeat.
"""

from __future__ import annotations


def check(row: dict) -> tuple[bool, str | None]:
    """Whether a run counts, and if not, why."""
    if row.get("error"):
        return False, f"failed: {row['error']}"
    for key in ("t_plan_ns", "t_open_ns", "planned_files", "expected_files", "planned_as_expected"):
        if key not in row:
            return False, f"no {key} in the answer"
    if not row["planned_as_expected"]:
        return False, f"planned {row['planned_files']} files, not the {row['expected_files']} expected"
    return True, None


def control(row: dict) -> str | None:
    """Case M plans from PostgreSQL alone: a request of its to the store is reported with the run."""
    if row.get("case") == "M" and row.get("store_requests", 0) > 0:
        return f"case M made {row['store_requests']} requests to the store"
    return None

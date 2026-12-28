from __future__ import annotations


def check(row: dict) -> tuple[bool, str | None]:
    if row.get("error"):
        return False, f"failed: {row['error']}"
    for key in ("t_plan_ns", "t_open_ns", "planned_files", "expected_files", "planned_as_expected"):
        if key not in row:
            return False, f"no {key} in the answer"
    if not row["planned_as_expected"]:
        return False, f"planned {row['planned_files']} files, not the {row['expected_files']} expected"
    return True, None


def control(row: dict) -> str | None:
    if row.get("case") == "M" and row.get("store_requests", 0) > 0:
        return f"case M made {row['store_requests']} requests to the store"
    return None

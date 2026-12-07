"""Q3's validity, as the pre-registration's [validity] says it: a step measured the server only if the generator kept
its schedule and had CPU to spare; a sweep counts only if every step up to its ceiling did.
"""

from __future__ import annotations

MAX_CLIENT_CPU = 0.80
MAX_LATE = 0.01


def step(row: dict) -> str | None:
    """Why a step measured the client rather than the server, or None when it did not."""
    if row.get("late_issues", 0.0) > MAX_LATE:
        return f"{row['late_issues']:.1%} of operations issued over 1 ms late"
    client = (row.get("cpu") or {}).get("client")
    if client is not None and client > MAX_CLIENT_CPU:
        return f"the generator used {client:.0%} of the host's CPU"
    return None


def ceiling(steps: list[dict]) -> int | None:
    """The index of a sweep's ceiling: its last passing step before the first failing one; None if none passed."""
    last = None
    for i, row in enumerate(steps):
        if not row["passes"]:
            break
        last = i
    return last


def sweep(lines: list[dict], connections: int) -> tuple[bool, str | None]:
    """Whether a sweep counts, and if not, why: it ended, its pool was open, and no step up to its ceiling measured
    the client."""
    header = next((l for l in lines if l.get("event") == "sweep"), None)
    end = next((l for l in lines if l.get("event") == "end"), None)
    steps = [l for l in lines if l.get("event") == "step"]
    if header is None or end is None:
        return False, "the sweep did not end"
    if header.get("connections_open", 0) < connections:
        return False, f"{header.get('connections_open')} connections open, not {connections}"
    top = ceiling(steps)
    for row in steps[: (top if top is not None else 0) + 1]:
        why = step(row)
        if why:
            return False, f"step {row['k']}: {why}"
    return True, None

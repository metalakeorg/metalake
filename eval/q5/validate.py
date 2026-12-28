from __future__ import annotations

MAX_FAILED = 0.01


def commits(lines: list[dict]) -> list[dict]:
    return [l for l in lines if l.get("event") == "commit"]


def acknowledged(lines: list[dict]) -> int:
    return sum(1 for l in commits(lines) if l.get("ok"))


def block(lines: list[dict], warmup: int, measured: int) -> tuple[bool, str | None]:
    rows = commits(lines)
    if not any(l.get("event") == "end" for l in lines):
        return False, f"no end line: {len(rows)} commits written"
    warm = [r for r in rows if r.get("warmup")]
    timed = [r for r in rows if not r.get("warmup")]
    if len(warm) != warmup or len(timed) != measured:
        return False, f"{len(warm)} warm-up and {len(timed)} measured commits, not {warmup} and {measured}"
    failed = sum(1 for r in timed if not r.get("ok"))
    if failed > MAX_FAILED * measured:
        return False, f"{failed} of {measured} measured commits failed"
    return True, None

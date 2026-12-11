"""The bases of MetaLake's exceptions, written by hand (CT2): one class per kind, which every condition's class
extends. A condition raised in Python carries its contract as class attributes and its occurrence as instance
attributes; the frames are its notes (PEP 678) and the report below is its ``__cause__``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from ._metalake import Done as _Done


class MetaLakeError(Exception):
    """A condition of MetaLake that failed: something the caller cannot fix by changing the request."""

    name: ClassVar[str] = ""
    sqlstate: ClassVar[str] = ""
    kind: ClassVar[str] = "failed"
    retry: ClassVar[str] = "never"
    http: ClassVar[int] = 500
    class_: ClassVar[str] = "condition"
    rules: ClassVar[tuple[str, ...]] = ()

    condition: str
    reason: str | None
    params: dict[str, str]
    instance: str
    site: str

    def __init__(
        self,
        message: str,
        *,
        condition: str,
        params: dict[str, str],
        instance: str,
        site: str,
        rule: str | None = None,
    ) -> None:
        super().__init__(message)
        self.condition = condition
        self.reason = condition.partition(".")[2] or None
        self.params = dict(params)
        self.instance = instance
        self.site = site
        self._rule = rule
        # From `maintain`: what had been done.
        self.done: list[_Done] = []

    def __reduce__(self):
        # Across processes, as `multiprocessing` sends it. Its notes, and what `maintain` had done, stay behind.
        return (
            _rebuilt,
            (type(self), self.message, self.condition, self.params, self.instance, self.site, self._rule),
        )

    @property
    def message(self) -> str:
        """The condition's message: its template with the values in."""
        return str(self.args[0])

    @property
    def retryable(self) -> bool:
        """Whether repeating may help. Kept from before the catalog: ``retry`` says what to repeat."""
        return self.retry != "never"

    @property
    def code(self) -> str:
        """The SQLSTATE. Kept from before the catalog: ``sqlstate`` is its name now."""
        return self.sqlstate

    @property
    def rule(self) -> str | None:
        """The rule of the specification this refusal applies: the one the protocol said, else the condition's own when
        it has only one (its class's `rules`)."""
        if self._rule is not None:
            return self._rule
        return self.rules[0] if len(self.rules) == 1 else None


class UsageError(MetaLakeError, ValueError):
    """A wrong use: nothing was tried; the caller fixes the request."""

    kind: ClassVar[str] = "usage"
    http: ClassVar[int] = 400


class ConflictError(MetaLakeError):
    """A write that conflicts with another was refused, and nothing changed."""

    kind: ClassVar[str] = "conflict"
    http: ClassVar[int] = 409


class UnknownOutcomeError(MetaLakeError):
    """The connection was lost: a write that was sent may or may not have taken effect."""

    kind: ClassVar[str] = "unknown"
    http: ClassVar[int] = 503


def _rebuilt(
    cls: type[MetaLakeError], message: str, condition: str, params: dict[str, str], instance: str, site: str,
    rule: str | None = None,
):
    return cls(message, condition=condition, params=params, instance=instance, site=site, rule=rule)

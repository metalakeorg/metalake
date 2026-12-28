"""Base classes of the MetaLake exceptions, one for each error kind. The class of each condition is a subclass.

The class attributes contain the contract of the condition, and the instance attributes contain the values of the
error. The frames of the error are the notes of the exception (PEP 678), and the cause is its ``__cause__``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from ._metalake import Done as _Done


class MetaLakeError(Exception):
    """Base class of the MetaLake exceptions. Its direct subclasses, except the base classes below, are the exceptions
    of errors that a change in the call cannot correct."""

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
        self.done: list[_Done] = []

    def __reduce__(self):
        return (
            _rebuilt,
            (type(self), self.message, self.condition, self.params, self.instance, self.site, self._rule),
        )

    @property
    def message(self) -> str:
        """Error message, rendered from the template of the condition."""
        return str(self.args[0])

    @property
    def retryable(self) -> bool:
        """``True`` if a retry may succeed. Compatibility attribute for ``retry``, which specifies the operation to
        retry."""
        return self.retry != "never"

    @property
    def code(self) -> str:
        """SQLSTATE of the error. Compatibility attribute for ``sqlstate``."""
        return self.sqlstate

    @property
    def rule(self) -> str | None:
        """Specification rule of the error. It comes from the protocol, or from the class if the condition has a single
        rule."""
        if self._rule is not None:
            return self._rule
        return self.rules[0] if len(self.rules) == 1 else None


class UsageError(MetaLakeError, ValueError):
    """The call is invalid, and was not applied. Correct the call."""

    kind: ClassVar[str] = "usage"
    http: ClassVar[int] = 400


class ConflictError(MetaLakeError):
    """The operation conflicts with another change, such as a concurrent commit, and was not applied."""

    kind: ClassVar[str] = "conflict"
    http: ClassVar[int] = 409


class UnknownOutcomeError(MetaLakeError):
    """The connection was lost. The write may or may not have been applied."""

    kind: ClassVar[str] = "unknown"
    http: ClassVar[int] = 503


def _rebuilt(
    cls: type[MetaLakeError], message: str, condition: str, params: dict[str, str], instance: str, site: str,
    rule: str | None = None,
):
    return cls(message, condition=condition, params=params, instance=instance, site=site, rule=rule)

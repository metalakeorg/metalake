"""Exception classes of MetaLake: the base classes and one generated class for each condition.

Catch a base class, such as ``UsageError``, or the class of a condition, such as ``TableNotFound``. Each exception
has the attributes ``condition``, ``params``, ``sqlstate``, ``retry`` and ``instance``. The frames of the error are
in ``__notes__``, and the cause is in ``__cause__``.
"""

from __future__ import annotations

from metalake._base import ConflictError, MetaLakeError, UnknownOutcomeError, UsageError
from metalake._conditions import *
from metalake._conditions import CONDITIONS


def lookup(name: str) -> type[MetaLakeError]:
    """Returns the exception class of a condition, by its name: ``NAME`` or ``NAME.REASON``.

    Raises ``KeyError`` if the condition does not exist.
    """
    return CONDITIONS[name.partition(".")[0]]


__all__ = ["ConflictError", "MetaLakeError", "UnknownOutcomeError", "UsageError", "lookup", *CONDITIONS]

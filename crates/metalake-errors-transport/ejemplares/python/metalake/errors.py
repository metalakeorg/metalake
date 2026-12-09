"""MetaLake's exceptions: the bases by kind (written by hand) and one class per condition (generated).

Catch a kind (``except UsageError``) or a condition (``except TableNotFound``); read ``e.condition``, ``e.params``,
``e.sqlstate``, ``e.retry`` and ``e.instance``; the frames are in ``e.__notes__``, the report below in
``e.__cause__``.
"""

from __future__ import annotations

from metalake._base import ConflictError, MetaLakeError, UnknownOutcomeError, UsageError
from metalake._conditions import *  # noqa: F403 (the generated classes, listed in their __all__)
from metalake._conditions import CONDITIONS


def lookup(name: str) -> type[MetaLakeError]:
    """The class of a condition, by its name: ``NAME`` or ``NAME.REASON``.

    Raises ``KeyError`` for a name that is not a condition of this catalog.
    """
    return CONDITIONS[name.partition(".")[0]]


__all__ = ["ConflictError", "MetaLakeError", "UnknownOutcomeError", "UsageError", "lookup", *CONDITIONS]

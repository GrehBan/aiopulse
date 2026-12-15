"""Exception group and exception utils for executor."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Generic, Self, cast, overload

from typing_extensions import TypeVar

from aiopulse.callback import (
    CallbackFailure,
    RT_co,
)

ExceptionT_co = TypeVar(
    "ExceptionT_co",
    bound=Exception,
    covariant=True,
    default=Exception,
)
_ExceptionT = TypeVar("_ExceptionT", bound=Exception)
_BaseExceptionT = TypeVar("_BaseExceptionT", bound=BaseException)


def unrequested_cancel(
    cause: asyncio.CancelledError,
) -> CallbackCancelledError:
    """Build the failure recorded for an unrequested cancellation.

    The executor did not request the cancellation. Withdraws every
    pending cancellation request of the current task,
    which then finishes normally instead of cancelled.
    """
    task = asyncio.current_task()
    assert task is not None
    while task.cancelling():
        task.uncancel()
    error = CallbackCancelledError("callback was cancelled unexpectedly")
    error.__cause__ = cause
    return error


def _is_derived_exception(
    original: BaseException,
    candidate: BaseException,
) -> bool:
    if original is candidate:
        return True
    if not isinstance(original, BaseExceptionGroup) or not isinstance(
        candidate, BaseExceptionGroup
    ):
        return False
    if original.message != candidate.message:
        return False

    unmatched = list(original.exceptions)
    for candidate_exception in candidate.exceptions:
        for index, original_exception in enumerate(unmatched):
            if _is_derived_exception(
                original_exception,
                candidate_exception,
            ):
                del unmatched[index]
                break
        else:
            return False
    return bool(candidate.exceptions)


class CallbackCancelledError(Exception):
    """A callback ended with a cancellation the executor did not request.

    For example, the callback awaited a cancelled future or task, or it
    cancelled itself. The executor records this error as a callback failure
    in place of the original ``asyncio.CancelledError``, which is kept as
    ``__cause__``. Reporting it as an ordinary exception keeps it from being
    mistaken for a cancellation of the consumer.
    """


class CallbackExceptionGroup(
    ExceptionGroup[ExceptionT_co],
    Generic[ExceptionT_co, RT_co],
):
    """Exception group carrying structured metadata for callback failures.

    The members are the exceptions of the failure records, unchanged: the
    exceptions raised by the callbacks, or CallbackCancelledError for a
    cancellation the executor did not request. The records are available
    through ``failures``, one per member exception and in the same order.

    Preserving the original exceptions maintains native ExceptionGroup
    semantics, including exception matching and ``except*`` handling.
    Subgroups created by ``split()``, ``subgroup()`` and ``except*`` keep
    the records of their members.

    Type parameters are the member exception type and the callback result
    type.
    """

    def __new__(
        cls,
        message: str,
        failures: tuple[CallbackFailure[RT_co], ...],
        *,
        _exceptions: Sequence[ExceptionT_co] | None = None,
    ) -> Self:
        """Create a group from failure records.

        Args:
            message: Message of the group.
            failures: Failure records; their exceptions become the members.
            _exceptions: Internal. Members to use instead of the records'
                exceptions, one per record, when deriving a subgroup whose
                members are derived groups themselves.

        Raises:
            ValueError: If there are no failures, or ``_exceptions`` does not
                hold exactly one exception for each failure.
        """
        if _exceptions is None:
            exceptions = cast(
                "tuple[ExceptionT_co, ...]",
                tuple(failure.exception for failure in failures),
            )
        elif len(_exceptions) != len(failures):
            raise ValueError("one exception is required for each failure")
        else:
            exceptions = tuple(_exceptions)
        return super().__new__(cls, message, exceptions)

    def __init__(
        self,
        message: str,
        failures: tuple[CallbackFailure[RT_co], ...],
        *,
        _exceptions: Sequence[ExceptionT_co] | None = None,
    ) -> None:
        """Store the failure records; arguments are described in __new__."""
        self._failures = failures

    @property
    def failures(self) -> tuple[CallbackFailure[RT_co], ...]:
        """Failure records, one per member exception, in the same order."""
        return self._failures

    def __repr__(self) -> str:  # noqa: D105
        details = ", ".join(
            f"(index={err.index}, exc={err.exception!r})"
            for err in self.failures
        )
        return f"CallbackExceptionGroup({self.message!r}, errors=[{details}])"

    @overload
    def derive(
        self,
        excs: Sequence[_ExceptionT],
        /,
    ) -> CallbackExceptionGroup[_ExceptionT, RT_co]: ...

    @overload
    def derive(
        self,
        excs: Sequence[_BaseExceptionT],
        /,
    ) -> BaseExceptionGroup[_BaseExceptionT]: ...

    def derive(
        self,
        excs: Sequence[BaseException],
        /,
    ) -> BaseExceptionGroup[BaseException]:
        """Create a group of the same type for a subset of the members.

        Used by ``split()``, ``subgroup()`` and ``except*``. Each exception
        keeps its failure record. An exception is either a member of this
        group, matched by identity, or a group derived from a nested group
        member.

        Args:
            excs: Exceptions of the new group.

        Returns:
            A group with the given exceptions and their failure records.

        Raises:
            ValueError: If ``excs`` is empty or an exception has no unused
                matching failure record in this group.
        """
        remaining = dict(enumerate(self.failures))
        by_identity: dict[int, list[int]] = {}
        for position, failure in remaining.items():
            by_identity.setdefault(id(failure.exception), []).append(position)

        failures: list[CallbackFailure[RT_co]] = []
        derived_exceptions: list[Exception] = []

        for exception in excs:
            if not isinstance(exception, Exception):
                raise ValueError(
                    "derived exceptions must come from this group"
                )
            match: int | None = None
            if isinstance(exception, BaseExceptionGroup):
                for position, failure in remaining.items():
                    if _is_derived_exception(failure.exception, exception):
                        match = position
                        break
            else:
                for position in by_identity.get(id(exception), ()):
                    if position in remaining:
                        match = position
                        break
            if match is None:
                raise ValueError(
                    "derived exceptions must come from this group"
                )
            failures.append(remaining.pop(match))
            derived_exceptions.append(exception)

        group_type = cast(
            "type[CallbackExceptionGroup[Exception, RT_co]]",
            type(self),
        )
        return group_type(
            self.message,
            tuple(failures),
            _exceptions=tuple(derived_exceptions),
        )

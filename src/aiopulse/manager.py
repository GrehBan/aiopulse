"""Reusable defaults for callback executors."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Unpack

from aiopulse.callback import CallbackInvocation, RT_co
from aiopulse.executor import CallbackExecutor, ExecutorParams


class ExecutorManager:
    """Manager for creating and managing CallbackExecutor instances."""

    def __init__(self, **params: Unpack[ExecutorParams]) -> None:
        """Initialize default parameters for callback executors.

        Args:
            **params: Default parameters for callback executor instances.
        """
        self.default_params: ExecutorParams = params

    def execute(
        self,
        invocations: Iterable[CallbackInvocation[..., RT_co]],
        **params: Unpack[ExecutorParams],
    ) -> CallbackExecutor[RT_co]:
        """Create a callback executor with merged defaults and overrides.

        Args:
            invocations: Callback invocations to execute.
            **params: Parameters that override the manager's defaults.

        Returns:
            A callback executor configured for the given invocations.
        """
        executor_params: ExecutorParams = {**self.default_params, **params}
        return CallbackExecutor(invocations, **executor_params)

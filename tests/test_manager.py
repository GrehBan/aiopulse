from __future__ import annotations

from aiopulse import ExceptionsPolicy, ExecutionPolicy, invoke
from aiopulse.executor import CallbackExecutor
from aiopulse.manager import ExecutorManager


def test_manager_applies_default_options() -> None:
    @invoke
    async def callback() -> int:
        return 1

    manager = ExecutorManager(
        concurrency=3,
        buffer_size=2,
        timeout=1.5,
        execution_policy=ExecutionPolicy.FIRST_COMPLETED,
        exceptions_policy=ExceptionsPolicy.COLLECT,
    )

    executor = manager.execute([callback()])

    assert isinstance(executor, CallbackExecutor)
    assert executor._concurrency == 3
    assert executor._buffer_size == 2
    assert executor._timeout == 1.5
    assert executor._execution_policy is ExecutionPolicy.FIRST_COMPLETED
    assert executor._exception_policy is ExceptionsPolicy.COLLECT


def test_execute_options_override_manager_defaults() -> None:
    @invoke
    async def callback() -> int:
        return 1

    manager = ExecutorManager(
        concurrency=3,
        buffer_size=2,
        timeout=1.5,
        execution_policy=ExecutionPolicy.FIRST_COMPLETED,
        exceptions_policy=ExceptionsPolicy.COLLECT,
    )

    executor = manager.execute(
        [callback()],
        concurrency=1,
        buffer_size=0,
        timeout=None,
        execution_policy=ExecutionPolicy.SEQUENTIAL,
        exceptions_policy=ExceptionsPolicy.FAIL_FAST,
    )

    assert executor._concurrency == 1
    assert executor._buffer_size == 0
    assert executor._timeout is None
    assert executor._execution_policy is ExecutionPolicy.SEQUENTIAL
    assert executor._exception_policy is ExceptionsPolicy.FAIL_FAST

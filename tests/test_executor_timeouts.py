from __future__ import annotations

import asyncio

import pytest

from aiopulse import CallbackExceptionGroup, CallbackExecutor, invoke

from .helpers import collect, unfinished_tasks


async def test_executor_timeout_applies_to_unconfigured_invocations() -> None:
    @invoke
    async def callback() -> int:
        await asyncio.Event().wait()
        return 1

    invocation = callback()
    executor = CallbackExecutor([invocation], timeout=0.01)

    with pytest.raises(CallbackExceptionGroup) as caught:
        await collect(executor)

    assert isinstance(caught.value.exceptions[0], TimeoutError)
    assert caught.value.failures[0].invocation is invocation
    assert not unfinished_tasks()


async def test_invocation_timeout_overrides_executor_timeout() -> None:
    @invoke(timeout=0.05)
    async def callback() -> int:
        await asyncio.sleep(0.01)
        return 7

    assert await collect(CallbackExecutor([callback()], timeout=0.001)) == [7]
    assert not unfinished_tasks()


async def test_invocation_none_disables_executor_timeout() -> None:
    @invoke(timeout=None)
    async def callback() -> int:
        await asyncio.sleep(0.01)
        return 7

    assert await collect(CallbackExecutor([callback()], timeout=0.001)) == [7]
    assert not unfinished_tasks()

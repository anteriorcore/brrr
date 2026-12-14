import asyncio
import dataclasses
import typing
import uuid
from collections import Counter
from collections.abc import MutableMapping
from typing import Any, cast, override
from unittest.mock import AsyncMock, Mock

import aioboto3
import brrr
import pytest
from anyio import wait_all_tasks_blocked
from brrr import (
    Abandon,
    ActiveWorker,
    AppConsumer,
    AppWorker,
    Connection,
    Defer,
    DeferredCall,
    NotFoundError,
    Request,
    Response,
    Task,
)
from brrr.backends.dynamo import DynamoDbMemStore
from brrr.backends.in_memory import (
    CloseOnEmptyQueue,
    InMemoryByteStore,
)
from brrr.call import Call
from brrr.codec import Codec
from brrr.demo_pickle_codec import DemoPickleCodec, DemoPickleCodecContext
from brrr.local_app import LocalBrrr, local_app

from .parametrize import names

type TestContext = DemoPickleCodecContext


async def test_app_worker(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    name_foo, name_bar = names(task_name, ("foo", "bar"))

    async def bar(app: TestContext, a: int) -> int:
        assert a == 123
        return 456

    async def foo(app: TestContext, a: int) -> int:
        return await app.call(bar, topic=topic)(a + 1) + 1

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker[TestContext](
            handlers={name_foo: foo, name_bar: bar},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        root_id = await app.schedule(foo, topic=topic)(122)
        assert root_id is not None
        await conn.loop(topic, app.handle)
        assert await app.read(foo)(122) == 457
        assert await app.read(name_foo)(122) == 457
        assert await app.read(bar)(123) == 456
        assert await app.read(name_bar)(123) == 456


async def test_app_worker_no_reschedule_cached(topic: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    calls = []

    async def foo(app: TestContext, a: int) -> int:
        calls.append(f"foo({a})")
        return a * a

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker[TestContext](
            handlers={"foo": foo},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        root_id = await app.schedule(foo, topic=topic)(4)
        assert root_id is not None
        await conn.loop(topic, app.handle)
        assert await app.read(foo)(4) == 16

        empty_root_id = await app.schedule(foo, topic=topic)(4)
        assert empty_root_id is None
        await conn.loop(topic, app.handle)
        assert len(calls) == 1


async def test_app_worker_abandon(topic: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    async def fib(app: TestContext, a: int) -> int:
        if a == 1:
            return 1
        if a == 0:
            return 0
        if a < 0:
            raise Abandon()
        return sum(await app.gather(app.call(fib)(a - 1), app.call(fib)(a - 2)))

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker[TestContext](
            handlers={"fib": fib},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(fib, topic=topic)(4)
        await app.schedule(fib, topic=topic)(-4)
        await conn.loop(topic, app.handle)
        assert await app.read(fib)(4) == 3
        with pytest.raises(NotFoundError):
            await app.read(fib)(-4)


async def test_app_consumer(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    async def foo(app: TestContext, a: int) -> int:
        return a * a

    # Seed the db with a known value
    async with brrr.serve(queue, store, store) as conn:
        appw = AppWorker(
            handlers={task_name: foo}, codec=DemoPickleCodec(), connection=conn
        )
        await appw.schedule(foo, topic=topic)(5)
        await conn.loop(topic, appw.handle)

    # Now test that a read-only app can read that
    async with brrr.serve(queue, store, store) as conn:
        appc = AppConsumer(codec=DemoPickleCodec(), connection=conn)
        assert await appc.read(task_name)(5) == 25
        with pytest.raises(NotFoundError):
            await appc.read(task_name)(3)
        with pytest.raises(NotFoundError):
            await appc.read("bar")(5)


async def test_local_brrr(topic: str, task_name: str) -> None:
    name_foo, name_bar = names(task_name, ("foo", "bar"))

    async def bar(app: TestContext, a: int) -> int:
        assert a == 123
        return 456

    async def foo(app: TestContext, a: int) -> int:
        return await app.call(bar, topic=topic)(a + 1) + 1

    b = LocalBrrr(
        topic=topic, handlers={name_foo: foo, name_bar: bar}, codec=DemoPickleCodec()
    )
    assert await b.run(foo)(122) == 457


async def _call_nested_gather(
    *, topic: str, task_name: str, use_brrr_gather: bool
) -> list[str]:
    """
    Helper function to test that brrr.gather runs all brrr tasks in parallel,
    in contrast with how asyncio.gather only runs one at a time.
    """
    calls = []

    async def times_two(app: TestContext, a: int) -> int:
        calls.append(f"times_two({a})")
        return a * 2

    async def minus_one(app: TestContext, a: int) -> int:
        calls.append(f"minus_one({a})")
        return a - 1

    async def not_a_brrr_task(app: TestContext, a: int) -> int:
        b = await app.call(times_two)(a)
        return await app.call(minus_one)(b)

    async def top(app: TestContext, xs: list[int]) -> list[int]:
        calls.append(f"top({xs})")
        gather = app.gather if use_brrr_gather else asyncio.gather
        result: list[int] | tuple[int, ...] = await gather(
            *[not_a_brrr_task(app, x) for x in xs]
        )
        typing.assert_type(result, list[int] | tuple[int, ...])
        return list(result)

    handlers: dict[str, Task[TestContext, ..., Any]] = dict(
        times_two=times_two, minus_one=minus_one, top=top
    )
    b = LocalBrrr(topic=topic, handlers=handlers, codec=DemoPickleCodec())
    await b.run(top)([3, 4])

    return calls


async def test_app_gather(topic: str, task_name: str) -> None:
    """
    Since brrr.gather waits for all Defers to be raised, top should Defer at most twice,
    and both times_two calls should happen before both minus_one calls.

    Example order of events:
    - enqueue top([3, 4])
    - run top([3, 4])
        - attempt times_two(3), Defer and enqueue
        - attempt times_two(4), Defer and enqueue
    - run times_two(3) -> 6
    - enqueue top([3, 4])
    - run times_two(4) -> 8
    - enqueue top([3, 4])
    - run top([3, 4])
        - attempt minus_one(6), Defer and enqueue
        - attempt minus_one(8), Defer and enqueue
    - run top([3, 4])
        - attempt minus_one(6), Debounced
        - attempt minus_one(8), Debounced
    - run minus_one(6) -> 5
    - enqueue top([3, 4])
    - run minus_one(8) -> 7
    - enqueue top([3, 4])
    - run top([3, 4]) -> [5, 7]
    - run top([3, 4]) (cached)
    """
    brrr_calls = await _call_nested_gather(
        topic=topic, task_name=task_name, use_brrr_gather=True
    )
    # TODO: once debouncing is fixed, this should be 3 instead of 4;
    # This is always 4 due to the test only running on a single thread
    assert len([c for c in brrr_calls if c.startswith("top")]) == 4
    (
        times_two_3_call_index,
        times_two_4_call_index,
        minus_one_6_call_index,
        minus_one_8_call_index,
    ) = (
        brrr_calls.index("times_two(3)"),
        brrr_calls.index("times_two(4)"),
        brrr_calls.index("minus_one(6)"),
        brrr_calls.index("minus_one(8)"),
    )
    assert times_two_3_call_index < minus_one_6_call_index
    assert times_two_3_call_index < minus_one_8_call_index
    assert times_two_4_call_index < minus_one_6_call_index
    assert times_two_4_call_index < minus_one_8_call_index


async def test_asyncio_gather(topic: str, task_name: str) -> None:
    """
    Since asyncio.gather raises the first Defer, top should Defer four times.
    Each foo call should happen before its logical next bar call, but there is no
    guarantee that either foo call happens before the other bar call.
    """
    asyncio_calls = await _call_nested_gather(
        topic=topic, task_name=task_name, use_brrr_gather=False
    )
    assert len([c for c in asyncio_calls if c.startswith("top")]) == 5
    assert asyncio_calls.index("times_two(3)") < asyncio_calls.index("minus_one(6)")
    assert asyncio_calls.index("times_two(4)") < asyncio_calls.index("minus_one(8)")


async def test_exc_gather(topic: str, task_name: str) -> None:
    """asyncio.gather leaves no coroutines dangling, even in the face of
    exceptions.

    ActiveWorker.gather must behave the same because it can be called with
    functions which only call brrr tasks lower in their stack, but could still
    genuinely raise a non-brrr exception.  The point of brrr gather is to be
    semantically equivalent to asyncio.gather, but brrr aware.

    """
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    class MyError(Exception):
        pass

    def mktest(should_raise: bool) -> Any:
        coro = AsyncMock()

        async def inner() -> None:
            await coro()
            if should_raise:
                raise MyError()

        return coro, inner

    coros, funcs = zip(*(mktest(i == 3) for i in range(10)))

    async def foo(app: TestContext) -> int:
        try:
            await app.gather(*(f() for f in funcs))
        except MyError:
            pass
        return 1234

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker[TestContext](
            handlers={task_name: foo},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(foo, topic=topic)()
        await conn.loop(topic, app.handle)
        assert await app.read(foo)() == 1234

    for coro in coros:
        coro.assert_awaited_once()


async def test_topics_separate_app_same_conn(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    t1, t2 = names(topic, ("1", "2"))
    queue = CloseOnEmptyQueue([t1, t2])
    name_one, name_two = names(task_name, ("one", "two"))

    async def one(app: TestContext, a: int) -> int:
        return a + 5

    async def two(app: TestContext, a: int) -> None:
        result = await app.call(name_one, topic=t1)(a + 3)
        assert result == 15

    async with brrr.serve(queue, store, store) as conn:
        app1 = AppWorker(
            handlers={name_one: one}, codec=DemoPickleCodec(), connection=conn
        )
        app2 = AppWorker(
            handlers={name_two: two}, codec=DemoPickleCodec(), connection=conn
        )
        await app2.schedule(name_two, topic=t2)(7)
        await asyncio.gather(conn.loop(t1, app1.handle), conn.loop(t2, app2.handle))


async def test_topics_separate_app_separate_conn(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    t1, t2 = names(topic, ("1", "2"))
    queue = CloseOnEmptyQueue([t1, t2])
    name_one, name_two = names(task_name, ("one", "two"))

    async def one(app: TestContext, a: int) -> int:
        return a + 5

    async def two(app: TestContext, a: int) -> None:
        result = await app.call(name_one, topic=t1)(a + 3)
        assert result == 15

    async with brrr.serve(queue, store, store) as conn1:
        async with brrr.serve(queue, store, store) as conn2:
            app1 = AppWorker(
                handlers={name_one: one}, codec=DemoPickleCodec(), connection=conn1
            )
            app2 = AppWorker(
                handlers={name_two: two}, codec=DemoPickleCodec(), connection=conn2
            )
            await app2.schedule(name_two, topic=t2)(7)
            await asyncio.gather(
                conn1.loop(t1, app1.handle), conn2.loop(t2, app2.handle)
            )


async def test_topics_same_app(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    t1, t2 = names(topic, ("1", "2"))
    queue = CloseOnEmptyQueue([t1, t2])
    name_one, name_two = names(task_name, ("one", "two"))

    async def one(app: TestContext, a: int) -> int:
        return a + 5

    async def two(app: TestContext, a: int) -> None:
        # N.B.: b2 can use its own brrr instance
        result = await app.call(name_one, topic=t1)(a + 3)
        assert result == 15

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={name_one: one, name_two: two},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(name_two, topic=t2)(7)
        # Listen on different topics with the same worker.
        await asyncio.gather(conn.loop(t1, app.handle), conn.loop(t2, app.handle))


async def test_weird_names(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    async def double(app: TestContext, x: int) -> int:
        return x + x

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={task_name: double}, codec=DemoPickleCodec(), connection=conn
        )
        await app.schedule(task_name, topic=topic)(7)
        await conn.loop(topic, app.handle)
        assert await app.read(task_name)(7) == 14


async def test_app_nop_closed_queue(topic: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    queue.close()
    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(handlers={}, codec=DemoPickleCodec(), connection=conn)
        await conn.loop(topic, app.handle)
        await conn.loop(topic, app.handle)
        await conn.loop(topic, app.handle)


async def test_stop_when_empty(topic: str, task_name: str) -> None:
    # Keeping state of the calls to see how often it’s called
    calls_pre = Counter[int]()
    calls_post = Counter[int]()
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    async def foo(app: TestContext, a: int) -> int:
        calls_pre[a] += 1
        if a == 0:
            return 0
        res = await app.call(foo)(a - 1)
        calls_post[a] += 1
        return res

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={task_name: foo}, codec=DemoPickleCodec(), connection=conn
        )
        await app.schedule(foo, topic=topic)(3)
        await conn.loop(topic, app.handle)

    assert calls_pre == Counter({0: 1, 1: 2, 2: 2, 3: 2})
    assert calls_post == Counter({1: 1, 2: 1, 3: 1})


@pytest.mark.parametrize("use_gather", [(False,), (True,)])
async def test_parallel(topic: str, task_name: str, use_gather: bool) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    name_top, name_block = names(task_name, ("top", "block"))

    parallel = 5
    barrier: asyncio.Barrier | None = asyncio.Barrier(parallel)

    async def block(app: TestContext, a: int) -> int:
        nonlocal barrier
        if barrier is not None:
            await barrier.wait()
        # The barrier was breached once: that is enough to prove _this_ test to
        # be correct.  The tasks end up being run and re-run a few times, and
        # with caching etc it can get confusing to nail the exact amount of
        # parallel runs.  But that’s not what this is testing, this is just
        # testing: if you start N parallel workers, will they all independently
        # handle a job in parallel.  Reaching this line of code proves that.
        # Now it’s done.
        barrier = None
        return a

    async def top(app: TestContext) -> None:
        gather = app.gather if use_gather else asyncio.gather
        await gather(*(app.call(block)(x) for x in range(parallel)))

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={name_top: top, name_block: block},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(top, topic=topic)()
        await asyncio.gather(*(conn.loop(topic, app.handle) for _ in range(parallel)))


async def test_local_brrr_workers_parallel(topic: str, task_name: str) -> None:
    name_top, name_block = names(task_name, ("top", "block"))
    workers = 5
    barrier: asyncio.Barrier | None = asyncio.Barrier(workers)

    async def block(app: TestContext, a: int) -> int:
        nonlocal barrier
        if barrier is not None:
            # Only passes if all workers hold a job at the same time
            await barrier.wait()
        barrier = None
        return a

    async def top(app: TestContext) -> int:
        return sum(await app.gather(*(app.call(block)(x) for x in range(workers))))

    b = LocalBrrr(
        topic=topic,
        handlers={name_top: top, name_block: block},
        codec=DemoPickleCodec(),
        workers=workers,
    )
    assert await b.run(top)() == sum(range(workers))


async def test_local_brrr_workers_failure_stops_other_workers(
    topic: str, task_name: str
) -> None:
    name_top, name_boom, name_stuck = names(task_name, ("top", "boom", "stuck"))
    workers = 3
    started = 0
    cancelled = 0

    async def stuck(app: TestContext, a: int) -> int:
        nonlocal started, cancelled
        started += 1
        try:
            # Never finishes on its own: only cancellation gets it out
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled += 1
            raise
        return a

    async def boom(app: TestContext, a: int) -> int:
        # Fail only once the other workers are mid-job
        while started < workers - 1:
            await asyncio.sleep(0)
        raise RuntimeError("boom")

    async def top(app: TestContext) -> int:
        return sum(
            await app.gather(
                app.call(boom)(0), *(app.call(stuck)(x) for x in range(workers - 1))
            )
        )

    b = LocalBrrr(
        topic=topic,
        handlers={name_top: top, name_boom: boom, name_stuck: stuck},
        codec=DemoPickleCodec(),
        workers=workers,
    )
    before = asyncio.all_tasks()
    # The original exception, not wrapped in an ExceptionGroup
    with pytest.raises(RuntimeError, match="boom"):
        await b.run(top)()
    # The other workers were stopped, not left running
    assert cancelled == workers - 1
    assert asyncio.all_tasks() - before == set()


async def test_local_brrr_workers_failure_with_idle_workers(
    topic: str, task_name: str
) -> None:
    """A failed message is never deleted, so it stays in flight and the queue
    never closes: idle workers would wait in get_message forever unless run()
    stops them."""
    name_top, name_boom = names(task_name, ("top", "boom"))

    async def boom(app: TestContext) -> int:
        raise RuntimeError("boom")

    async def top(app: TestContext) -> int:
        return await app.call(boom)()

    b = LocalBrrr(
        topic=topic,
        handlers={name_top: top, name_boom: boom},
        codec=DemoPickleCodec(),
        workers=3,
    )
    before = asyncio.all_tasks()
    async with asyncio.timeout(5):
        with pytest.raises(RuntimeError, match="boom"):
            await b.run(top)()
    assert asyncio.all_tasks() - before == set()


async def test_local_brrr_workers_cancel_stops_workers(
    topic: str, task_name: str
) -> None:
    name_top, name_stuck = names(task_name, ("top", "stuck"))
    workers = 2
    cancelled = 0

    async def stuck(app: TestContext, a: int) -> int:
        nonlocal cancelled
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled += 1
            raise
        return a

    async def top(app: TestContext) -> int:
        return sum(await app.gather(*(app.call(stuck)(x) for x in range(workers))))

    b = LocalBrrr(
        topic=topic,
        handlers={name_top: top, name_stuck: stuck},
        codec=DemoPickleCodec(),
        workers=workers,
    )
    before = asyncio.all_tasks()
    # A test timeout around run() must not leave workers running either
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.1):
            await b.run(top)()
    # Every worker finished unwinding before run() gave control back
    assert cancelled == workers
    assert asyncio.all_tasks() - before == set()


async def test_stress_parallel(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    name_top, name_fib = names(task_name, ("top", "fib"))

    async def fib(app: TestContext, a: int) -> int:
        if a < 2:
            return a
        return sum(
            await app.gather(
                app.call(fib)(a - 1),
                app.call(fib)(a - 2),
            )
        )

    async def top(app: TestContext) -> None:
        n = await app.call(fib)(1000)
        assert (
            n
            == 43466557686937456435688527675040625802564660517371780402481729089536555417949051890403879840079255169295922593080322634775209689623239873322471161642996440906533187938298969649928516003704476137795166849228875
        )

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={name_top: top, name_fib: fib},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(top, topic=topic)()

        await asyncio.gather(*(conn.loop(topic, app.handle) for _ in range(10)))


async def test_debounce_child(topic: str, task_name: str) -> None:
    calls = Counter[int]()

    async def foo(app: TestContext, a: int) -> int:
        calls[a] += 1
        if a == 0:
            return a

        return sum(await app.gather(*map(app.call(foo), [a - 1] * 50)))

    b = LocalBrrr(topic=topic, handlers={task_name: foo}, codec=DemoPickleCodec())
    await b.run(foo)(3)

    assert calls == Counter({0: 1, 1: 2, 2: 2, 3: 2})


async def test_no_debounce_parent(topic: str) -> None:
    """
    Check that multiple parent calls aren't deduped before the parent
    call succeeds.

    This formalizes an anti-feature: we actually do want to debounce
    calls to the same parent. Let’s at least be explicit about this
    for now. This specifically tests that the synthetic calls generated
    due to DeferredCalls are not deduped for each child. We use a
    barrier to ensure that at least 2 workers process messages so that
    at least one parent call is rerun before all children are finished.
    Otherwise you can get the race condition where one worker finishes
    the child and returns to the parent before another worker gets to
    the child, which would ruin the asserts.
    """
    calls = Counter[str]()
    num_workers = 10
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    barrier = asyncio.Barrier(2)

    async def child(app: TestContext, a: int) -> int:
        calls["child"] += 1
        await barrier.wait()
        return 1

    async def parent(app: TestContext, a: int) -> int:
        calls["parent"] += 1
        # Different argument to avoid debouncing children
        return sum(await app.gather(*map(app.call(child), range(a))))

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers=dict(parent=parent, child=child),
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(parent, topic=topic)(50)
        await asyncio.gather(
            *(conn.loop(topic, app.handle) for _ in range(num_workers))
        )

    # We want to call parent exactly twice: once at the start and once after all
    # children finish. Right now, it gets called too many times because every
    # finished child puts parent back on the queue without checking if it's
    # already there.
    assert calls["parent"] > 2


async def test_visibility_timeout(topic: str, task_name: str) -> None:
    calls = Counter[str]()
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    name_foo, name_bar = names(task_name, ("foo", "bar"))
    barrier = asyncio.Barrier(2)
    cast(Any, store).now = Mock(return_value=0)

    async def bar(_: TestContext, a: int) -> int:
        calls["bar"] += 1
        await barrier.wait()
        return a

    async def foo(app: TestContext, a: int) -> int:
        calls["foo"] += 1
        return await app.call(bar)(1) * a

    async def schedule_now(n: int) -> None:
        await app.schedule(foo, topic=topic)(n)

    async def schedule_future(n: int) -> None:
        """Wait until everything has settled, fast-forward the clock, and reschedule"""
        await wait_all_tasks_blocked()
        cast(Mock, store.now).return_value = 1_000_000_000
        await schedule_now(n)

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={name_foo: foo, name_bar: bar},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await schedule_now(3)
        await schedule_now(4)
        await asyncio.gather(
            # Ensure enough parallel workers to allow concurrency if debouncing
            # didn’t work.
            conn.loop(topic, app.handle),
            conn.loop(topic, app.handle),
            conn.loop(topic, app.handle),
            schedule_future(3),
        )
        assert await app.read(foo)(3) == 3

    # foo gets 3 schedules, 2 returns
    assert calls == Counter({"foo": 3 + 2, "bar": 2})


async def test_visibility_timeout_zero(topic: str, task_name: str) -> None:
    """A visibility timeout of zero is functionally equivalent to never
    debouncing child calls (as long as the clocks are synchronized, which they
    are in this case).

    """
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    calls = Counter[int]()
    p = 5
    N = 3
    # No debouncing:
    expected = {i: 1 if i == 0 else p ** (N - i) for i in range(N + 1)}
    barriers: MutableMapping[int, None | asyncio.Barrier] = {
        k: asyncio.Barrier(v) for k, v in expected.items()
    }

    async def foo(app: TestContext, a: int) -> int:
        calls[a] += 1
        if (barrier := barriers.get(a)) is not None:
            await barrier.wait()
        barriers[a] = None
        if a == 0:
            return a

        return sum(await app.gather(*map(app.call(foo), [a - 1] * p)))

    class TimeoutCodec(DemoPickleCodec):
        @override
        def visibility_timeout(self, _: Call) -> int:
            return 0

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={task_name: foo},
            codec=TimeoutCodec(),
            connection=conn,
        )
        await app.schedule(foo, topic=topic)(N)
        await asyncio.gather(
            *(conn.loop(topic, app.handle) for _ in range(max(expected.values())))
        )

    # +1 for every parent callback
    assert calls == {k: v + (0 if k == 0 else 1) for k, v in expected.items()}


async def test_app_loop_resumable(topic: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    errors = 5

    class MyError(Exception):
        pass

    async def foo(app: TestContext, a: int) -> int:
        nonlocal errors
        if errors:
            errors -= 1
            raise MyError("retry")
        return a

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers=dict(foo=foo), codec=DemoPickleCodec(), connection=conn
        )
        while True:
            try:
                await app.schedule(foo, topic=topic)(29)
                await conn.loop(topic, app.handle)
                break
            except MyError:
                queue.clear()
                continue
        assert await app.read(foo)(29) == 29

    assert errors == 0


async def test_app_loop_resumable_nested(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    name_foo, name_bar = names(task_name, ("foo", "bar"))

    errors = 5

    class MyError(Exception):
        pass

    async def bar(app: TestContext, a: int) -> int:
        nonlocal errors
        if errors:
            errors -= 1
            raise MyError("retry")
        return a

    async def foo(app: TestContext, a: int) -> int:
        return await app.call(bar)(a)

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={name_foo: foo, name_bar: bar},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        while True:
            try:
                await app.schedule(foo, topic=topic)(3)
                await conn.loop(topic, app.handle)
                break
            except MyError:
                queue.clear()
                continue
        assert await app.read(foo)(3) == 3

    assert errors == 0


async def test_app_handler_names(topic: str, task_name: str) -> None:
    name_foo, name_bar = names(task_name, ("foo", "bar"))

    async def foo(app: TestContext, a: int) -> int:
        return a * a

    async def bar(app: TestContext, a: int) -> int:
        # Both are the same.
        return await app.call(foo)(a) * cast(int, await app.call(name_foo)(a))

    handlers: dict[str, Task[TestContext, ..., Any]] = {
        name_foo: foo,
        name_bar: bar,
    }
    async with local_app(
        topic=topic, handlers=handlers, codec=DemoPickleCodec()
    ) as app:
        await app.schedule(name_bar)(4)
        await app.run()
        assert await app.read(name_foo)(4) == 16
        assert await app.read(foo)(4) == 16


async def test_app_subclass(topic: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    async def bar(app: TestContext, a: int) -> int:
        return a + 1

    async def baz(app: TestContext, a: int) -> int:
        return a + 10

    async def foo(app: TestContext, a: int) -> int:
        return await app.call(bar)(a)

    # Hijack any defers and change them to a different task.  Just to prove a
    # point about middleware, nothing particularly realistic.
    class MyAppWorker(AppWorker[TestContext]):
        async def handle(
            self, request: Request, conn: Connection, signal: bytes
        ) -> Response | Defer:
            resp = await super().handle(request, conn, signal)
            if isinstance(resp, Response):
                return resp

            assert isinstance(resp, Defer)

            def change_defer(d: DeferredCall) -> DeferredCall:
                return dataclasses.replace(
                    d, call=dataclasses.replace(d.call, task_name="baz")
                )

            return Defer(calls=map(change_defer, resp.calls))

    handlers = dict(foo=foo, bar=bar, baz=baz)
    async with brrr.serve(queue, store, store) as conn:
        app = MyAppWorker(handlers=handlers, codec=DemoPickleCodec(), connection=conn)
        await app.schedule(foo, topic=topic)(4)
        await conn.loop(topic, app.handle)
        assert await app.read(foo)(4) == 14


async def test_custom_context(topic: str) -> None:
    """
    Inject task name as a custom context.
    """
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    class MyCodec(Codec[str]):
        def encode_call(
            self, task_name: str, args: tuple[Any, ...], kwargs: dict[Any, Any]
        ) -> Call:
            return Call(task_name=task_name, payload=b"", call_hash=task_name)

        async def invoke_task(
            self, call: Call, handler: Any, active_worker: Any, signal: bytes
        ) -> bytes:
            result: str = await handler(call.task_name)
            return result.encode("utf-8")

        def decode_return(self, task_name: str, payload: bytes) -> Any:
            return payload.decode("utf-8")

        def visibility_timeout(self, call: Call) -> int:
            return 1234

    async def foo(ctx: str) -> str:
        return ctx

    async def bar(ctx: str) -> str:
        return ctx

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={"foo": foo, "bar": bar},
            codec=MyCodec(),
            connection=conn,
        )
        await app.schedule(foo, topic=topic)()
        await app.schedule(bar, topic=topic)()
        await conn.loop(topic, app.handle)
        assert await app.read(foo)() == "foo"
        assert await app.read(bar)() == "bar"


async def test_app_root_id(topic: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])

    async def foo(app: TestContext) -> str:
        return app.root_id

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker[TestContext](
            handlers=dict(foo=foo),
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(foo, topic=topic)()
        await conn.loop(topic, app.handle)
        # Ensure that it exists at all
        assert await app.read(foo)()


async def test_cancel_task(topic: str, task_name: str) -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue([topic])
    # arbitrarily chosen
    CANCEL_SIGNAL = b"Cancel now please"

    class CancelCodec(DemoPickleCodec):
        async def invoke_task(
            self,
            call: Call,
            task: Task[DemoPickleCodecContext, ..., Any],
            active_worker: ActiveWorker[DemoPickleCodecContext],
            signal: bytes,
        ) -> bytes:
            if signal == CANCEL_SIGNAL:
                raise Abandon
            return await super().invoke_task(call, task, active_worker, signal)

    name_foo_and_bar, name_foo, name_bar = names(
        task_name, ("foo_and_bar", "foo", "bar")
    )
    calls = []

    async def foo_and_bar(app: TestContext, a: int) -> int:
        # intentionally sequential rather than gather for simplicity
        calls.append(f"foo_and_bar({a})")
        return await app.call(foo)(a) + await app.call(bar)(a)

    async def foo(app: TestContext, a: int) -> int:
        calls.append(f"foo({a})")
        return len(str(a))

    async def bar(app: TestContext, a: int) -> int:
        calls.append(f"bar({a})")
        return a * a

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={name_foo_and_bar: foo_and_bar, name_foo: foo, name_bar: bar},
            codec=CancelCodec(),
            connection=conn,
        )
        root_id = await app.schedule(foo_and_bar, topic=topic)(3)
        assert root_id is not None
        await conn.set_signal(root_id, CANCEL_SIGNAL)
        await conn.loop(topic, app.handle)

        with pytest.raises(NotFoundError):
            await app.read(foo_and_bar)(3)
        assert calls == []


class DuplicatingQueue(CloseOnEmptyQueue):
    """Duplicate all messages, leading to >1 execution"""

    @override
    async def put_message(self, topic: str, body: str) -> None:
        await asyncio.gather(
            super().put_message(topic, body), super().put_message(topic, body)
        )


@pytest.mark.timeout(60)
@pytest.mark.dependencies
async def test_no_overwrite_return() -> None:
    topic = "test"
    cache = InMemoryByteStore()
    queue = DuplicatingQueue([topic])

    was_called = False
    barrier = asyncio.Barrier(2)

    async def foo(app: TestContext) -> str:
        # Race safe because of the GIL, I think
        nonlocal was_called
        await barrier.wait()
        if was_called:
            # Ensure the second call actually returns last
            await asyncio.sleep(1)
            return "last"
        was_called = True
        return "first"

    async with aioboto3.Session().client("dynamodb") as dync:
        table_name = f"brrr_test_{uuid.uuid4().hex}"
        memory = DynamoDbMemStore(dync, table_name)
        await memory.create_table()
        async with brrr.serve(queue, memory, cache) as conn:
            app = AppWorker[TestContext](
                handlers={"foo": foo},
                codec=DemoPickleCodec(),
                connection=conn,
            )
            await app.schedule(foo, topic=topic)()
            await asyncio.gather(
                conn.loop(topic, app.handle), conn.loop(topic, app.handle)
            )
            assert await app.read(foo)() == "first"


# Other tests technically already cover this somewhat, but this test stress
# tests the requirement for the in-memory queue to not shut down when any work
# is in progress, even if some worker reports being idle.
async def test_more_workers_than_jobs() -> None:
    store = InMemoryByteStore()
    queue = CloseOnEmptyQueue(["test"])

    async def bar(app: TestContext) -> int:
        return 3

    async def foo(app: TestContext) -> int:
        await wait_all_tasks_blocked()
        return await app.call(bar)()

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={"bar": bar, "foo": foo},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(foo, topic="test")()

        await asyncio.gather(
            conn.loop("test", app.handle), conn.loop("test", app.handle)
        )


async def test_no_delete_failing() -> None:
    store = InMemoryByteStore()

    class NoDeleteQueue(CloseOnEmptyQueue):
        @override
        async def delete_message(self, topic: str, receipt_handle: str) -> None:
            raise Exception("Do not delete")

    queue = NoDeleteQueue(["test"])

    class MyError(Exception):
        pass

    async def foo(app: TestContext) -> int:
        raise MyError()

    async with brrr.serve(queue, store, store) as conn:
        app = AppWorker(
            handlers={"foo": foo},
            codec=DemoPickleCodec(),
            connection=conn,
        )
        await app.schedule(foo, topic="test")()

        with pytest.raises(MyError):
            await conn.loop("test", app.handle)

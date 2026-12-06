"""StreamingMixin, through a real MarketFeed streaming from a fake stream API, or replaying data stored in a real ParquetIO.

The data engine part (pushing the Ray workers' transformed data to the engine) is not covered here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Generator
    from pathlib import Path

    from pfund_blocks.entities.products.product_base import BaseProduct
    from pfund_blocks.typing import Message
    from pytest_mock import MockerFixture, MockType

    from pfeed.base.requests.stream_request import BaseStreamRequest
    from pfeed.dataflow.dataflow import DataFlow
    from pfeed.market.requests.replay_request import MarketFeedReplayRequest

import asyncio
import contextlib
import datetime
import json
import logging
import pickle
import time
from types import SimpleNamespace

import polars as pl
import pytest
from pfund_blocks.datas.bar_data import Bar
from pfund_blocks.enums import DataCategory
from pfund_blocks.enums.side import Side
from pfund_blocks.resolution import Resolution

from pfeed.config import get_config
from pfeed.dataflow.result import RunResult
from pfeed.io.base_io import IOCapabilities
from pfeed.io.parquet_io import ParquetIO
from pfeed.market.feed import MarketFeed
from pfeed.source import BaseSource
from pfeed.streaming.latency_tracker import LatencyTracker
from pfeed.streaming.stream_api import BaseStreamAPI

TICK, MINUTE = "1t", "1m"


class _StreamAPI(BaseStreamAPI):
    """Sends the given messages to the callback once connected, then disconnects, or stays connected if endless."""

    def __init__(
        self,
        messages: list[Message] | None = None,
        *,
        endless: bool = False,
        error: Exception | None = None,
    ):
        super().__init__(env=cast("Any", "LIVE"))
        self.messages = messages or []
        self.endless = endless
        self.error = error
        self.channels: list[BaseStreamRequest] = []
        self.skip_parse_message: bool | None = None
        self.is_disconnected = False
        self._task: asyncio.Task[None] | None = None

    def get_supported_resolutions(self, product: BaseProduct) -> list[Resolution]:
        return [Resolution(TICK), Resolution(MINUTE)]

    def add_channel(self, request: BaseStreamRequest) -> None:
        self.channels.append(request)

    def set_callback(
        self,
        callback: Callable[[Message], Awaitable[None] | None],
        *,
        skip_parse_message: bool = False,
    ) -> None:
        super().set_callback(callback, skip_parse_message=skip_parse_message)
        self.skip_parse_message = skip_parse_message

    async def _run(self):
        assert self._callback is not None
        for message in self.messages:
            result = self._callback(message)
            if result is not None:
                await result
        if self.error:
            raise self.error
        if self.endless:
            await asyncio.Event().wait()

    async def connect(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def wait_until_disconnected(self) -> None:
        if self._task is not None:
            await self._task

    async def disconnect(self) -> None:
        if self._task is not None:
            _ = self._task.cancel()
            _ = await asyncio.wait([self._task])
        self.is_disconnected = True


class _Feed(MarketFeed):
    # module-level so cloudpickle pickles _parse_streaming_message by reference into the Ray workers
    class Requests(MarketFeed.Requests):
        download = None
        retrieve = None

    DataSource = BaseSource

    @staticmethod
    def _parse_streaming_message(msg: Message) -> Message:
        # NOTE: like a real feed, only parses the messages the stream API left unparsed, i.e. with Ray
        if msg["data"] is not None:
            return msg
        return {**msg, "data": f"parsed:{msg['message']}"}


def _tag_by_user(msg: Message) -> Message:
    # module-level so cloudpickle pickles it by reference into the Ray workers
    return {**msg, "data": f"user:{msg['data']}"}


class _Handler:
    """Stand-in for a data handler, buffers the messages' data and writes them to a JSON file on teardown_streaming().

    A file, so that what a Ray worker's copy flushes can be checked from the main process.
    """

    def __init__(
        self, path: Path, *, fail_write: bool = False, fail_flush: bool = False
    ):
        self.io: Any = SimpleNamespace(CAPABILITIES=ParquetIO.CAPABILITIES)
        self.path = path
        self.fail_write = fail_write
        self.fail_flush = fail_flush
        self.rows: list[Any] = []

    def write_stream(self, msg: Message) -> None:
        if self.fail_write:
            raise RuntimeError("write failed")
        self.rows.append(msg["data"])

    def teardown_streaming(self) -> None:
        if not self.rows:
            return
        if self.fail_flush:
            raise RuntimeError("flush failed")
        existing = json.loads(self.path.read_text()) if self.path.exists() else []
        self.path.write_text(json.dumps(existing + self.rows))
        self.rows.clear()

    def written(self) -> list[Any]:
        return json.loads(self.path.read_text()) if self.path.exists() else []


@pytest.fixture
def stream_api() -> _StreamAPI:
    return _StreamAPI()


@pytest.fixture
def source(
    mocker: MockerFixture, product: BaseProduct, stream_api: _StreamAPI
) -> MockType:
    source = mocker.Mock(spec=BaseSource)
    source.name = "FAKE"
    source.Feeds = {DataCategory.MARKET_DATA: _Feed}
    source.create_product.return_value = product
    source.get_stream_api.return_value = stream_api
    return source


@pytest.fixture
def feed(source: MockType) -> _Feed:
    return _Feed(source, pipeline_mode=True)


@contextlib.contextmanager
def _capture_feed_logs(caplog: pytest.LogCaptureFixture) -> Generator[None]:
    """Captures the feed logger's records with caplog.

    pfeed's logging doesn't propagate to the root logger where caplog listens, so the handler is attached to the feed's logger;
    after stream(), since stream() sets up pfeed's logging again, which removes it.
    """
    logger = logging.getLogger("pfeed.fake")
    logger.addHandler(caplog.handler)
    try:
        yield
    finally:
        logger.removeHandler(caplog.handler)


def _stream_msg(
    product: BaseProduct, resolution: str, i: int, *, parsed: bool = True
) -> Message:
    return {
        "source": "FAKE",
        "account": None,
        "channel": "trades",
        "product": product.name,
        "resolution": repr(Resolution(resolution)),
        "received_at": i,
        "message": i,
        "data": i if parsed else None,
        "error": None,
        "extra": {},
    }


def _record_into(received: list[Any]) -> Callable[[Message], Message]:
    def record(msg: Message) -> Message:
        received.append(msg["data"])
        return msg

    return record


def _stream(
    feed: _Feed, product: BaseProduct, resolution: str = TICK, **kwargs: Any
) -> DataFlow:
    _ = feed.stream(str(product.basis), resolution, **kwargs)
    return feed.dataflows[-1]


# --- __aiter__ ---


def _error_msg(i: int) -> Message:
    """A message for no dataflow, so only the callback and __aiter__() get it."""
    return {
        "source": "FAKE",
        "account": None,
        "channel": "trades",
        "product": None,
        "resolution": None,
        "received_at": i,
        "message": i,
        "data": i,
        "error": "rejected",
        "extra": {},
    }


@pytest.mark.asyncio
async def test_aiter_yields_every_message_until_the_streams_end(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    received: list[Any] = []
    _ = _stream(feed, product, callback=lambda msg: received.append(msg["data"]))
    assert [msg["data"] async for msg in feed] == [0, 1, 2]
    # the callback still gets every message
    assert received == [0, 1, 2]
    assert stream_api.is_disconnected
    assert feed._iter_queue is None
    assert not feed.is_running()


@pytest.mark.asyncio
async def test_aiter_without_streams_raises(feed: _Feed):
    with pytest.raises(RuntimeError, match="No streaming dataflow to iterate over"):
        _ = [msg async for msg in feed]


@pytest.mark.asyncio
async def test_aiter_reraises_the_runs_error(
    feed: _Feed, product: BaseProduct, tmp_path: Path
):
    feed.set_num_workers(1)
    dataflow = _stream(feed, product)
    handler = _Handler(tmp_path / "rows.json")
    handler.io = SimpleNamespace(
        CAPABILITIES=IOCapabilities(append=True, concurrent_partition_writes=False)
    )
    dataflow._handler = cast("Any", handler)
    with pytest.raises(
        RuntimeError, match="does not support concurrent partition writes"
    ):
        _ = [msg async for msg in feed]
    assert feed._iter_queue is None


@pytest.mark.asyncio
async def test_aiter_full_queue_drops_the_oldest_message(
    mocker: MockerFixture,
    feed: _Feed,
    product: BaseProduct,
    stream_api: _StreamAPI,
    caplog: pytest.LogCaptureFixture,
):
    mocker.patch.object(_Feed, "QUEUE_MAXSIZE", 2)
    # NOTE: the stream API sends all messages before the consumer gets the first one, since _callback() doesn't yield control for them
    stream_api.messages = [_error_msg(i) for i in range(3)]
    _ = _stream(feed, product)
    with _capture_feed_logs(caplog):
        assert [msg["data"] async for msg in feed] == [1, 2]
    assert "iteration queue is full, dropping the oldest message" in caplog.text


@pytest.mark.asyncio
async def test_aiter_closing_after_break_ends_the_streams(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    stream_api.endless = True
    _ = _stream(feed, product)
    async with contextlib.aclosing(aiter(feed)) as messages:
        async for msg in messages:
            assert msg["data"] == 0
            break
        assert not stream_api.is_disconnected
    assert stream_api.is_disconnected
    assert feed._iter_queue is None
    assert not feed.is_running()


@pytest.mark.asyncio
async def test_aiter_cancelling_the_consumer_ends_the_streams_and_propagates(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [_stream_msg(product, TICK, 0)]
    stream_api.endless = True
    _ = _stream(feed, product)
    first_received = asyncio.Event()

    async def consume():
        async for _ in feed:
            first_received.set()

    task = asyncio.create_task(consume())
    await first_received.wait()
    _ = task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stream_api.is_disconnected
    assert feed._iter_queue is None
    assert not feed.is_running()


# --- setting up stream dataflows ---


def test_stream_sets_up_the_stream_api(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    _ = _stream(feed, product)
    [request] = feed._requests
    assert stream_api.channels == [request]
    assert stream_api._callback == feed._callback
    assert stream_api.skip_parse_message is False
    assert list(feed._queues) == [request]
    assert list(feed._queues_by_key) == [(product.name, repr(Resolution(TICK)))]


def test_stream_with_ray_leaves_parsing_to_the_workers(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    feed.set_num_workers(1)
    _ = _stream(feed, product)
    assert stream_api.skip_parse_message is True


def test_streams_share_one_faucet(feed: _Feed, product: BaseProduct):
    tick_dataflow = _stream(feed, product, TICK)
    minute_dataflow = _stream(feed, product, MINUTE)
    assert tick_dataflow.faucet is minute_dataflow.faucet
    assert len(feed._queues) == 2


@pytest.mark.asyncio
async def test_streams_reading_the_same_source_data_each_get_every_message(
    feed: _Feed, product: BaseProduct
):
    # 2m isn't streamed by the stream API, so it is resampled from 1m, the same source data as the 1m stream
    minute_dataflow = _stream(feed, product, MINUTE)
    two_minute_dataflow = _stream(feed, product, "2m")
    minute_request, two_minute_request = feed._requests
    assert two_minute_request.data_resolution == Resolution(MINUTE)
    assert minute_dataflow is not two_minute_dataflow
    assert list(feed._queues_by_key) == [(product.name, repr(Resolution(MINUTE)))]

    await feed._callback(_stream_msg(product, MINUTE, 0))

    assert feed._queues[minute_request].qsize() == 1
    assert feed._queues[two_minute_request].qsize() == 1


def test_resample_from_overrides_the_source_resolution(
    feed: _Feed, product: BaseProduct
):
    # 1m is streamed by the stream API, but resample_from builds it from ticks
    _ = _stream(feed, product, MINUTE, resample_from=TICK)
    [request] = feed._requests
    assert request.target_resolution == Resolution(MINUTE)
    assert request.data_resolution == Resolution(TICK)


def test_resample_from_not_streamed_raises(feed: _Feed, product: BaseProduct):
    with pytest.raises(ValueError, match="is not supported in streaming"):
        _ = _stream(feed, product, "1h", resample_from="5m")


def test_resample_from_for_a_non_bar_resolution_raises(
    feed: _Feed, product: BaseProduct
):
    with pytest.raises(ValueError, match="only for bar resolutions"):
        _ = _stream(feed, product, TICK, resample_from=MINUTE)


def test_streaming_the_same_product_and_resolution_twice_raises(
    feed: _Feed, product: BaseProduct
):
    _ = _stream(feed, product)
    with pytest.raises(ValueError, match="is already being streamed"):
        _ = _stream(feed, product)


def test_streaming_different_envs_in_one_feed_raises(feed: _Feed, product: BaseProduct):
    _ = _stream(feed, product, TICK, env="LIVE")
    with pytest.raises(
        ValueError, match="cannot stream PAPER and LIVE in the same feed"
    ):
        _ = _stream(feed, product, MINUTE, env="PAPER")


def test_streaming_backtest_raises(feed: _Feed, product: BaseProduct):
    # stored data is replayed with replay()
    with pytest.raises(
        ValueError, match="streaming is only supported in PAPER and LIVE"
    ):
        _ = _stream(feed, product, env=cast("Any", "BACKTEST"))


def test_stream_dataflow_is_pickled_without_its_faucet(
    feed: _Feed, product: BaseProduct, tmp_path: Path
):
    dataflow = _stream(feed, product)
    dataflow._handler = cast("Any", _Handler(tmp_path / "rows.json"))
    _ = feed.transform(_tag_by_user)

    copy = pickle.loads(pickle.dumps(dataflow))

    # e.g. what a Ray stream worker gets, it receives the messages from the faucet's ROUTER, not from the faucet itself
    assert copy._faucet is None
    with pytest.raises(RuntimeError, match="has no faucet"):
        _ = copy.faucet
    assert copy.is_streaming()
    assert str(copy) == str(dataflow)
    assert copy._process_stream_message(_stream_msg(product, TICK, 1)) == {
        **_stream_msg(product, TICK, 1),
        "data": "user:1",
    }
    assert copy.handler.rows == [1]
    assert dataflow._faucet is not None


def test_stream_latency_is_logged_every_interval(
    feed: _Feed, product: BaseProduct, caplog: pytest.LogCaptureFixture
):
    dataflow = _stream(feed, product)
    dataflow._latency_tracker = LatencyTracker(log_interval=60)
    caplog.set_level(logging.DEBUG, logger="pfeed.fake")
    with _capture_feed_logs(caplog):
        _ = dataflow._process_stream_message(
            {**_stream_msg(product, TICK, 0), "received_at": time.time_ns()}
        )
        assert "latency p50=" not in caplog.text
        # the window has lasted a whole interval, so the next message logs it
        dataflow._latency_tracker._window_start -= 60
        _ = dataflow._process_stream_message(
            {**_stream_msg(product, TICK, 1), "received_at": time.time_ns()}
        )

    assert "msg/s | latency p50=" in caplog.text
    assert dataflow._latency_tracker._latencies_ms == []


def test_stream_latency_is_not_tracked_by_default(feed: _Feed, product: BaseProduct):
    assert _stream(feed, product)._latency_tracker is None


def test_load_after_stream_raises(feed: _Feed, product: BaseProduct, tmp_path: Path):
    _ = _stream(feed, product)
    with pytest.raises(ValueError, match=r"pass io to stream\(\) instead"):
        _ = feed.load(ParquetIO(base_path=str(tmp_path)))


def test_same_callback_for_every_stream_is_allowed(feed: _Feed, product: BaseProduct):
    def callback(msg: Message) -> None: ...

    _ = _stream(feed, product, TICK, callback=callback)
    _ = _stream(feed, product, MINUTE, callback=callback)
    assert feed._user_callback is callback


def test_different_callbacks_raise(feed: _Feed, product: BaseProduct):
    def callback(msg: Message) -> None: ...

    def other_callback(msg: Message) -> None: ...

    _ = _stream(feed, product, TICK, callback=callback)
    with pytest.raises(
        ValueError, match="a feed has one callback for all its streams"
    ) as exc_info:
        _ = _stream(feed, product, MINUTE, callback=other_callback)
    assert "test_different_callbacks_raise.<locals>.callback (test_mixin.py:" in str(
        exc_info.value
    )
    assert (
        "test_different_callbacks_raise.<locals>.other_callback (test_mixin.py:"
        in str(exc_info.value)
    )
    assert "instead of a lambda" not in str(exc_info.value)


def test_lambda_callbacks_created_in_a_loop_raise_with_a_hint(
    feed: _Feed, product: BaseProduct
):
    with pytest.raises(
        ValueError, match=r"Use a named function \(def\) instead of a lambda"
    ):
        for resolution in (TICK, MINUTE):
            _ = _stream(feed, product, resolution, callback=lambda msg: None)


# --- running stream dataflows ---


def test_stream_runs_until_the_stream_ends(
    source: MockType, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    received: list[Any] = []
    feed = _Feed(source)

    result = feed.stream(
        str(product.basis), TICK, callback=lambda msg: received.append(msg["data"])
    )

    assert isinstance(result, RunResult)
    assert result.success
    assert result.data is None
    [dataflow] = result.dataflows
    assert dataflow.result.success
    assert received == [0, 1, 2]
    assert stream_api.is_disconnected
    # the run's state is reset
    assert feed._queues == {}
    assert feed._queues_by_key == {}
    assert feed._user_callback is None
    assert feed._requests == []
    assert not feed.is_running()


@pytest.mark.asyncio
async def test_async_callback_is_awaited(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    received: list[Any] = []

    async def callback(msg: Message) -> None:
        await asyncio.sleep(0)
        received.append(msg["data"])

    _ = _stream(feed, product, callback=callback)
    result = await feed.run_async()
    assert result.success
    assert received == [0, 1, 2]


def test_messages_go_to_their_own_dataflow(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [
        _stream_msg(product, TICK, 0),
        _stream_msg(product, MINUTE, 1),
        _error_msg(9),
        _stream_msg(product, TICK, 2),
    ]
    callback_received: list[Any] = []
    tick_received: list[Any] = []
    minute_received: list[Any] = []
    callback = _record_into(callback_received)
    _ = _stream(feed, product, TICK, callback=callback)
    _ = feed.transform(_record_into(tick_received))
    _ = _stream(feed, product, MINUTE, callback=callback)
    _ = feed.transform(_record_into(minute_received))

    result = feed.run()

    assert result.success
    # the callback gets every message, including the error message which has no dataflow
    assert callback_received == [0, 1, 9, 2]
    assert tick_received == [0, 2]
    assert minute_received == [1]


def test_messages_are_stored_before_the_user_transformations(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI, tmp_path: Path
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    dataflow = _stream(feed, product)
    handler = _Handler(tmp_path / "rows.json")
    dataflow._handler = cast("Any", handler)
    stored_when_transformed: list[int] = []

    def double(msg: Message) -> Message:
        stored_when_transformed.append(len(handler.rows))
        return {**msg, "data": cast("int", msg["data"]) * 2}

    _ = feed.transform(double)
    result = feed.run()

    assert result.success
    # the user's transformation runs after its message is stored, and doesn't change what is stored
    assert stored_when_transformed == [1, 2, 3]
    # end_stream() flushes what's still buffered
    assert handler.written() == [0, 1, 2]


def test_failed_default_transformation_skips_the_message(
    feed: _Feed,
    product: BaseProduct,
    stream_api: _StreamAPI,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    dataflow = _stream(feed, product)
    handler = _Handler(tmp_path / "rows.json")
    dataflow._handler = cast("Any", handler)
    user_received: list[Any] = []

    def fail_on_one(msg: Message) -> Message:
        if msg["data"] == 1:
            raise ValueError("bad message")
        return msg

    dataflow._default_transformations.append(fail_on_one)
    _ = feed.transform(_record_into(user_received))
    with _capture_feed_logs(caplog):
        result = feed.run()

    assert result.success
    # neither stored nor passed to the user's transformations
    assert handler.written() == [0, 2]
    assert user_received == [0, 2]
    assert "transformation failed, skipping message" in caplog.text


def test_failed_user_transformation_still_stores_the_message(
    feed: _Feed,
    product: BaseProduct,
    stream_api: _StreamAPI,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    dataflow = _stream(feed, product)
    handler = _Handler(tmp_path / "rows.json")
    dataflow._handler = cast("Any", handler)

    def fail_on_one(msg: Message) -> Message:
        if msg["data"] == 1:
            raise ValueError("bad message")
        return msg

    _ = feed.transform(fail_on_one)
    with _capture_feed_logs(caplog):
        result = feed.run()

    assert result.success
    assert handler.written() == [0, 1, 2]
    assert "user transformation failed" in caplog.text


def test_failed_dataflow_doesnt_stop_the_others(
    feed: _Feed,
    product: BaseProduct,
    stream_api: _StreamAPI,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    stream_api.messages = [
        _stream_msg(product, resolution, i)
        for i in range(3)
        for resolution in (TICK, MINUTE)
    ]
    tick_dataflow = _stream(feed, product, TICK)
    tick_dataflow._handler = cast(
        "Any", _Handler(tmp_path / "tick.json", fail_write=True)
    )
    minute_dataflow = _stream(feed, product, MINUTE)
    minute_handler = _Handler(tmp_path / "minute.json")
    minute_dataflow._handler = cast("Any", minute_handler)

    with _capture_feed_logs(caplog):
        result = feed.run()

    assert not result.success
    assert not tick_dataflow.result.success
    assert minute_dataflow.result.success
    assert minute_handler.written() == [0, 1, 2]
    assert "FAKE has 1 failed dataflows" in caplog.text


def test_stream_api_error_fails_every_dataflow(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    stream_api.messages = [_stream_msg(product, TICK, 0)]
    stream_api.error = ConnectionError("connection lost")
    tick_dataflow = _stream(feed, product, TICK)
    minute_dataflow = _stream(feed, product, MINUTE)

    result = feed.run()

    assert not result.success
    for dataflow in (tick_dataflow, minute_dataflow):
        assert isinstance(dataflow.result.error, ConnectionError)
    assert stream_api.is_disconnected
    assert not feed.is_running()


@pytest.mark.asyncio
async def test_cancelling_the_run_ends_the_streams(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI, tmp_path: Path
):
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    stream_api.endless = True
    dataflow = _stream(feed, product)
    handler = _Handler(tmp_path / "rows.json")
    dataflow._handler = cast("Any", handler)

    task = asyncio.create_task(feed.run_async())
    while len(handler.rows) < 3:
        await asyncio.sleep(0)
    _ = task.cancel()
    result = await task

    # cancellation is a graceful shutdown, not a failure
    assert result.success
    assert stream_api.is_disconnected
    assert handler.written() == [0, 1, 2]
    assert not feed.is_running()


@pytest.mark.asyncio
async def test_run_inside_an_event_loop_raises(feed: _Feed, product: BaseProduct):
    _ = _stream(feed, product)
    with pytest.raises(
        RuntimeError, match=r"Cannot call feed.run\(\) from within a running event loop"
    ):
        feed.run()


@pytest.mark.asyncio
async def test_run_async_without_streams_raises(feed: _Feed):
    with pytest.raises(
        RuntimeError, match=r"run_async\(\) is only for streaming dataflows"
    ):
        await feed.run_async()


# --- optimizing table IOs ---


def test_lake_optimizer_runs_while_streaming_and_once_at_the_end(
    mocker: MockerFixture,
    monkeypatch: pytest.MonkeyPatch,
    feed: _Feed,
    product: BaseProduct,
    stream_api: _StreamAPI,
    tmp_path: Path,
):
    monkeypatch.setattr(get_config(), "stream_optimize_interval", 60)
    lake_optimizer = mocker.patch("pfeed.streaming.lake_optimizer.LakeOptimizer")
    optimizer = lake_optimizer.return_value
    optimizer.run = mocker.AsyncMock()
    stream_api.messages = [_stream_msg(product, TICK, i) for i in range(3)]
    handler = _Handler(tmp_path / "rows.json")
    _stream(feed, product)._handler = cast("Any", handler)
    # without storage, so no IO
    _ = _stream(feed, product, MINUTE)

    result = feed.run()

    assert result.success
    lake_optimizer.assert_called_once_with(
        [handler.io], interval=60, logger=feed.logger
    )
    optimizer.run.assert_awaited_once_with()
    # after the handlers have flushed
    optimizer.optimize.assert_called_once_with()
    assert handler.written() == [0, 1, 2]


# --- running stream dataflows with Ray ---


@pytest.mark.xdist_group("ray")
@pytest.mark.parametrize("num_workers", [1, 2])
def test_ray_workers_transform_and_flush(
    feed: _Feed,
    product: BaseProduct,
    stream_api: _StreamAPI,
    tmp_path: Path,
    num_workers: int,
):
    pytest.importorskip("ray")
    stream_api.messages = [
        _stream_msg(product, resolution, i, parsed=False)
        for i in range(3)
        for resolution in (TICK, MINUTE)
    ]
    received: list[Any] = []
    feed.set_num_workers(num_workers)
    tick_dataflow = _stream(
        feed, product, TICK, callback=lambda msg: received.append(msg["data"])
    )
    tick_handler = _Handler(tmp_path / "tick.json")
    tick_dataflow._handler = cast("Any", tick_handler)
    minute_dataflow = _stream(feed, product, MINUTE)
    minute_handler = _Handler(tmp_path / "minute.json")
    minute_dataflow._handler = cast("Any", minute_handler)
    _ = feed.transform(_tag_by_user)

    result = feed.run()

    assert result.success
    # the workers parse the messages, the callback gets them unparsed
    assert received == [None] * 6
    # the workers' copies of the handlers are flushed when the workers stop,
    # with the messages stored before the user's transformations
    assert (
        tick_handler.written()
        == minute_handler.written()
        == ["parsed:0", "parsed:1", "parsed:2"]
    )
    assert not feed.is_running()


@pytest.mark.xdist_group("ray")
def test_ray_worker_failed_flush_fails_its_dataflows(
    feed: _Feed, product: BaseProduct, stream_api: _StreamAPI, tmp_path: Path
):
    pytest.importorskip("ray")
    stream_api.messages = [
        _stream_msg(product, TICK, i, parsed=False) for i in range(3)
    ]
    feed.set_num_workers(1)
    dataflow = _stream(feed, product)
    # NOTE: the main process's copy never gets any rows with Ray, so only the worker's copy raises
    dataflow._handler = cast("Any", _Handler(tmp_path / "rows.json", fail_flush=True))

    result = feed.run()

    assert not result.success
    assert "flush failed" in str(dataflow.result.error)


@pytest.mark.xdist_group("ray")
def test_ray_worker_not_stopping_in_time_fails_its_dataflows(
    mocker: MockerFixture, feed: _Feed, product: BaseProduct, stream_api: _StreamAPI
):
    pytest.importorskip("ray")
    import ray

    stream_api.messages = [_stream_msg(product, TICK, 0, parsed=False)]
    feed.set_num_workers(1)
    dataflow = _stream(feed, product)
    # as if the worker were still flushing when the wait timed out
    mocker.patch.object(ray, "wait", return_value=([], []))

    result = feed.run()

    assert not result.success
    assert isinstance(dataflow.result.error, TimeoutError)
    assert "did not stop within" in str(dataflow.result.error)


# --- replaying stored data ---


D1, D2 = datetime.date(2025, 1, 1), datetime.date(2025, 1, 2)
NS_PER_MINUTE = 60 * 1_000_000_000


def _ns(date: datetime.date, minutes: float = 0) -> int:
    midnight = datetime.datetime.combine(date, datetime.time(), tzinfo=datetime.UTC)
    return int(midnight.timestamp()) * 1_000_000_000 + int(minutes * NS_PER_MINUTE)


def _stored_bars(product: BaseProduct, starts: list[int]) -> pl.DataFrame:
    """Cleaned 1m bars starting at the given ns timestamps, the close tells them apart."""
    n = len(starts)
    return pl.DataFrame(
        {
            "date": pl.Series(starts, dtype=pl.Int64).cast(pl.Datetime("ns")),
            "product": [product.name] * n,
            "resolution": [str(Resolution(MINUTE))] * n,
            "open": [float(i) for i in range(n)],
            "high": [float(i) + 1 for i in range(n)],
            "low": [float(i) - 1 for i in range(n)],
            "close": [float(i) for i in range(n)],
            "volume": [1.0] * n,
        }
    )


def _stored_ticks(product: BaseProduct, timestamps: list[int]) -> pl.DataFrame:
    """Cleaned ticks at the given ns timestamps, the price tells them apart."""
    n = len(timestamps)
    return pl.DataFrame(
        {
            "date": pl.Series(timestamps, dtype=pl.Int64).cast(pl.Datetime("ns")),
            "product": [product.name] * n,
            "resolution": [str(Resolution(TICK))] * n,
            "price": [float(i) for i in range(n)],
            "volume": [1.0] * n,
            "side": pl.Series([1] * n, dtype=pl.Int8),
        }
    )


def _replay(
    feed: _Feed,
    product: BaseProduct,
    resolution: str,
    io: ParquetIO,
    stored: pl.DataFrame,
    **kwargs: Any,
) -> DataFlow:
    """Replays from D1 to D2, after storing the given cleaned data where replay() reads it, per date, so a date without rows is missing."""
    _ = feed.replay(
        str(product.basis), resolution, start_date=D1, end_date=D2, io=io, **kwargs
    )
    request = cast("MarketFeedReplayRequest", feed._requests[-1])
    for daily_data_model in request.to_data_model().split_by_date():
        daily = stored.filter(pl.col("date").dt.date() == daily_data_model.date)
        if not daily.is_empty():
            request.create_data_resolution_handler(daily_data_model).write_batch(daily)
    return feed.dataflows[-1]


def _replayed(msg: Message) -> tuple[str | None, int, float]:
    """(resolution, received_at, close or price) of a replayed message."""
    [data] = cast("list[Any]", msg["data"])
    return (
        msg["resolution"],
        msg["received_at"],
        data.close if isinstance(data, Bar) else data.price,
    )


def test_replay_merges_every_request_by_received_at(
    feed: _Feed, product: BaseProduct, tmp_path: Path
):
    io = ParquetIO(base_path=str(tmp_path))
    received: list[tuple[str | None, int, float]] = []
    minute_received: list[Any] = []
    tick_received: list[Any] = []
    # a bar is received at its end, e.g. the bar starting at 00:00 at 00:01
    bars = _stored_bars(product, [_ns(D1, 0), _ns(D1, 1), _ns(D2, 0)])
    ticks = _stored_ticks(product, [_ns(D1, 0.5), _ns(D1, 1), _ns(D1, 1.5)])
    minute_dataflow = _replay(
        feed,
        product,
        MINUTE,
        io,
        bars,
        callback=lambda msg: received.append(_replayed(msg)),
    )
    _ = feed.transform(_record_into(minute_received))
    tick_dataflow = _replay(feed, product, TICK, io, ticks)
    _ = feed.transform(_record_into(tick_received))

    result = feed.run()

    assert result.success
    assert minute_dataflow.result.success
    assert tick_dataflow.result.success
    minute, tick = repr(Resolution(MINUTE)), repr(Resolution(TICK))
    assert received == [
        (tick, _ns(D1, 0.5), 0.0),
        # received at the same time, so in request order
        (minute, _ns(D1, 1), 0.0),
        (tick, _ns(D1, 1), 1.0),
        (tick, _ns(D1, 1.5), 2.0),
        (minute, _ns(D1, 2), 1.0),
        (minute, _ns(D2, 1), 2.0),
    ]
    # each dataflow gets only its own messages, a closed bar or a tick in a list
    [bar] = minute_received[0]
    assert bar == Bar(
        # NOTE: when the Bar object was created, not part of the data
        created_at=bar.created_at,
        resolution=Resolution(MINUTE),
        start_ts=_ns(D1, 0),
        end_ts=_ns(D1, 1),
        updated_ts=_ns(D1, 1),
        open=0.0,
        high=1.0,
        low=-1.0,
        close=0.0,
        volume=1.0,
        is_closed=True,
    )
    assert len(minute_received) == 3
    assert [tick.ts for [tick] in tick_received] == [
        _ns(D1, 0.5),
        _ns(D1, 1),
        _ns(D1, 1.5),
    ]
    assert all(tick.side == Side.BUY for [tick] in tick_received)
    assert not feed.is_running()


def test_replay_skips_missing_dates_with_a_warning(
    feed: _Feed, product: BaseProduct, tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    received: list[Any] = []
    # nothing stored on D1
    _ = _replay(
        feed,
        product,
        MINUTE,
        ParquetIO(base_path=str(tmp_path)),
        _stored_bars(product, [_ns(D2, 0)]),
        callback=lambda msg: received.append(_replayed(msg)),
    )

    with _capture_feed_logs(caplog):
        result = feed.run()

    assert result.success
    assert received == [(repr(Resolution(MINUTE)), _ns(D2, 1), 0.0)]
    assert "is missing 1 dates" in caplog.text


@pytest.mark.parametrize(
    ("replay_pace", "delays"),
    [
        # ASAP
        (0, [0, 0, 0]),
        # fixed cadence
        (0.5, [0, 0.5, 0.5]),
        # realistic: the time between the bars, at most one bar period, e.g. the 3-minute gap before the last bar sleeps 60s
        (None, [0, 60, 60]),
    ],
)
def test_replay_pace(
    mocker: MockerFixture,
    feed: _Feed,
    product: BaseProduct,
    tmp_path: Path,
    replay_pace: float | None,
    delays: list[float],
):
    sleep = asyncio.sleep
    slept: list[float] = []

    async def record_sleep(delay: float) -> None:
        slept.append(delay)
        await sleep(0)

    _ = mocker.patch("asyncio.sleep", new=record_sleep)
    bars = _stored_bars(product, [_ns(D1, 0), _ns(D1, 1), _ns(D1, 5)])
    _ = _replay(
        feed,
        product,
        MINUTE,
        ParquetIO(base_path=str(tmp_path)),
        bars,
        replay_pace=replay_pace,
    )

    assert feed.run().success
    assert slept == delays


@pytest.mark.asyncio
async def test_aiter_gets_every_replayed_message(
    mocker: MockerFixture, feed: _Feed, product: BaseProduct, tmp_path: Path
):
    # an ASAP replay still yields control between messages, so the iteration queue never fills up and drops them
    mocker.patch.object(_Feed, "QUEUE_MAXSIZE", 2)
    bars = _stored_bars(product, [_ns(D1, i) for i in range(5)])
    _ = _replay(
        feed,
        product,
        MINUTE,
        ParquetIO(base_path=str(tmp_path)),
        bars,
        callback=lambda msg: None,
    )

    assert [_replayed(msg)[2] async for msg in feed] == [0.0, 1.0, 2.0, 3.0, 4.0]
    assert not feed.is_running()


def test_replay_and_stream_in_one_feed_raises(
    feed: _Feed, product: BaseProduct, tmp_path: Path
):
    _ = _replay(
        feed,
        product,
        MINUTE,
        ParquetIO(base_path=str(tmp_path)),
        _stored_bars(product, []),
    )
    with pytest.raises(
        ValueError, match="cannot stream LIVE and BACKTEST in the same feed"
    ):
        _ = _stream(feed, product, TICK)

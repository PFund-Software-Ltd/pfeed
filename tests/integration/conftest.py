from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal, cast

if TYPE_CHECKING:
    from pathlib import Path

    from pfund_blocks.entities.products.product_base import BaseProduct
    from pfund_blocks.typing import Message

    from pfeed.base.requests.stream_request import BaseStreamRequest
    from pfeed.io.base_io import BaseIO
    from pfeed.market.requests.stream_request import MarketFeedStreamRequest

import asyncio
import datetime

import pytest
from pfund_blocks.datas.tick_data import Tick
from pfund_blocks.enums.side import Side
from pfund_blocks.resolution import Resolution
from pfund_kit.utils.temporal import get_utc_now

from pfeed.io.ducklake_io import DuckLakeIO
from pfeed.io.parquet_io import ParquetIO
from pfeed.streaming.stream_api import BaseStreamAPI
from pfeed.testing.fake_source import TICK_INTERVAL, FakeSource

NUM_STREAMED_TICKS = 3


class FakeStreamAPI(BaseStreamAPI):
    """Streams NUM_STREAMED_TICKS ticks per channel, one second apart from today's midnight (UTC), then disconnects."""

    def __init__(self, env: Any):
        super().__init__(env=env)
        self._requests: list[MarketFeedStreamRequest] = []
        self._task: asyncio.Task[None] | None = None

    def get_supported_resolutions(self, product: BaseProduct) -> list[Resolution]:
        return [Resolution("1t")]

    def add_channel(self, request: BaseStreamRequest) -> None:
        self._requests.append(cast("MarketFeedStreamRequest", request))

    async def _run(self) -> None:
        assert self._callback is not None
        midnight = datetime.datetime.combine(
            get_utc_now().date(), datetime.time(), tzinfo=datetime.UTC
        )
        midnight_ns = int(midnight.timestamp()) * 1_000_000_000
        for request in self._requests:
            for i in range(NUM_STREAMED_TICKS):
                ts = midnight_ns + i * 1_000_000_000
                message: Message = {
                    "source": "FAKE",
                    "account": None,
                    "channel": "trades",
                    "product": request.product.name,
                    "resolution": repr(request.data_resolution),
                    "received_at": ts,
                    "message": {"i": i},
                    "data": [Tick(ts=ts, price=100.0 + i, volume=1.0, side=Side.BUY)],
                    "error": None,
                    "extra": {},
                }
                if (result := self._callback(message)) is not None:
                    await result

    async def connect(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def wait_until_disconnected(self) -> None:
        if self._task is not None:
            await self._task

    async def disconnect(self) -> None:
        if self._task is not None:
            _ = self._task.cancel()
            _ = await asyncio.wait([self._task])


class FakeStreamingSource[PipelineT: bool = Literal[False]](FakeSource[PipelineT]):
    """FakeSource with the fake stream API, for pfeed's streaming tests."""

    _stream_api: FakeStreamAPI | None = None

    def get_stream_api(self, env: Any) -> FakeStreamAPI:
        # one stream API per source, the feed adds its channels and connects to the same one
        if self._stream_api is None:
            self._stream_api = FakeStreamAPI(env)
        return self._stream_api


@pytest.fixture
def fake_source() -> FakeSource:
    return FakeSource()


@pytest.fixture
def fake_streaming_source() -> FakeStreamingSource:
    return FakeStreamingSource()


@pytest.fixture
def fake_pipeline_source() -> FakeSource[Literal[True]]:
    return FakeSource(pipeline_mode=True)


@pytest.fixture
def tick_interval() -> datetime.timedelta:
    return TICK_INTERVAL


@pytest.fixture(params=[ParquetIO, DuckLakeIO], ids=lambda c: c.__name__)
def io(request: pytest.FixtureRequest, tmp_path: Path) -> BaseIO:
    # always pass io explicitly: retrieve(io=None) falls back to ParquetIO() under the real data_path
    return request.param(base_path=str(tmp_path))

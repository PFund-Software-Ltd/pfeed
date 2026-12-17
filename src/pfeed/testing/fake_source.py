"""A fake data source for tests: a deterministic in-memory vendor that pfeed treats like a real one.

Downloads go through pfeed's real code (normalize, store, retrieve, replay), only the vendor is fake:
no network, and the data is generated, so it's the same on every run. Used by pfeed's integration tests,
and by other repos to test with pfeed without a real vendor, e.g.:

    from pfeed.testing import FakeSource

    feed = FakeSource().market_feed
    feed.download(...)
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar, Literal

if TYPE_CHECKING:
    from pfund_blocks.entities.products.product_base import BaseProduct
    from pfund_blocks.entities.products.product_basis import ProductBasis
    from pfund_blocks.typing import Message

    from pfeed.base.feed import BaseFeed
    from pfeed.market.data_model import MarketDataModel
    from pfeed.market.requests.base_request import MarketFeedBaseRequest

import datetime
import zlib

import polars as pl
from pfund_blocks.enums import DataCategory

import pfeed as pe
from pfeed.enums import DataAccessType, DataProviderType, DataType
from pfeed.source import BaseSource, SourceMetadata

# finer than 1m, so every bar from 1m up has more than one tick (open != close)
TICK_INTERVAL = datetime.timedelta(seconds=30)


def _product_scale(product_name: str) -> float:
    """A deterministic price multiplier in [1, 2) per product, so products don't share prices.

    Kept small, so prices stay in the same order of magnitude for every product.
    """
    return 1 + (zlib.crc32(product_name.encode()) % 100) / 100


# a day's price offsets per 1m bar, repeated: a slow climb ending in a spike up, then a slow fall
# ending in a spike down, so moving averages cross often (strategies trade) but z-scores never
# stay extreme on consecutive bars
_BAR_OFFSETS = (0.50, 0.55, 0.60, 0.65, 0.95, 0.50, 0.45, 0.40, 0.35, 0.05)
_TICKS_PER_BAR = datetime.timedelta(minutes=1) // TICK_INTERVAL


def _price_offset(tick_num: int) -> float:
    """The tick's price offset within [0, 1), each later tick of a 1m bar a bit higher, so open != close."""
    bar_num, tick_in_bar = divmod(tick_num, _TICKS_PER_BAR)
    return _BAR_OFFSETS[bar_num % len(_BAR_OFFSETS)] + tick_in_bar * 0.01


class FakeMarketFeed[PipelineT: bool = Literal[False]](
    pe.MarketFeed[
        "FakeSource[PipelineT]", "MarketFeedBaseRequest", "MarketDataModel", PipelineT
    ]
):
    downloaded_data_date_cols: ClassVar[list[str]] = ["ts"]
    download_dataflow_per_date: ClassVar[bool] = True

    @staticmethod
    def _normalize_downloaded_data(df: pl.LazyFrame) -> pl.LazyFrame:
        # the fake vendor already ships pfeed's columns and dtypes
        return df

    @staticmethod
    def _download_impl(
        request: MarketFeedBaseRequest, data_model: MarketDataModel
    ) -> pl.LazyFrame | None:
        date: datetime.date = data_model.start_date
        ticks = pl.datetime_range(
            date,
            date + datetime.timedelta(days=1),
            TICK_INTERVAL,
            closed="left",
            eager=True,
        )
        num_ticks = len(ticks)
        # prices of a day stay within [day, day + 1) times the product's scale,
        # so rows from different dates or products can't be confused
        day = date.toordinal()
        scale = _product_scale(data_model.product.name)
        return pl.LazyFrame(
            {
                # epoch ms, so the feed's timestamp unit inference runs
                "ts": ticks.dt.epoch("ms"),
                "price": [scale * (day + _price_offset(i)) for i in range(num_ticks)],
                "volume": [float(i + 1) for i in range(num_ticks)],
                "side": [1 if i % 2 == 0 else -1 for i in range(num_ticks)],
            },
            schema_overrides={"side": pl.Int8},
        )

    @staticmethod
    def _parse_streaming_message(msg: Message) -> Message:
        # the fake stream API sends parsed messages
        return msg


class FakeSource[PipelineT: bool = Literal[False]](BaseSource[PipelineT]):
    """Deterministic in-memory vendor: one tick every TICK_INTERVAL per date."""

    Feeds: ClassVar[dict[DataCategory, type[BaseFeed]]] = {
        DataCategory.MARKET_DATA: FakeMarketFeed
    }
    metadata: ClassVar[SourceMetadata] = SourceMetadata(
        name="FAKE",
        url="https://example.com",
        data_categories={DataCategory.MARKET_DATA: {DataType.TICK: ["PERPETUAL"]}},
        provider_type=DataProviderType.VENUE,
        access_type=DataAccessType.FREE,
    )
    market_feed: FakeMarketFeed[PipelineT]

    @classmethod
    def create_product(
        cls, basis: str | ProductBasis, symbol: str = "", name: str = "", **specs: Any
    ) -> BaseProduct:
        # symbol must be set, the fake source has no adapter to derive it
        return super().create_product(
            basis, symbol=symbol or str(basis), name=name, **specs
        )

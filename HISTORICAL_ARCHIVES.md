# Historical market archives

Each provider is a separate distribution discovered through the `pfeed.sources` entry point.
For local review, check out the three plugins beside PFeed. From the PFeed checkout,
install the packages you want in the same Python 3.13+ environment.

```sh
uv venv --python 3.13
uv pip install -e . -e ../pfeed-binance -e ../pfeed-bybit -e ../pfeed-okx
```

| Provider | Individual trades (`1t`) | Native book events (`1q_L2`) |
| --- | --- | --- |
| Binance | Spot, linear and inverse perpetuals and dated futures | Unavailable |
| Bybit | Existing trade plugin | Spot, linear and inverse perpetuals and dated futures |
| OKX | Spot, swaps, dated futures and options | Same selection where published |

Availability varies by instrument and day. Bybit option bundles are outside the verified
instrument directories. OKX options trades were verified on a family bundle. Option
depth availability is unconfirmed. The plugins do not require MarketForge.

## Download and retrieve

Use inclusive UTC dates. Set both endpoints for a single day. Omit `io` to skip storage.

```python
import pfeed as pe
from pfeed.io.parquet_io import ParquetIO

store = ParquetIO(base_path="./archives")
feed = pe.get_feed("bybit", "market_data")
request = dict(product="ETH_BTC_CRYPTO", resolution="1q_L2",
               start_date="2025-04-29", end_date="2025-04-29",
               data_layer="raw", io=store)
result = feed.download(**request)
if not result.success:
    raise RuntimeError(result.errors)
stored = feed.retrieve(**request)
if stored.data is not None:
    print(stored.data.head(3).collect())
```

```python
binance = pe.get_feed("binance", "market_data")
day = dict(start_date="2025-01-01", end_date="2025-01-01")
ticks = binance.download("ETH_BTC_CRYPTO", "1t", data_layer="raw", **day)
bars = binance.download("ETH_BTC_CRYPTO", "1m", **day)

okx = pe.get_feed("okx", "market_data")
trades = okx.download("BTC_USD_IFUT", "1t", expiration="2026-10-30",
                      start_date="2026-10-27", end_date="2026-10-27",
                      data_layer="raw")
books = okx.download("USDC_USDT_CRYPTO", "1q_L2", data_layer="raw",
                     start_date="2026-10-27", end_date="2026-10-27")
```

Use `BTC_USDT_PERP` for linear perpetuals, `BTC_USD_IPERP` for inverse
perpetuals, or `BTC_USDT_FUT` with `expiration` for a linear future.
For an OKX option use `BTC_USD_OPT` with `expiration`, `strike_price` and
`option_type="PUT"` or `"CALL"`. An explicit `symbol` can select an exchange
variant such as `BTC-USD_UM-261030`. Keep the product and contract specs consistent.

## Raw frames

Each row represents one source trade or one native book event. PFeed adds
`_pfeed_date` as a timezone-naive UTC datetime with nanosecond precision.
Download results are sorted by that timestamp, preserving archive and member order
for ties within a day. Equal timestamps and repeated sequence values are retained.
The loader neither reconstructs a book nor fills gaps, deduplicates events, or
reorders by sequence. Preserve the native snapshot and update semantics when replaying
changes downstream. Level arrays retain source order and string values, including zeros.

* Binance ZIP CSVs retain `id`, `price`, `qty`, `quote_qty` (inverse uses
  `base_qty`), `time`, `is_buyer_maker`, and spot `is_best_match`. Raw decimal
  fields are strings. Epoch milliseconds and microseconds are inferred per day.
* Bybit ZIP JSON lines flatten the `data` object once. `s` is the symbol,
  `type` is snapshot or delta, `ts` is publication time in milliseconds,
  and `u` is the update ID. `topic`, `cts` and `seq` are retained when present.
  `b` and `a` are lists of [price, size] levels.
* OKX ZIP trades retain `instrument_name`, `trade_id`, `side`, `price`,
  `size`, `created_time` in milliseconds and nullable `source`. Non-time CSV
  fields remain strings. The loader queries two UTC+8 calendar dates per UTC
  day and filters to [00:00 UTC, next midnight). A warning indicates partial
  coverage when only one archive date is listed. Such results can also be stored.
* OKX UTC depth TAR.GZ or ZIP members carry `instId`, `action` (snapshot or
  update), millisecond `ts`, and nested `bids` and `asks`. Additional level
  fields, `seqId` and `prevSeqId` survive when supplied. The loader filters
  family archives by instrument and timestamp across members.

Use the cleaned layer for trade ticks or bars. Buy and sell sides become +1 and
−1. Volume uses native quantity units, which can be contracts. Raw L2 requires
the exact native resolution. Missing files can yield no data. Inspect
`result.success`, `result.errors` and actual timestamp coverage before relying on
a download. PFeed handles retries for transport errors. Archive payloads and
parsed daily frames use memory, so start with a small instrument and date range.

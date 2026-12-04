# LSE test data

Payloads and WebSocket frames replayed by the mock peers in `crates/lse` ([adapter tests](../README.md#tests)). Files are verbatim LSE captures unless marked as trimmed, split, or built from LSE documentation.

## Provenance

- **Default capture**: Captured on `2026-11-13` with the free `LSE_API_KEY` unless an entry notes another date or the CME Group Lite+ key.
- **Verification**: Every capture was scrubbed for API keys before commit, and every captured Parquet file's SHA-256 matched LSE's `x-checksum-sha256`.
- **Re-capture**: Each entry records the source request parameters and the specific edge case it pins (inspect the file directly for full schemas/rows).
- **Synthetic fixtures**: Files under [Built from LSE's documentation](#built-from-lses-documentation) were synthesized from pinned docs because no key or market-hours session could capture them.

## Exports

Parquet fixtures from `/v3/export` (`adjusted=0&format=parquet`, mock `x-export-id: 15f88a2dca3f401d90c7acae13236f86`):

- `export_gold_futures_tick.parquet`: `market=futures&symbol=GOLD&timeframe=tick` over `2026-10-21T10:00:00Z..10:00:01Z`. Contains two identical trades to test duplicate-trade ID disambiguation.
- `export_xau_usd_commodities_1m.parquet`, `export_eur_usd_forex_1m.parquet`, `export_spx_indices_1m.parquet`: 5-minute windows of 1m candles (`XAU/USD` on `2026-10-21`, `EUR_USD` and `SPX` on `2026-11-12`). Open-stamped in ms with zero volume.
- `export_gold_futures_4h.parquet`: `GOLD` 4h candles over `2026-10-21T00:00:00Z..12:00:00Z` (00:00, 04:00, 08:00).
- `export_aapl_us_stocks_tick.parquet`, `export_vod_uk_stocks_tick.parquet`, `export_ry_ca_stocks_tick.parquet`, `export_btcusdt_crypto_tick.parquet`: `timeframe=tick` slices on `2026-11-12` (all `BTCUSDT` trades share `10:00:00.124`).
- `export_spx_indices_tick.parquet`: `SPX` `timeframe=tick` over `2026-11-12T15:00:00Z..15:00:05Z` (kind `trade`, size `0` index values).
- `export_aapl_call_tick.parquet`, `export_aapl_call_1m.parquet`: `market=us_options&symbol=AAPL++261120C00355000` on `2026-11-12` (`14:30..14:31` ticks; `14:30..14:35` 1m candles with empty 14:34 gap).
- `export_gcz6_trades.parquet`, `export_gcz6_quotes.parquet`: `market=cme&pair_id=4000000002` over `2026-11-12T14:30:00Z..14:30:01Z` (Lite+ key; quotes `2026-11-13`, trades `2026-11-27` with `aggressor`).
- `export_og3z6_c3700_trades.parquet`: `market=cme&pair_id=7026674522&data=trades` over `2026-11-25` (Lite+ key, `2026-11-28`; its put `7026674562` returned `404 data-unavailable`).
- `export_ogf7_p3500_trades.parquet`: `market=cme&pair_id=7000498055&timeframe=tick&data=trades` over `2026-11-25 14:00..16:00` (unzoned timestamps, Lite+ key, `2026-11-27`).

## Reference and macro

Fixtures from `/v3/reference`, `/v3/reference/export`, `/v3/macro/export`, and `/v3/factors`:

- `reference_catalogue.json`: `/v3/reference` catalogue of all 21 collections and their `time_column` metadata.
- `reference_bond_yields_{minute,five_minute,fifteen_minute,thirty_minute,hourly,four_hour,intraday}_us10y.parquet`: `US10Y` intraday bond yield intervals on `2026-11-10` (open-stamped `timestamp[ms, UTC]`).
- `reference_bond_yields_us10y.parquet`: Daily `US10Y` (`2026-11-09..12`, `date32`, Veterans Day gap on Nov 11).
- `reference_{sovereign_yields_augb10y,corporate_bonds_at016322245,credit_indices_cnh_nonfin_ig_0_1,fx_derivatives_audusd_1m_atm}.parquet`: Long-format (`symbol, bucket, date, field, value`) captures over `2026-11-09..11`.
- `reference_insider_trades_team.parquet`: `TEAM` (`2026-10-01..13`, keyed by `filing_date`).
- `reference_{earnings_calendar,dividends,stock_splits}_aapl.parquet`: `AAPL` (`2026` for earnings/dividends; `2014..2026` for splits).
- `reference_{company_profiles,stock_fundamentals}_ahma.parquet`: `AHMA` snapshots (`updated_at` `2026-10-13 05:08:01 UTC`).
- `reference_economic_calendar_us_core_cpi.parquet`: `US.Core Inflation Rate YoY` (14 releases; Feb 11 and Nov 10 lack `actual` to test uncertified past releases).
- `reference_cot_zn.parquet`: `ZN` (`2015-01-06..2026-10-06`; recent 24 rows omit `release_date` and fall back to `created_at`).
- `reference_financial_reports_aapl.parquet`: `AAPL` (`2025-06-01..2026-10-31`; statements carry `accepted_date`, derived rows inherit statement acceptance, and `TTM` rows have none).
- `macro_{release_us_core_cpi,yield_us10y}.parquet`: `/v3/macro/export` (`kind=release` and `kind=yield`).
- `factors_{aapl_us_stocks,gold_futures}.json`: `/v3/factors` for `AAPL` (non-truncated `USD` dividends/splits) and `GOLD` (no splits/dividends).

## Refusals

HTTP status and JSON error bodies from `/v3/export` (free key unless noted):

| File                                        | Status | Trigger                                                                       |
| ------------------------------------------- | ------ | ----------------------------------------------------------------------------- |
| `refusal_symbol_unknown.json`               | 404    | Unknown symbol (`NOSUCH`).                                                    |
| `refusal_plan_required.json`                | 403    | `market=cme&symbol=ESZ6` on free key.                                         |
| `refusal_data_unavailable.json`             | 404    | `GOLD` on a Sunday (`2026-11-08`).                                            |
| `refusal_data_unavailable_tick.json`        | 404    | `forex` `EUR_USD` tick export (quotes only).                                  |
| `refusal_data_unavailable_quotes.json`      | 400    | `GOLD` derived market `data=quotes`.                                          |
| `refusal_data_unavailable_today.json`       | 404    | Same-day export (`2026-11-13` captured at 16:47 UTC before load).             |
| `refusal_reference_data_unavailable.json`   | 404    | `bond_yields` `US10Y` over a weekend.                                         |
| `refusal_date_not_trading.json`             | 404    | `GOLD` on Saturday `2026-11-07`.                                              |
| `refusal_export_too_wide.json`              | 413    | `GCZ6` quotes full day exceeding 2.5M rows (Lite+ key).                       |
| `refusal_history_limit.json`                | 403    | `GCZ4` (`2014`) before Lite+ 12-year retention limit.                         |
| `refusal_level_required_{book,orders}.json` | 403    | `GCZ6` L2 book / L3 orders on Lite+ key.                                      |
| `refusal_plan_required_nasdaq.json`         | 403    | `nasdaq` `NVDA` on free and Lite+ keys (`2026-11-14`, requiring Nasdaq Lite). |

`refusal_{calls,rows,allowance}_exhausted.json` are synthetic `429` fixtures crafted from LSE's documented error codes and `retry_after` fields.

## Listings and usage

- `pairs_cme_{gcz6,gcz4,esz6,ngz6,ngz26,esz26,gcg7}.json`: `/v3/pairs?market=cme` (Lite+ key) pinning decade collision resolution (`GCZ6`, `GCZ4`, `ESZ6`, `GCG7`), 2-digit natural gas (`NGZ26`), and empty `ESZ26`.
- `pairs_cme_options_ogf7_p3500.json`: `/v3/pairs?market=cme_options&symbol=OGF7 P3500` (`2026-11-27`, pair `7000498055`).
- `pairs_nasdaq_{nvda,brk}.json`: `/v3/pairs?market=nasdaq` (`2026-11-14`, free key), including `BRK.B`, `BRK.A`, and delisted/null-name `BRKH`.
- `pairs_cme_options_underlying_gcg7.json`: `/v3/pairs?market=cme_options&underlying=GCG7&limit=10000` (`2026-11-28`, trimmed from 8,996 rows to 11 covering IB drift pairs `OG1Z6`/`OG2Z6`, `OGF7`, `OG3Z6` call/put, and 2017/2027 decade duplicates `OGG7`). Hand-split variants test pagination (`_first.json`, `_rest.json`), unlisted strikes (`_without_og3z6_p3700.json`), and empty two-digit queries (`_gcg27.json`).
- `usage_cme_liteplus.json`: `/v3/usage` on Lite+ key (`2026-11-28`, embedded via `USAGE_CME_LITEPLUS`).

## Sockets and exchange streams

- **Derived sockets (`ws_*.json`, `ws_ticks_*.jsonl`)**: Captured `2026-11-13` on free key (`data-ws`, `london-ws`, `tsx-ws`), including auth frames (symbol lists trimmed to relevant markets/symbols), subscribe/unsubscribe/pong/error frames (`LIMIT_REACHED`, `TOO_MANY_CONNECTIONS`, `INVALID_KEY`), initial ticks, and `OPRA` `AAPL`/`NOSUCHX` chain ack/error frames.
- **CME stream (`cme_*.txt`, `cme_*.json`)**: Captured `2026-11-13`/`14` on Lite+ key: `GCZ6`/`GCG7` L1 `dbn` hex frames, `GCZ6` L1 `json` frame (pinning `json -> dbn` conversion), `key_unknown` HTTP 401 body, `NGZ6` `symbol unavailable` close, and L2/L3 `1008` close frames.
- **Nasdaq stream (`nasdaq_stream_key_unknown.json`)**: Captured `2026-11-14` HTTP 401 `key-unknown` body on free and Lite+ keys.

## Built from LSE's documentation

Synthesized from pinned [`docs-snapshot/site/`](../docs-snapshot/site/) with invented values so upstream doc changes show up in snapshot diffs ([LSE documentation pin](../README.md#lses-documentation)):

- **Book and orders exports**: `export_gcz6_{book,orders}.parquet` and `export_nvda_{trades,quotes,book,orders}.parquet` (zstd Parquet via `pyarrow` matching documented columns/actions `A`/`M`/`C`/`N`, nullable prices, 10-level depths, and `aggressor` values).
- **Stream sessions**: `cme_stream_esz6_l1_json_documented.txt`, `cme_stream_gcz6_{l2,l3}_json_documented.txt`, and `nasdaq_stream_nvda_{l1,l2,l3}_json_documented.txt` (replayed as `dbn` by mock streams, pinning L2 10-level opening snapshots, L3 empty opening snapshots, and `Mbp10Msg`/`MboMsg` layouts).
- **Option ticks**: `ws_ticks_aapl_options_documented.jsonl` (five `AAPL` chain trade ticks using unpadded OSI symbols and nanosecond UTC timestamps derived from `2026-11-12` exported trades).

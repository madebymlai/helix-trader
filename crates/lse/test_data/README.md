# Test data

The payloads and frames the adapter's mock peers replay (see [the crate's tests](../README.md#tests)): LSE's answers captured with a key, and stand-ins built from LSE's documentation where no key of helix's can capture them. What LSE's refusals and plans mean is in [the crate's exports](../README.md#exports).

## Provenance

- A file is LSE's response as LSE sent it, unless its entry says trimmed, cut by hand, rebuilt or built.
- Captures were made on 2026-11-13 with the free key. An entry names the other date or the CME Group Lite+ key where it differs.
- Every capture was scanned for the key before it was kept, and every Parquet capture's SHA-256 matched LSE's `x-checksum-sha256`.
- An entry's request is what to send to capture the file again. The file itself holds its schema and rows; an entry names only what makes it a deliberate fixture.
- A file the [Built from LSE's documentation](#built-from-lses-documentation) section lists was never captured.

## Exports

Parquet files of `/v3/export`, read by the fill tests.

- `export_gold_futures_tick.parquet`: `/v3/export?market=futures&symbol=GOLD&timeframe=tick&adjusted=0&format=parquet&from=2026-10-21T10:00:00Z&to=2026-10-21T10:00:01Z`. Two of its trades are alike (same time, price and size), the duplicate-trade fixture. `x-export-id: 15f88a2dca3f401d90c7acae13236f86` is the id the mock peer sends with every file.
- `export_xau_usd_commodities_1m.parquet`, `export_eur_usd_forex_1m.parquet`, `export_spx_indices_1m.parquet`: 1-minute candles of `XAU/USD` in `commodities` over `[2026-10-21T10:00:00Z, 2026-10-21T10:05:00Z)`, of `EUR_USD` in `forex` over `[2026-11-12T10:00:00Z, 2026-11-12T10:05:00Z)` and of `SPX` in `indices` over `[2026-11-12T15:00:00Z, 2026-11-12T15:05:00Z)`, with `timeframe=1m&adjusted=0&format=parquet`. Each candle is stamped at its open in milliseconds and has no volume.
- `export_gold_futures_4h.parquet`: `/v3/export?market=futures&symbol=GOLD&timeframe=4h&adjusted=0&format=parquet&from=2026-10-21T00:00:00Z&to=2026-10-21T12:00:00Z`, 4-hour candles at 00:00, 04:00 and 08:00.
- `export_aapl_us_stocks_tick.parquet`, `export_vod_uk_stocks_tick.parquet`, `export_ry_ca_stocks_tick.parquet`, `export_btcusdt_crypto_tick.parquet`: tick slices (`timeframe=tick&adjusted=0&format=parquet`) of `AAPL` in `us_stocks` over `[2026-11-12T15:00:00Z, 2026-11-12T15:00:01Z)`, of `VOD` in `uk_stocks` over `[2026-11-12T10:00:00Z, 2026-11-12T10:01:00Z)`, of `RY` in `ca_stocks` over `[2026-11-12T15:00:00Z, 2026-11-12T15:01:00Z)` and of `BTCUSDT` in `crypto` over `[2026-11-12T10:00:00Z, 2026-11-12T10:00:01Z)`. All of BTCUSDT's trades are at 10:00:00.124.
- `export_spx_indices_tick.parquet`: the tick slice of `SPX` over `[2026-11-12T15:00:00Z, 2026-11-12T15:00:05Z)`. Its rows are of kind `trade` and size 0, the index's values.
- `export_aapl_call_tick.parquet`, `export_aapl_call_1m.parquet`: `/v3/export?market=us_options&symbol=AAPL++261120C00355000&adjusted=0&format=parquet` with `timeframe=tick&from=2026-11-12T14:30:00Z&to=2026-11-12T14:31:00Z` and with `timeframe=1m&from=2026-11-12T14:30:00Z&to=2026-11-12T14:35:00Z`: AAPL's 355 call of 20 November 2026. The OSI symbol is padded and its spaces are sent as `+`, as the adapter's query encoder sends them. The candles open at 14:30 to 14:33; none opens at 14:34, which had no trade.
- `export_gcz6_trades.parquet`, `export_gcz6_quotes.parquet`: `/v3/export?market=cme&pair_id=4000000002&data=trades` and `data=quotes`, `adjusted=0&format=parquet&from=2026-11-12T14:30:00Z&to=2026-11-12T14:30:01Z`, GCZ6 of 2026, Lite+ key. The quotes were captured on 2026-11-13, the trades on 2026-11-27, once LSE's trades carried their `aggressor` column.
- `export_og3z6_c3700_trades.parquet`: OG3's 3700 call expiring at `2026-12-18T18:30:00Z` (pair 7026674522): `/v3/export?market=cme&pair_id=7026674522&data=trades&adjusted=0&format=parquet&from=2026-11-25T00:00:00Z&to=2026-11-26T00:00:00Z`, Lite+ key, captured on 2026-11-28. Its put (pair 7026674562) answered `404 data-unavailable`, "No stored data for this selection", for that day.
- `export_ogf7_p3500_trades.parquet`: `/v3/export?market=cme&pair_id=7000498055&timeframe=tick&data=trades&adjusted=0&format=parquet&from=2026-11-25 14:00:00&to=2026-11-25 16:00:00`, Lite+ key, captured on 2026-11-27. The window is in the unzoned form.

## Reference and macro

Answers of `/v3/reference`, `/v3/reference/export`, `/v3/macro/export` and `/v3/factors`. A request with no dates asks the whole series.

- `reference_catalogue.json`: `/v3/reference`, LSE's catalogue of its 21 reference collections, each with its `time_column`.
- `reference_bond_yields_four_hour_us10y.parquet`: `/v3/reference/export?dataset=bond_yields_four_hour&symbol=US10Y&from=2026-11-10&to=2026-11-10&format=parquet`. `ts` is a `timestamp[ms, UTC]` at each interval's open, 00:00 to 20:00. The 20:00 row closes at the day's close (5.0, the daily row's), which shows that `ts` is the open.
- `reference_bond_yields_minute_us10y.parquet`, `reference_bond_yields_five_minute_us10y.parquet`, `reference_bond_yields_fifteen_minute_us10y.parquet`, `reference_bond_yields_thirty_minute_us10y.parquet`, `reference_bond_yields_hourly_us10y.parquet`, `reference_bond_yields_intraday_us10y.parquet`: the same request of each of LSE's other bond yield intervals (`dataset=…`), `ts` at each interval's open.
- `reference_bond_yields_us10y.parquet`: `dataset=bond_yields&symbol=US10Y&from=2026-11-09&to=2026-11-12`. `date` is a `date32`; the 11th, Veterans Day, has no row.
- `reference_sovereign_yields_augb10y.parquet`, `reference_corporate_bonds_at016322245.parquet`, `reference_credit_indices_cnh_nonfin_ig_0_1.parquet`, `reference_fx_derivatives_audusd_1m_atm.parquet`: `AUGB10Y` in `sovereign_yields` over `2026-11-10` to `2026-11-11`, and `AT016322245` in `corporate_bonds`, `CNH_NONFIN_IG_0_1` in `credit_indices` and `AUDUSD_1M_ATM` in `fx_derivatives` over `2026-11-09` to `2026-11-11`. Each holds `symbol, bucket, date, field, value`, a row a field of a day.
- `reference_insider_trades_team.parquet`: `TEAM` in `insider_trades` over `2026-10-01` to `2026-10-13`, keyed by `filing_date`.
- `reference_earnings_calendar_aapl.parquet`, `reference_dividends_aapl.parquet`: `AAPL` over 2026. `reference_stock_splits_aapl.parquet`: `AAPL` over `2014-01-01` to `2026-12-31`.
- `reference_company_profiles_ahma.parquet`, `reference_stock_fundamentals_ahma.parquet`: `AHMA`, no dates: one snapshot each, `updated_at` 2026-10-13 05:08:01 UTC.
- `reference_economic_calendar_us_core_cpi.parquet`: `US.Core Inflation Rate YoY`, no dates: 14 releases from 18 December 2025 to 10 December 2026. `datetime` is a `timestamp[ms, UTC]` on the day of `date`. The past releases of 11 February and 10 November 2026 have no `actual`.
- `reference_cot_zn.parquet`: `ZN` in `cot`, 6 January 2015 to 6 October 2026: reports of a Tuesday. `release_date` is three days after `date`, but for the 24 since 28 April 2026, which have none. `created_at` is LSE's ingest: the Friday at about 20:30 UTC since then, and 12 January 2026 for the reports it filled at once before.
- `reference_financial_reports_aapl.parquet`: `AAPL` in `financial_reports` over `2025-06-01` to `2026-10-31`. The statements (`income`, `balance`, `cashflow`) carry `accepted_date`, a `timestamp[ms, UTC]`, and `filing_date`; the rows derived from them (`metrics`, `ratios`, `growth`) carry neither. The trailing twelve months' (`TTM`) metrics and ratios of 7 October 2026 belong to no statement. LSE's `accepted_date` is the SEC's acceptance time, in Eastern time in the `data` column's JSON (`acceptedDate`), converted to UTC.
- `macro_release_us_core_cpi.parquet`: `/v3/macro/export?kind=release&code=US.Core Inflation Rate YoY&format=parquet`, columns `released_at, actual, previous, consensus, forecast`, the economic calendar's values and times. `macro_yield_us10y.parquet`: `kind=yield&code=US10Y&from=2026-11-09&to=2026-11-12`, columns `day, close`, the closes of `reference_bond_yields_us10y.parquet`.
- `factors_aapl_us_stocks.json`, `factors_gold_futures.json`: `/v3/factors?market=us_stocks&symbol=AAPL`, AAPL's splits and dividends, newest first, in `USD`, not truncated; and `market=futures&symbol=GOLD`, which has no split and no `dividends` key.

## Refusals

LSE's refusals as status and body. Requests are of `/v3/export` and asked of the free key unless the entry says otherwise.

| File                                                                     | Status | Request                                                                                                                                                                                                                                                               |
| ------------------------------------------------------------------------ | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `refusal_symbol_unknown.json`                                            | 404    | the export of `symbol=NOSUCH`                                                                                                                                                                                                                                         |
| `refusal_plan_required.json`                                             | 403    | `market=cme&symbol=ESZ6`                                                                                                                                                                                                                                              |
| `refusal_data_unavailable.json`                                          | 404    | GOLD's export over `[2026-11-08T03:00:00Z, 2026-11-08T03:00:02Z)`, a Sunday                                                                                                                                                                                           |
| `refusal_data_unavailable_tick.json`                                     | 404    | `market=forex&symbol=EUR_USD` as ticks: LSE stores quotes of forex, not trades                                                                                                                                                                                        |
| `refusal_data_unavailable_quotes.json`                                   | 400    | `market=futures&symbol=GOLD&data=quotes&adjusted=0&format=parquet&from=2026-10-21T10:00:00Z&to=2026-10-21T10:00:01Z`: LSE serves a derived market's past as timeframes alone                                                                                          |
| `refusal_data_unavailable_today.json`                                    | 404    | GOLD's export over `[2026-11-13T00:00:00Z, 2026-11-13T16:00:00Z)`, captured at 16:47 UTC that day, before LSE had loaded the day                                                                                                                                      |
| `refusal_reference_data_unavailable.json`                                | 404    | the bond yields export of US10Y over `2026-11-07` to `2026-11-08`, a weekend                                                                                                                                                                                          |
| `refusal_date_not_trading.json`                                          | 404    | GOLD's export of the date `2026-11-07`, a Saturday                                                                                                                                                                                                                    |
| `refusal_export_too_wide.json`                                           | 413    | `market=cme&symbol=GCZ6&data=quotes&adjusted=0&format=parquet&from=2026-11-10T00:00:00Z&to=2026-11-11T00:00:00Z`, Lite+ key: a day of GCZ6's quotes is past the 2,500,000 rows one export may read                                                                    |
| `refusal_history_limit.json`                                             | 403    | `market=cme&pair_id=4000992242&data=trades&adjusted=0&format=parquet&from=2014-11-03T14:30:00Z&to=2014-11-03T14:30:01Z`, Lite+ key: GCZ4 of 2014, before the history that plan holds                                                                                  |
| `refusal_level_required_book.json`, `refusal_level_required_orders.json` | 403    | `market=cme&pair_id=4000000002&data=book` and `data=orders`, `adjusted=0&format=parquet&from=2026-11-12T14:00:00Z&to=2026-11-12T15:00:00Z`, Lite+ key                                                                                                                 |
| `refusal_plan_required_nasdaq.json`                                      | 403    | `market=nasdaq&symbol=NVDA&data=trades&adjusted=0&format=parquet&from=2026-11-12T15:00:00Z&to=2026-11-12T15:00:01Z`, captured on 2026-11-14 with the free key and, a call later, with the Lite+ key: LSE answered with the same bytes, `plan-required`, `Nasdaq Lite` |

`refusal_calls_exhausted.json`, `refusal_rows_exhausted.json` and `refusal_allowance_exhausted.json` are 429s that were not captured, since provoking one takes a minute's calls, a day's rows or a week's allowance. Their codes and messages are as LSE's API documentation gives them ("Calls a minute", "Rows per export and per day", "One download at a time"), with the `retry_after` in seconds that the documentation says the body of the first two carries. The tests send them with a `Retry-After` header of their own.

## Listings

Answers of `/v3/pairs`. The `market=cme` and `market=cme_options` answers use the Lite+ key.

- `pairs_cme_gcz6.json`, `pairs_cme_gcz4.json`, `pairs_cme_esz6.json`, `pairs_cme_ngz6.json`, `pairs_cme_ngz26.json`, `pairs_cme_esz26.json`: `/v3/pairs?market=cme&symbol=…`. LSE names a contract by its year's last digit, so GCZ6, GCZ4 and ESZ6 each list a contract of 2026 or 2024 and one ten years before (GCZ4's 2014 contract is named `GC futures 2014-12`, its 2024 one `GCZ4`). NGZ6 lists 2016's alone and NGZ26 2026's. ESZ26 lists nothing.
- `pairs_cme_gcg7.json`: `symbol=GCG7`, the contracts of 2017 (4000625544) and of 2027 (4000000192).
- `pairs_cme_options_ogf7_p3500.json`: `/v3/pairs?market=cme_options&symbol=OGF7 P3500`, captured on 2026-11-27: OG's 3500 put on GCG7, expiring at `2026-12-28T18:30:00Z`, pair 7000498055. The two-digit name `OGF27 P3500` lists none, and `market=cme` lists no option: an option is listed there by `underlying=GOLD&instrument_type=option` alone.
- `pairs_nasdaq_nvda.json`, `pairs_nasdaq_brk.json`: `/v3/pairs?market=nasdaq&symbol=NVDA` and `/v3/pairs?market=nasdaq&q=BRK`, captured on 2026-11-14 with the free key, which reads any market's catalogue. NVDA's one listing is 2000008377, the number LSE's docs give NVDA in `us_stocks` too. BRK's listings include `BRK.B`, `BRK.A` and `BRKH` twice (delisted on 2024-12-18, and listed now); several delisted listings have no `name` (`null`).

The options of GCG7 are `pairs_cme_options_underlying_gcg7.json`: `/v3/pairs?market=cme_options&underlying=GCG7&limit=10000`, captured on 2026-11-28, one page of the 8,996 options LSE lists on GCG7, of 2017 (`underlying_pair_id` 4000625544) and of 2027 (4000000192). The file is trimmed to eleven rows, its `count` and `total` set to them:

| Option                    | Pair id                | Kept for                                                            |
| ------------------------- | ---------------------- | ------------------------------------------------------------------- |
| OG1Z6 P3200               | 7000496571             | IB's definitions in `src/venues/ib/test_data/` are compared with it |
| OG2Z6 P2900               | 7026674491             | the same                                                            |
| OGF7 P3500                | 7000498055             | the option of `pairs_cme_options_ogf7_p3500.json`                   |
| OGF7 C3500, C3700         | 7000497425, 7000497465 | the other OGF7 options                                              |
| OG3Z6 C3700               | 7026674522             | `export_og3z6_c3700_trades.parquet` holds its trades                |
| OG3Z6 P3700               | 7026674562             | its put, which has no trades for that day                           |
| OGG7 C2100, P2100 of 2017 | 7021932716, 7021932873 | the two names the page lists twice                                  |
| OGG7 C2100, P2100 of 2027 | 7026563275, 7026563282 | the same                                                            |

Three files are cut by hand from it:

- `pairs_cme_options_underlying_gcg7_first.json` and `_rest.json`: its nine rows but OG1Z6 P3200 and OG2Z6 P2900, as two pages for the paging test, the first five from offset 0 and the last four from offset 5.
- `pairs_cme_options_underlying_gcg7_without_og3z6_p3700.json`: its eleven rows less OG3Z6 P3700, to stand for a strike LSE does not list.
- `pairs_cme_options_underlying_gcg27.json`: `underlying=GCG27&limit=1`, captured on 2026-11-28 with the Lite+ key. The two-digit name lists none.

## Usage

- `usage_cme_liteplus.json`: `/v3/usage` with the Lite+ key (its `rows.day` is 2026-11-28), the plan and limits of that key. `USAGE_CME_LITEPLUS` in `src/testing.rs` includes it.

## Sockets

Frames of the free key's data-ws, london-ws and tsx-ws, captured on 2026-11-13. Which socket serves which symbols, and the names each gives them, is in [the crate's live quotes](../README.md#live-quotes). A tick file holds the first tick after the subscription of each symbol, LSE's last tick, one a line, as LSE sent it.

- `ws_welcome.json`, `ws_authenticated_futures.json`, `ws_subscribed_gold.json`, `ws_unsubscribed_gold.json`, `ws_pong.json` and `ws_ticks_gold.jsonl`: data-ws's welcome, its authenticated frame, the subscription of `GOLD.F` with its first three ticks (16:44:55 to 16:45:00 UTC), its unsubscription and the pong to a ping. The authenticated frame's list of symbols is trimmed to the 33 futures it lists (those suffixed `.F`); the rest is as LSE sent it.
- `ws_error_limit_reached.json`, `ws_error_too_many_connections.json`, `ws_error_invalid_key.json`: data-ws's refusals of a 17th symbol on the key's 16, of a second connection on the key's one (LSE then closed it with 1008, "too many connections") and of a key it does not know.
- `ws_authenticated_data.json`, `ws_authenticated_london.json`, `ws_authenticated_tsx.json` and `ws_ticks_data.jsonl`, `ws_ticks_london.jsonl`, `ws_ticks_tsx.jsonl`: captured from 22:09 to 22:16 UTC. Each authenticated frame is as LSE sent it but for its list of symbols, trimmed:

  | Socket    | Symbols kept                                                           | Symbols ticked                                     |
  | --------- | ---------------------------------------------------------------------- | -------------------------------------------------- |
  | data-ws   | `GOLD.F`, `AAPL`, `BRK.B`, `EUR/USD`, `XAU/USD`, `SPX.IDX`, `BTC/USD`  | the same seven, `BTC/USD`'s tick of 8 November     |
  | london-ws | the UK stocks (suffixed `.L`) and the 184 symbols of category `Crypto` | `VOD.L`, `BT-A.L`, `BTC/USD`                       |
  | tsx-ws    | the Canadian stocks (suffixed `.TO`), `NVDA.TO` alone                  | `NVDA.TO`, and `RY.TO`, which tsx-ws does not list |

- `ws_options_subscribed_aapl.json`, `ws_options_unsubscribed_aapl.json`, `ws_error_invalid_underlying.json`: data-ws's answers to `{"action": "subscribe_options", "underlying": "AAPL"}`, to the chain of `NOSUCHX`, which lists no options, and to `{"action": "unsubscribe_options", "underlying": "AAPL"}`. They were captured on one connection at 23:37 UTC, US options closed, so no tick came in the 10 s the chain was held, and written again in JSON as read.

## CME stream

Frames of LSE's CME stream, `wss://cme.londonstrategicedge.com/v1/stream`, with the Lite+ key. A text frame is as LSE sent it and a binary frame is in hex, one frame a line. The stream's protocol is in [the crate's live CME Globex](../README.md#live-cme-globex).

- `cme_stream_gcz6_gcg7_l1_dbn.txt`: one connection subscribing `{"op": "subscribe", "symbols": ["GCZ6", "GCG7"], "level": 1, "encoding": "dbn"}`, at 22:23 UTC on 2026-11-13, after CME's Friday close: the `hello`, then each contract's `snapshot_begin`, its opening record as a binary frame (LSE's 24-byte header, then an 80-byte `Mbp1Msg`: the best bid and offer at the close, no price of its own, side `N`), and `snapshot_end`. Nothing more came within 15 s.
- `cme_stream_gcz6_l1_json.txt`: the same stream subscribing GCZ6 alone in the `json` encoding, at 22:22 UTC: the opening record of the file above (sequence 1794) as JSON. The pair tests the conversion of a `json` record into a `dbn` frame (see [the crate's tests](../README.md#tests)).
- `cme_stream_key_unknown.json`: the body of LSE's HTTP 401 to a stream connection without a CME Group key, as LSE's documentation gives it.
- `cme_close_symbol_unavailable.json`: the code and reason of LSE's close of a subscription naming NGZ6, a contract the stream does not carry (it carries NGZ26).
- `cme_close_level_required.json`: the code and reason of LSE's close of a subscription to GCZ6 at Level 2, and of one at Level 3, captured on 2026-11-14 at 00:02 UTC, one connection at a time. LSE sent no `hello` or other frame before closing with 1008, `CME Levels 2 and 3 need CME Standard or above`.

## Nasdaq stream

- `nasdaq_stream_key_unknown.json`: the body of LSE's HTTP 401 to a connection to `wss://nasdaq.londonstrategicedge.com/v1/stream`, captured on 2026-11-14 at 00:30 UTC with the Lite+ key and then with the free key, which LSE answered alike, one connection at a time: `key-unknown`, "send a valid API key", the body of `cme_stream_key_unknown.json`. No frame came on either.

## Built from LSE's documentation

These files were never captured, because no key of helix's can: CME Group Lite+ holds Level 1 alone, no key holds a Nasdaq plan, CME was closed for the ESZ6 session, and US options were not trading when the free key was at hand. Each is built from [LSE's documentation](../docs-snapshot/site/) as the adapter's pin holds it, so a change in LSE's documentation shows in `git diff` of the snapshot (see [the crate's documentation pin](../README.md#lses-documentation)). Their values are made up.

### Book and orders exports

`export_gcz6_book.parquet` and `export_gcz6_orders.parquet`: a book and an orders export of GCZ6 of 2026 by pair id 4000000002, over the second of `export_gcz6_trades.parquet`, built with pyarrow and zstd-compressed as LSE's files are.

- The columns are those of LSE's API documentation ("The selection", in [`ApiDocumentation.txt`](../docs-snapshot/site/ApiDocumentation.txt)). The actions and sides are the codes of the CME stream documentation ("The record"): `A`, `M`, `C` and `N` for a book's level or an order added, changed, removed or none, `B` and `A` for bid and ask.
- LSE's documentation gives no column types, so the files assume them: `time` a `timestamp[ns, UTC]`; prices and sizes doubles, the prices nullable, as LSE's captured CME exports have them; `sequence` and a level's orders `uint32`; `depth` `uint8`; `action`, `side` and `order_id` strings.
- The values are at GCZ6's tick of 0.10. The book holds four rows: an order joining the best bid; two of one time, the best bid's size changing then an order joining the best ask; and the ninth ask level removed, its last two ask levels empty (no price, no size, no orders). The orders hold five: two added at one time, one changed, one removed, and one of no action (`N`, no price) at a third time.

`export_nvda_trades.parquet`, `export_nvda_quotes.parquet`, `export_nvda_book.parquet`, `export_nvda_orders.parquet`: NVDA over `[2026-11-12T14:30:00Z, 2026-11-12T14:30:01Z)`, in the Arrow schemas of GCZ6's files, LSE's documentation giving one schema of each for CME Globex and Nasdaq TotalView.

- The trades carry the `aggressor` column of GCZ6's: buy, buy, sell and unknown, the three sides the documentation gives. The first two trades are alike (same time, price and size).
- The values are at NVDA's tick of a cent, in shares. The book and orders are GCZ6's rows, each price p written as 211.15 + (p - 3908.10) / 10 and each size a hundredfold, with the order ids 382910001 and 382910002.

### Stream sessions

The mock stream sends every `json` file here as the `dbn` encoding does, its `hello` naming that encoding and each record converted as for `cme_stream_gcz6_l1_json.txt`.

- `cme_stream_esz6_l1_json_documented.txt`: the six messages of a Level 1 subscription to ESZ6 in the `json` encoding, as written in the WebSocket documentation ("CME Group stream", "Server messages"): the `hello` (epoch 24), ESZ6's opening (sequence 20540), a change of its best bid and offer (20541) and a trade of 1 at 7012.75 (20542) of side `A`, in which a seller took the bid.
- `cme_stream_gcz6_l2_json_documented.txt`, `cme_stream_gcz6_l3_json_documented.txt`: a Level 2 and a Level 3 subscription to GCZ6, each as the captured Level 1 session (`cme_stream_gcz6_l1_json.txt`) has it: `hello` (with the level asked), `snapshot_begin`, `snapshot_end` and the records. The dataset, epoch (2) and GCZ6's stream number (1496506229) are as captured. A record's fields are those the documentation lists, with `rtype` and `length` of Databento's `Mbp10Msg` (10, 92) and `MboMsg` (160, 14). The documentation lists no `channel_id`, which the test support writes as 0. The values are the book's and orders' of the GCZ6 exports above, each `ts_recv` a fraction of a millisecond after its exchange time. The two sessions open differently:
  - Level 2 opens with `count` 1 and its last ten levels a side as a `snapshot_book` record of no action of its own (action `M`, side `N`, no price), as LSE's Level 1 opening is.
  - Level 3 opens with `count` 0, then `snapshot_end`: "the stream carries order events and no opening book".
- `nasdaq_stream_nvda_l1_json_documented.txt`, `nasdaq_stream_nvda_l2_json_documented.txt`, `nasdaq_stream_nvda_l3_json_documented.txt`: LSE's documentation says the Nasdaq stream "sends the same messages for stocks" as the CME stream, so NVDA's sessions are built as the CME ones are. Level 2 and Level 3 are GCZ6's sessions with NVDA's symbol, prices, sizes and order ids of the built exports. Level 1 follows the documented ESZ6 session, each record's flags ESZ6's, and its trade carries the aggressor side the documentation gives ("Record fields"). NVDA's stream number, 11667, is the number of NVDA's records in Databento's `XNAS.ITCH` (`src/venues/databento/test_data/definition_nvda.dbn.zst`), as LSE's CME stream gives a contract the number Databento's records carry. The epoch (1) and the `hello`'s dataset (`...`, as LSE's documented `hello` elides it) are unknown for the Nasdaq stream.

### Options ticks

`ws_ticks_aapl_options_documented.jsonl`: five ticks of AAPL's chain as the WebSocket documentation describes them ("The tick": `type`, `symbol`, `price`, `volume` and `ts`; `name` is made up). The symbol is the OSI form without spaces ("Option chains") and `ts` is to the nanosecond in `Z`. A tick has no `bid` or `ask`, LSE's US options feed carrying trades alone. The values are trades of 12 November 2026 as LSE exported them: the first two of `AAPL  261120C00355000` from 14:30:00 UTC (as `export_aapl_call_tick.parquet` holds them), then one each of `AAPL  261113C00360000`, `AAPL  261118C00360000` and `AAPL  270917P00325000` (LSE's options flow of AAPL over that second), in time order.

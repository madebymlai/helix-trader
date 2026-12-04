# Databento definitions

`fill-catalog` fills the definitions of `GLBX` instruments (CME Globex), `XNAS` instruments (Nasdaq TotalView stocks) and `OPRA` instruments (US option contracts) from Databento's `GLBX.MDP3`, `XNAS.ITCH` and `OPRA.PILLAR` datasets. It runs through the [node fill](../../catalog/README.md): each request names Databento's client, and Nautilus' data engine writes each answer back to the catalog.

These instruments' history and live data are [LSE](../lse/README.md)'s, and [IB](../ib/README.md) trades them (see the [routing table](../mod.rs)). A contract's definition is asked in LSE's fill of its series, before them, over the span of what the catalog lacks of them. Once the catalog holds it, Nautilus answers later requests from it and Databento is not asked.

Set `DATABENTO_API_KEY` in the environment or `.env`. The key, and each dataset's end, are read whenever a `GLBX`, `XNAS` or `OPRA` series lacks something.

## Definition window

Before starting the node, the fill reads the available end of each dataset it asks. A dataset lags real time and Databento refuses a request past its end, so a definition window that reaches past it, as a fill ending today does, is asked up to the end instead.

That window holds at least the last whole UTC day. Databento's historical API gives a snapshot of every definition active at each UTC midnight, Monday to Friday, and a definition holds over its contract's life. A whole day is therefore guaranteed to carry every definition active in it ("Instrument definitions" in Databento's docs).

The series of that window are LSE's, whose tail LSE's client answers unwritten until LSE has loaded it. The same dataset-end rule applies to LSE's `GLBX` fills (see [LSE](../lse/README.md)).

## Instrument IDs

Backtest and live IDs must be chosen deliberately: Databento's default venue differs from IB's (see [instrument identity](../../catalog/README.md#instrument-identity)).

- **Futures.** A dated contract is stored under its own ID, in Nautilus' two-digit year (`GCZ26.GLBX`). A rolled root fills its dated contracts over their slices, not the root itself. LSE refuses a Databento continuous symbol (`GC.v.0.GLBX`), naming it; read the root (`GC.GLBX`) through the [roll calendar](../../rolls/README.md) (see [LSE](../lse/README.md)).
- **Stocks.** A stock is stored under its ticker under `XNAS` (`NVDA.XNAS`), the venue of the `XNAS.ITCH` publisher. A share class follows a space (`BRK B.XNAS`), as Nautilus' client writes Databento's `BRK.B` by default (`share_class_space`), because a dot separates symbol and venue. It is an `Equity` in round lots, Databento's `min_lot_size_round_lot`. Databento sends a stock's definition more than once a day, and Nautilus' Databento client answers with the last record of the window asked and fails a window holding none (`Instrument not found`).
- **OPRA options.** An option is stored under its padded OSI symbol under `OPRA` (`AAPL  261120C00355000.OPRA`), the venue of the `OPRA.PILLAR` publisher. Databento's record gives no multiplier, so Nautilus' decoder gives the definition a standard contract's 100 shares (`decode_option_multiplier`), and a cent tick, the record giving none either. The underlying is the root Databento's record names: `SPXW` for weeklies, `SPX` for monthlies.
- **GLBX options.** An option is stored under the ID Nautilus' decoder writes: its future's code in the two-digit year, then its right and strike (`OGF27 P3500.GLBX`, raw symbol `OGF7 P3500`). The underlying is the dated future it exercises into (`GCG27`), and the multiplier is Databento's `unit_of_measure_qty`; the decoder skips a GLBX option that defines none.

## Option definitions

An option series' products are defined before the node runs (`DatabentoHistory::write_option_definitions`). Nautilus' Databento client cannot answer an instrument request of a parent symbol with its contracts: `request_instrument` keeps only the instrument whose ID is the one asked (nautilus_trader's `crates/adapters/databento/src/data.rs`, `requested_instrument`), and `request_instruments` asks every symbol of the dataset. So the fill loads them as Nautilus' Databento guide loads history ("Loading DBN data"): Databento's client writes each answer into a DBN file, and Nautilus' `DatabentoDataLoader` decodes it.

Each product is asked by its parent symbol (`OG.OPT` of `GLBX.MDP3`, `SPXW.OPT` of `OPRA.PILLAR`), a UTC day at a time, from the last weekday before the window on which Databento defines contracts (`definitions_from`) to the end of the window's last day, within the dataset's end. Nautilus decodes each contract of the answer under its own ID (`OG3Z26 C3700.GLBX`).

The catalog gets each option contract's first definition in that span, with user-defined spreads left out, unless it already holds one as early. An earlier definition is written beside the stored ones, because Nautilus' catalog keys a contract's definitions by `ts_init` and the set counts the contract from its earliest ([option series](../../option_series/README.md#replay)). The node fill then answers each contract's definition from the catalog.

### Relisted contracts

CME can end a listing early and list its symbol again as a new instrument with other terms: in February 2025 it listed 234 `OGF27` strikes on `GCM7`, ended them the next day by moving their expiration to that day, and relisted them on `GCG7` days later. Databento sends the end as a definition expiring before it was sent, and its snapshots repeat it. Nautilus names both listings by their raw symbol, so they are one contract (`OGF27 C2725.GLBX`).

The fill reads each contract's definitions in order of time (`Listings`) and keeps the first definition of its latest listing:

- A definition expiring before it was sent ends the contract's listing and is not written.
- A definition with other terms after the end is the relisting, which replaces the ended listing. One with other terms while the listing is not ended changes nothing, with a warning.
- A fill whose span ends before the end keeps the listing, as it was then defined. A later fill finding it ended and relisted fails, naming the contract: Nautilus' catalog cannot delete a definition, so remove the contract's directory under `option_contract/` and fill again.
- A stored relisting stays when a fill of earlier days reads the ended listing.

### Session-day lookback

A contract counts from the first refresh at or after its definition, midnight UTC ([option series](../../option_series/README.md#the-set)). Databento defines every listed contract each day its venue holds a session: `GLBX.MDP3` in its snapshot at midnight UTC and `OPRA.PILLAR` as OPRA's session opens.

The window's own days would define a contract listed before the window too late: on OPRA always, on GLBX from a start past midnight, and on both from a weekend or a holiday. So the fill asks the weekday before the window too, and each earlier weekday while no product of the venue gets a definition. A contract defined there counts from the window's start.

- A session day is told by its definitions alone, with no holiday calendar.
- A venue's products are judged together, since one product may have nothing listed on a session's day.
- The lookback is at most `WEEKDAYS_BEFORE` weekdays, a week, longer than the four weekdays US exchanges once stayed closed in a row. With no definition on any of them, no product of the venue had a contract listed that the window could miss. The fill goes on to the window's days, and the set holds none until one is defined.

### Definition files

Each product's answer for a day is kept in `databento/<dataset>/<parent symbol>/<date>.definition.dbn.zst` under the catalog's directory (`DefinitionFiles`), as Nautilus' tutorials keep a downloaded DBN file and read it again. The files are the record of the days asked, so a refill asks only the days it has no file of.

- A day's file is read on every fill whose span holds the day, and asked of Databento only when absent. Delete it to ask the day again.
- A day Databento defines nothing on, such as a Saturday, is kept as a file with no record, so it is not asked again.
- A day the dataset ends within is not asked, so it has no file and is asked once complete. A contract first defined in it counts from the next midnight's refresh anyway, whose definitions define it again.
- A download is written beside its file and renamed once complete, so an interrupted fill leaves no file to read as asked.
- A fill reads its days' files twice: first to choose each contract's definition, holding each contract's terms and times alone, then to write the chosen definitions in batches. It asks the catalog for the stored definitions of the contracts it read alone, a few thousand at a time, so its memory grows with the contracts of its span, about a hundred bytes each.
- A download Databento's server refuses (5xx), such as its gateway's timeout (504), or that times out or finds no connection, is asked again a few times with backoff, through Nautilus' `RetryManager`. Any other refusal fails the fill, naming the day.

## Tests

Offline tests of a definition's window within the dataset's end and of the requests Databento takes are in `src/venues/databento`, with the captured definitions in its `test_data/`. The `GLBX`, `XNAS` and `OPRA` fills against mock Databento and LSE peers are in `src/venues/lse`, the option series' tests in `src/option_series`, and the drift tests of IB's definitions against Databento's in `src/venues/ib`.

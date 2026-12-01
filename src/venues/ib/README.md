# Interactive Brokers

IB serves every venue without a row of its own in the [routing table](../mod.rs): its definitions, history and live data, and it is the venue's broker.

It also trades the instruments of GLBX, XNAS (on IB's `NASDAQ`, as Nautilus' IB adapter maps the venue) and OPRA. Its clients load those a live run reads and give their definitions live, while their definitions in the catalog are [Databento](../databento/README.md)'s and their history and live data [LSE](../lse/README.md)'s.

On the live node IB's data client is routed the venues whose live data is IB's, and its execution client takes every order no other broker's takes. Helix does not make IB's data client the default route (see [live](../../live/README.md#startup-and-routing)).

See [catalog](../../catalog/README.md) for shared fill semantics and [live](../../live/README.md) for node startup, routing, Redis and recovery.

## History

IB's history serves what Nautilus' IB clients request of it, which fill-catalog fills through the direct writer and a live warmup requests ([`serves`](mod.rs)):

- IB's own (`EXTERNAL`) time bars of a size IB has, but not a month, which Nautilus' IB history client reads no bars of. They are priced LAST, BID, ASK or MID.
- An instrument's quotes, as IB's historical BID_ASK ticks, and its trades, as IB's TRADES ticks.

A series it does not serve fails a fill before anything connects and gets no warmup. Not served:

- Any other price, because Nautilus' IB clients ask TRADES for it, and any book, because they request none.
- LAST bars of an instrument without TRADES, including IDEALPRO forex and spot metals. An IDEALPRO pair such as `EUR/USD.IDEALPRO` is filled as its BID and ASK bars, which carry no volume (IB gives none, and Nautilus' IB client stores zero), or as its quotes.
- The trades of any instrument Nautilus' IB client defines as a currency pair: IDEALPRO's forex and PAXOS's and ZEROHASH's crypto. Its `request_trades` logs an error and answers nothing, which would leave a warmup asking for them unfinished, so `serves` refuses them by venue, before any definition is known.

A fill runs on the Docker paper gateway even for a live account (see [account and gateway](#account-and-gateway)).

Temporary: IB's data client answers without a `DataResponseEnvelope`, so Nautilus writes none of IB's answers back, and `IbHistory::fill` fetches and writes them itself. Once nautilus_trader#5472 is fixed, IB fills through the node as LSE and IC do, and `fill`, `data` and the walk back go: helix-trader#4.

### Bars

- The history client walks backwards from the end with overlapping explicit-duration requests, each one IB answers within the request timeout. A request by start over the whole range, which Nautilus' IB client sends as one request between its bounds (nautilus_trader#5621), can exceed the 60 s timeout: a year of minute bars is the measured case (see `walk_back` in [`mod.rs`](mod.rs)).
- Each request uses the longest duration IB's step-size table admits for the bars' size (`request_duration`, with the reason a day of minute bars is asked in seconds).
- Bars of 30 seconds or less are paced hard by IB and by nothing in Nautilus' clients, so the writer holds each request until IB takes it (the rules are in the doc of `SmallBarPacing` in [`mod.rs`](mod.rs)).
- IB holds no bars of 30 seconds or less older than six months. A fill asking IB for them earlier fails naming that, before IB connects, rather than storing its older windows empty.
- The writer asks a series from its slice's start, or, once the catalog stores some of it, from 1 ns after their stored end, whatever the start (`catalog::resumed`). The check reads the same, so a fill run again over a window whose bars are stored is refused only if it would ask IB for older ones. A warmup reaching earlier gets nothing there.
- The requested end must be at least one minute before now, checked before starting the gateway. IB can return an in-progress bar, which would otherwise be stored and skipped on resume.
- IB gives bar opens, and the adapter stamps minute bars at their close (`ts_event` and `ts_init`). Full-session data is used for consistency with live; partial session bars can still have misleading close timestamps at coarser cadences.

### Ticks

Quotes and trades are IB's historical ticks. The writer pages them back from the end of each window to its start itself (`page_back`), each page asked as Nautilus' IB clients ask it, 1,000 ticks a request, a trading session at most, and made into ticks by Nautilus' parsers.

IB reads a request's end to the second and leaves out that second's ticks, and a full page comes with its earliest second cut short. The paging rules that follow from this are the doc of `page_back` in [`mod.rs`](mod.rs).

Nautilus' `request_ticks` is not used. It skips the error of a page, so the page reads as short or empty and an empty page ends the paging. It ends the paging at a second holding a full page, which the writer would store as the whole window. It also loses the rest of each full page's cut second.

The fill fails instead, naming the instrument, the window and IB's error, when:

- IB refuses a request.
- A page is not answered whole within the request timeout.
- A page ends with an error, ibapi's notice of frames it dropped among them.
- A second holds a full page, which IB cannot page past.

An empty page with no error ends the paging, IB holding nothing earlier.

IB keeps three years of ticks and stamps them to the second, so a long fill of a liquid instrument takes many requests. IB states no pacing for historical ticks (TWS API, "Historical Data Limitations" and "Historical Time & Sales"), so tick requests are not paced. If IB paces them all the same, its error fails the fill.

### Futures

Expired futures are resolved using explicit contracts with `includeExpired`. Availability is limited and varies, so verify depth for the instrument. IB can return flat zero-volume bars after expiry.

IB's continuous future is not a substitute for per-contract history: its roll and adjustment differ and it is not directly tradable.

## Instrument IDs

IB's simplified IDs use the contract exchange as venue. Configure MIC mappings explicitly when matching another source, because automatic exchange-to-MIC conversion can be nondeterministic where an exchange has multiple MICs. See [instrument identity](../../catalog/README.md#instrument-identity).

## Account and gateway

Set a bare account ID with `--account` or `NAUTILUS_IB_ACCOUNT_ID`. A paper ID beginning with `D` selects the paper gateway, and another selects live. Set `TWS_USERNAME` and `TWS_PASSWORD` in the environment or `.env`. Live login requires IBKR Mobile 2FA approval within the startup timeout.

`live` starts or reuses the Dockerized gateway; it does not use a manually started gateway or TWS. Pull the image first:

```sh
docker pull ghcr.io/gnzsnz/ib-gateway:stable
```

History always uses the paper gateway, even for a live account. The exchange's Level 1 real-time subscription with Market Data API access must be shared with the paper account, even for historical requests. The fill uses a separate client ID so it can run alongside a live node.

The gateway's constraints:

- The paper and live containers use ports 4002 and 4001 respectively and remain running for reuse.
- A gateway login takes over an existing session of the same IB user. Close any manual gateway occupying the port.
- Concurrent commands share the container, each waiting for its login. The adapter replaces a container it finds created and not yet started, which can fail the command starting it at that moment: start the second command once the first's container is running.
- Distinct processes need distinct client IDs.
- The gateway API is not read-only, because even its initial execution connection requires write access.
- After a gateway restart, periodic checks run but the node does not repeat full startup reconciliation.

## Trading and warmup

### Orders

IB is netting. Its execution adapter denies reduce-only and post-only orders, so a trade on an instrument IB trades, GLBX's, XNAS's and OPRA's included, sends its bracket's exits neither reduce-only nor post-only and its time close not reduce-only, in a backtest as live (`strategy::orders`).

### Equity

A trade on IB is sized on the equity IB reports: the account's balance totals alone, not Nautilus' `Portfolio::equity` (`venues::equity_source`).

IB reports its account summary in the account's base currency alone, and Nautilus' IB adapter takes its `NetLiquidation`, the account's cash and the value of its positions, as the balance's total (`execution/account.rs`, `AccountSummaryBalance`). So the total holds the open positions' P&L. `Portfolio::equity` adds a reported margin account's open P&L to its balance totals, as Nautilus documents it, so on IB it counts that P&L twice. A trade sent while another position is open on the account would be sized on it twice, in any currency.

Nautilus will not change this: nautilus_trader#3565 and #5634 were closed as not planned, a reported account's equity allowed to differ from the venue's. `equity_source` says which brokers read `Portfolio::equity` instead.

A backtest's simulated IB account is Nautilus' own, its balance calculated from its fills with no open P&L in it (`Account::calculated_account_state`). It is read from `Portfolio::equity`, which comes to what IB's net liquidation would be.

The gated tests `ib_gateway::ib_reports_its_account_summary_in_the_accounts_base_currency_alone` and `ib_gateway::net_liquidation_moves_with_an_open_positions_pnl` pin the two facts this rests on.

### Bracket exits

IB links a bracket's two exits itself, so it acts on a fill of one whether the node is up or not. Nautilus' IB adapter sends an order list's exits with their parent's id and in no OCA group of its own, and IB puts an API bracket's children in an OCA group named after the entry's permId, type 3, reduce without block. The exits therefore carry Nautilus' tags alone, and helix sets no OCA group.

- On a paper account IB cancelled the stop loss as the take profit filled, leaving the position flat. A stop loss filling first was not observed, the market never reaching it.
- A group of helix's own, of type 2, behaved the same, IB replacing its name with the entry's permId.
- A partial fill of one exit reduces the other by it in either type.
- Block, which type 3 lacks, routes one order of a group at a time against two filling at once. A bracket's exits, on either side of the market, meet two fills at once only in a move through both within IB's cancel, and such a second fill opens a position the other way (see below).

IB cancels the rest of an OCA group when the client cancels one of its orders (IBKR's glossary, "One-Cancels-All (OCA) Order"). So the time close's own cancel of the other exit can find it cancelled already, which IB refuses (161 or 10148) and the adapter reports as a cancel rejected. That is a warning: the exit is cancelled either way.

These exits lose the reduce-only guarantee, as Nautilus' IB guide warns:

- IB cancels no exit when another order closes the position, so an exit filling after that opens a position the other way, which no trade's exits or time close end.
- The time close cancels the trade's exits and closes its position without waiting for the cancels, so an exit filling before its cancel lands leaves such a position, opened by the close or the exit, whichever fills second.
- On the netting account, when trades overlap, a trade's time close or an entry on the other side also closes the other trades' position, whose exits stay working, each bracket's group its own.

### Warmup

- Live bars use full-session IB minute TRADES bars, matching history. An IDEALPRO pair of `[trade] conversions` is read as its 1-minute BID and ASK bars, the first form of a pair IB serves (`venues::rate_series`); see [live](../../live/README.md#fx-conversions) for its warmup and subscription.
- A warmup requests an IB instrument's quotes and trades of its requirements too, a traded instrument's quotes no feature reads among them. Over a long warmup of a liquid instrument those take IB many requests of 1,000 ticks.
- Market orders can be priced from cached LAST bars. MID bars alone do not supply that price.
- Warmup ends at the request time, excluding the partial minute, and the live subscription starts there. The data client does not write its historical answer back to the catalog.
- Warmup asks in windows under a day, for the reason the history walks back (see [bars](#bars)). IB's client asks each window as one request between its bounds (nautilus_trader#5621), which goes to IB in seconds, where a day's window would go as `3 D`, IB counting days in sessions, three fetched to keep one day's bars. It holds every bar of IB's history over them.
- IB's client reports a failed history request as an answer with what it got, so a window failing leaves a gap in the warmup with no failure.

## Live data

IB's live data streams what Nautilus' IB data client subscribes to ([`ib::streams`](live.rs), checked by `venues::streams`). A live start checks every series the run subscribes to against it before anything connects, and refuses one it does not stream, naming it and why (see [live](../../live/README.md#startup-and-routing)). By series kind:

- Quotes of an instrument (`subscribe_quotes`).
- Trades (`subscribe_trades`), except those of a currency pair, IDEALPRO's forex and PAXOS's and ZEROHASH's crypto. The client logs those as unsupported and streams none.
- IB's own (`EXTERNAL`) time bars (`subscribe_bars`) of every size IB has but 1 second, priced LAST, BID, ASK or MID, as [history](#history) serves them. IB keeps bars up to date only at 5 seconds or more (TWS API, "Historical Bar Data"), so 1-second bars, which history serves, are not streamed. An IDEALPRO pair's LAST bars are not streamed either, IB having no TRADES of them, while a crypto pair's come from IB's AGGTRADES.
- Book deltas (`subscribe_book_deltas`), which a run subscribes to in IB's format (`venues::book_format`, [`ib::BOOK`](live.rs)): L2_MBP deltas, the rows of IB's market depth. The doc of `BOOK` lists the caveats of the rows. An L3_MBO subscription streams nothing.

IB sends market depth only to an account with Level II (market depth) permissions for the instrument's exchange, which no run has confirmed yet.

IB's history serves no book, so a warmup requests none and a backtest replays the book live runs recorded. The client subscribes to no book depth, Nautilus' default logging the subscription as not implemented, so a run reading an IB instrument's depth is refused.

## Option series

A live run's option series take their definitions from IB's data client, the live definitions source of GLBX's and OPRA's rows (see [option series](../../option_series/README.md#live)), so the run needs the IB account.

### Request

The strategy asks for the underlying's option chain through Nautilus' `request_instruments` with `ib_contracts` and `build_options_chain` ([`ib::option_definitions`](live.rs)). It asks at its start and 15 minutes before each refresh, with `force_instrument_update`, so the data engine asks the client rather than the catalog.

- A futures root is IB's continuous future on its product's exchange, and the adapter loads its chain on every dated future of the root. Products and exchanges are in `GLBX_EXCHANGES` ([`live.rs`](live.rs)); a GLBX product helix knows no IB exchange of fails the start, naming it, before anything connects.
- A dated future is that future, and an `OPRA` underlying is a stock on SMART.
- The adapter answers an options chain with its options alone, though it loads the futures they sit on (`load_contract_spec` lists a chain's futures only for `build_futures_chain`), and the series reads those futures too, which LSE's client prices at their definitions. So a root's request asks a second contract, the continuous future with `build_futures_chain` and no expiry bound. Its answer defines every future of the root, expired ones among them, before any is warmed or subscribed. A dated future's answer holds that future with its options.

### Chain window

The chain first covers 35 days for each expiry the set reads and one more, so the next expiry is listed by the time the front one ends. An answer listing fewer, as for a product expiring less often than monthly, is asked again over twice the window, up to 366 days (`option_series::Rotator::answered`, [`rotator.rs`](../../option_series/rotator.rs)).

- Each request loads every option of the underlying in its window, whatever its product. A series whose products are all unlisted now, a weekly alone between its listings, loads a year of the underlying's options, four requests in turn, before its start is refused.
- Each answer holds every option of the underlying's symbol the client has loaded. The adapter asks IB anew for each expiry and adds the strikes listed since (`fetch_option_chain_by_range`).
- IB stamps each contract when it loads it, so the series counts it from the refresh it was first listed at.

### Venue mapping

IB's adapter names a chain's contracts after their exchange (COMEX, SMART), so the data client's config maps the underlying's IB symbol to the series' venue (`symbol_to_mic_venue`, [`ib::option_venues`](live.rs)). The contracts, the root's futures and the underlying stock come under GLBX and OPRA in the forms Databento's decoder writes, `OGF27 C3700.GLBX` on `GCG27.GLBX` and `AAPL  261218C00355000.OPRA` on `AAPL`.

The adapter takes the venue of the first mapped symbol an instrument's symbol starts with, in no set order (`symbol_mic_venue`), for every instrument the data client loads. So a run is refused before anything connects, naming both, when:

- Two series' IB symbols start alike on different venues (`GC.GLBX` beside `G.OPRA` or `GCI.OPRA`).
- An IB instrument the run trades or reads starts with a series' symbol on another venue (the stock `GCI.NYSE` beside `GC.GLBX`'s options).

Where IB's definitions differ from Databento's, an OPRA option's expiry and an index's options, see [option series](../../option_series/README.md#live).

## Tests

Offline tests are in `src/venues/ib`, including drift tests of IB's definitions against Databento's and LSE's captured fixtures (`test_data/`, `../databento/test_data/`, `crates/lse/test_data/`).

IB end-to-end tests in `tests/live/` require `NAUTILUS_IB_RUN=1` in the shell and a paper `NAUTILUS_IB_ACCOUNT_ID`, and they start or reuse the Docker paper gateway. Run live-node tests in separate processes (see [live](../../live/README.md#tests)).

`ib_restart` and `ib_gateway::net_liquidation_moves_with_an_open_positions_pnl` also require `NAUTILUS_IB_LIVE_ORDERS=1` and place paper-account orders. Ensure the account and market are suitable and check the account afterwards. The header of each test file in `tests/live/` lists what the test needs, such as the account holding no position.

```sh
NAUTILUS_IB_RUN=1 cargo test --test live ib_gateway::
NAUTILUS_IB_RUN=1 NAUTILUS_IB_LIVE_ORDERS=1 cargo test --test live ib_gateway::net_liquidation -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_minute_bars:: -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_warmup_days:: -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_quote_fill:: -- --nocapture
NAUTILUS_IB_RUN=1 cargo test --test live ib_pair_warmup:: -- --nocapture
NAUTILUS_IB_RUN=1 NAUTILUS_IB_LIVE_ORDERS=1 cargo test --test live ib_restart:: -- --test-threads=1
```

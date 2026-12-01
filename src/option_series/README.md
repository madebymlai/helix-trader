# Option series

An option series is an option underlying's contracts of the products a strategy names, at its nearest expiries. A config names one in `[data].series` (`OptionSeries`; an example is [model_option_flow.toml](../../config/model_option_flow.toml)). The set rule turns it into the contracts read at each moment, and the rotator tells the strategy as the set changes.

Nothing here names a venue. The form of a contract's name is a fact of its venue's routing row ([venues](../venues/mod.rs), `OPTION_ROWS`).

## The entry

`option_underlying` stands in place of `instrument_id`, so the name is read as the underlying's options, never as its own series. Two kinds of name are read:

- A futures root of the roll calendar (`GC.GLBX`): its options sit on its dated contracts.
- Any other underlying (`SPX.OPRA`): its options sit on it.

An option's underlying is the one its definition names, as Nautilus' Databento decoder writes it, and Databento's OPRA record names a root's own. SPXW's options are on `SPXW.OPRA`, so SPX's monthlies and SPXW's weeklies are two series, and naming SPXW on `SPX.OPRA` is refused as a product on another underlying ([tests.rs](tests.rs) decodes both from captured definitions).

The config is refused as the TOML is read when the entry has no product or a product twice, a missing or zero `expiries`, or a key a series of options does not take (`OptionSeries`). It is refused at validation, under `data.series[i]`, when its venue's row serves no options or its data kind is not trades. GLBX and OPRA serve options' trades alone, so the data kind of an option series is trades. A source serving more opens it by its row alone; see [LSE](../venues/lse/README.md) for what it serves of options.

Products are listed, never discovered: Databento's parent symbology names one product's options (`OG.OPT`) and has no query of every product on an underlying. A contract's product is read from its id as its venue names it. On GLBX it is the product code before the month code and the two year digits (`OG1F27 C3700` is OG1's). On OPRA it is the root in OCC's first six characters (`SPXW  261218C06000000` is SPXW's).

## The set

The set at a time is every call and put, at every strike, of the listed products in the nearest `expiries` after that time (`set_at`). Three rules fix which contracts those are:

- Option series expiring at one instant count as one expiry, whichever products and underlyings they are of, so two expiries are the two nearest instants. With fewer expiries known than asked, the set holds them all.
- A contract counts from the first refresh at or after its earliest definition's `ts_init`. The refresh is midnight UTC (`REFRESH`), the start of a dataset's day and of an LSE export's, so a strike listed mid-life joins at the next midnight. A backtest counts it so as live does, and never reads a contract earlier than a live run would.
- A contract is the series' if its underlying, on its venue, is the named one or, for a root, any dated contract of it (`rolls::dated_root_of`, which owns the symbology rule). The match is every futures month code, never the calendar's traded months: OG's September and October options exercise into October's future, `GCV`, which GC never rolls through.

The contracts are those of Nautilus' cache, by venue and underlying (`Cache::instruments`), filtered by expiry.

## Underlyings

A series on a futures root also reads, in its data kind, the dated futures its members sit on (`OptionSeries::future_of`, `OptionSet::underlyings`): `GCV26` for OG's September and October options, `GCG27` for its January ones. Nautilus' `GreeksCalculator` values an option from its underlying's price in the cache, its mid, else its last trade (`Cache::price`, `PriceType::Mid` then `Last`, at Nautilus' pinned rev). The futures' trades put that price there whichever future a member sits on, which the root's front contract, a month the calendar trades, is not always.

The futures' trades reach the cache, never a feature: a feature on an option series gets its members' trades alone.

A series on any other underlying (`SPX.OPRA`, `SPXW.OPRA`) reads no underlying. OPRA's records name an index or a stock root as an option's underlying, which no source here defines or streams as an instrument. A feature that needs the underlying's price uses a series of its own.

## Rotation

The `Rotator` is the roller's counterpart ([rolls](../rolls/README.md)). At the strategy's start it returns each series' set. It then alerts 1 ns before each change, an expiry or a refresh adding a strike, and returns the sets then. The alert is early because the backtest engine delivers a time's data before its alerts.

The model handle hands each rotation to its subscriptions and to its features (`FeatureSet::rotate`). The subscriptions subscribe the joining contracts and futures in the series' data kind and drop the leaving ones, keeping a contract another series or a tick series still reads. A root's roll keeps its pre contract subscribed while an option series reads it (`Rotator::reads`, `Subscriptions::roll`).

A feature or event filter on an option series needs a reset hook (`OptionSetHandler`) and is refused at build without one. The hook's contract is in [model strategies](../model/README.md#features-and-data).

A trade carries the aggressor side its source gives, the same in a backtest as live. A feature signs trades with no side, LSE's US options', by the tick rule (`model::features::TickRule`, see the model README).

The series reads its members' trades through the plain subscription API. Nautilus' option chain carries quotes and greeks alone.

## Replay

A backtest and a dataset run read the series' definitions from the catalog. Before the node is built they refuse, naming the entry, a product with no definition on the venue and a product whose options are on another underlying.

Each contract's trades replay over the slices it is in the set over the window (`slices`), and the futures its members sit on replay over their slices merged (`DataRequirements::option_slices`). Each slice ends 1 ns before the change it leaves at. Each contract is registered in the cache as the run starts, at the `ts_init` its definition is stored with. A slice with no trades stored is warned of, as for any series.

A contract stored with several definitions counts from its earliest, whichever order the fills stored them in (`OptionSeries::defined`). Nautilus registers a contract's definitions in `ts_init` order and keeps the first of those alike but for their times (`BacktestEngine::add_instrument`), so the replay and the strategy's set agree. It fails the run on definitions of one contract that differ in more than their times (`already registered with a different definition`).

## Fill

`fill-catalog` fills a series in two steps (`venues::fill_history`):

1. It writes each product's definitions first, from the definitions source of the venue's row, Databento's, so a contract listed before the window counts from its start and from its earliest definition whatever order windows are filled in. [Databento](../venues/databento/README.md) holds how the days are asked.
2. It computes the set over the window from the catalog's definitions, as a backtest does (`DataRequirements::option_slices`). It then fills each contract's data kind over the slices it is in the set alone, and each future the members sit on over their slices, contract by contract through the node fill, from LSE for GLBX and OPRA. A contract's definition is answered from the catalog and a future's is asked of its row's definitions source like any future's.

A product with no definition, or on another underlying, fails the fill naming it before the node runs. Resume, quota stops and the uncovered tail are as for any series ([catalog](../catalog/README.md#fill-paths)), with three costs particular to options:

- Nautilus records an answer of no rows as coverage only beside a stored file of the series (`ParquetDataCatalog::record_empty_coverage`), so a contract that never traded in the window is asked again on every run.
- A member LSE lists no listing of, as LSE lists only some of the exchange's strikes, stays in the set with no trades. The LSE client answers its requests with none and warns once a fill naming it, and the fill goes on. A backtest warns of its slice with no trades stored, and a live run streams nothing of it and warns so once.
- LSE answers a day before its option history as one with no trades ([the adapter](../../crates/lse/README.md#exports) says how), so the fill cannot tell the two apart and records no rows, and the contract is asked again every run.

## Live

A live run reads a series as a backtest does, but for where its definitions come from. They come from the client the venue's row names (`venues::option_definitions`), IB's for GLBX and OPRA. [IB](../venues/ib/README.md#option-series) holds how the chain is asked.

A model strategy asks for the definitions at its start (`Rotator::live`, `Rotator::request`) and starts the rest once the client answers (`ModelHandle::on_data_response`):

- The rotator's first sets.
- The warmup, which requests each member's and each future's history over the warmup window, catalog first.
- The subscriptions of their trades on the venue's live data client, LSE's: a GLBX member on LSE's CME stream at Level 1, an OPRA member through its underlying's chain (see [LSE](../venues/lse/README.md)).

Decisions wait for it, as for any warmup.

### Start failures

That start goes on after the strategy's `on_start` returned, whose error Nautilus would only log. Its failure therefore shuts the node down with its reason (`shutdown_system`). The causes are:

- A failed answer.
- A product whose contracts in the answer are on another underlying, as a backtest refuses one.
- A series of whose products the answer holds no contract at all, which would read nothing.
- A set the live data cannot stream at once, its members and the futures they sit on together with the run's other series of the venue, past the contracts the live data source holds (`venues::StreamLimits`, LSE's CME Group plan at Level 1). It fails at the start, as the set grows at an expiry or a refresh, or at a root's roll that keeps the pre contract it reads.
- An index: IB loads a stock's chain alone (`venues::ib::option_definitions`), so a live series on an index lists no contract and fails its start.

A product with no contract in the answer while others have some is logged and passed over, its contracts joining once listed. A weekly is listed only some weeks, as OG4 after a month's fourth Friday until the next month's is listed. A backtest instead refuses a product with no definition over its whole window (`OptionSeries::unlisted`, `OptionSeries::defined`).

### Counting from the listing

IB's client stamps a contract when it loads it, not when the exchange listed it. A live contract therefore counts from the refresh it was first listed at: for the start's answer, the latest refresh, and for later ones, the first refresh after the rotator finds it.

The rotator asks for the definitions again `DEFINITIONS_LEAD` (15 minutes) before each refresh and lists the answer's new strikes at it, as a backtest counts a strike defined that day from the next refresh. A failed answer is logged, and its strikes join at a later refresh.

An answer must list, within its window, the expiries the set reads and the next, which joins as the front one ends, so the live set is a backtest's at the start and at each expiry. An answer listing fewer, as a product expiring less often than monthly does within the first window, is asked again over twice the window, up to a year. Past that the set reads the expiries listed and logs it.

Two differences from a backtest remain, both of the listing's time IB does not give. They touch only strikes listed that day, read for less than a day:

- At a start, a strike listed since the latest refresh counts from it, where a backtest counts it from the next.
- A strike the client lists within the lead or after the refresh joins a refresh later.

### IB and Databento agree on a contract

What IB's adapter writes and Databento's decoder writes must agree on a contract's id, strike, right, expiry, underlying and multiplier, as a live set and a backtest's are of one contract (`drift_ib_and_databento_define_an_option_alike`, on captured definitions). At Nautilus' pinned rev they agree on a GLBX option and, but for the expiry, on an OPRA stock option. IB's adapter takes an OPRA stock option's expiry from the session's close, 21:15 UTC for AAPL's, where Databento gives the last trade's, 21:00. A live set therefore rotates an OPRA expiry 15 minutes after a backtest's, though no trade falls between them. An OPRA index's options do not line up at all: IB writes SPXW's on `^SPX`, where Databento writes them on `SPXW` (`an_opra_root_s_options_are_on_the_underlying_nautilus_gives_them`), as [IB](../venues/ib/README.md#option-series) also states.

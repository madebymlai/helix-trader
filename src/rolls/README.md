# Futures rolls

The calendar maps futures roots to dated contracts. Nautilus' data sources and venues use dated contracts, and its continuous bars take a caller-supplied transition table.

## Roots

A root is an instrument listed in [calendar.toml](calendar.toml). Every other instrument, including a dated contract or a vendor's continuous symbol, is plain and maps to itself.

No source serves a vendor's continuous symbol (`GC.v.0.GLBX`): LSE serves dated contracts alone and refuses it ([Databento](../venues/databento/README.md) says so too). Read the root, `GC.GLBX`, whose contracts the calendar rolls.

Whether a contract is one of a root's dated contracts, in any month the template fills, is a question of symbology apart from the roll (`dated_root_of`). An option series on `GC.GLBX` reads options on `GCV26`, a month GC never rolls through ([option series](../option_series/README.md#the-set)).

A custom series rolls by the same rule, its identifier taken as an instrument id. Under a root's id it is read on the contract standing for the root, its data type the contract's and the contract's id its identifier (`CustomSeries::at`). Any other identifier, one naming no instrument included, stands for itself.

## Transitions and slices

A transition table covers `[start, end]`:

- Its transitions are after start and at or before end. A roll exactly at start is already done.
- At a transition the post contract is in front.
- Catalog slices include both ends, and the pre slice ends one nanosecond before the transition.
- A contract declared both directly and through a root has its slices merged to avoid duplicate replay.

The table holds no roll prices. [Continuous bars](#continuous-bars) price the transitions.

## Roller and subscriptions

The strategy's `Roller` tells it when the contract standing for a root changes. It subscribes to nothing. [roller.rs](roller.rs) documents it. Live, it also requests the post contract when it sets an alert, while replay registers its contracts up front. A root read for custom series alone is rolled without loading its contracts, live too (`Roller::custom_roots`).

Two behaviors are not obvious:

- It alerts at the last nanosecond of the pre slice, because backtest data at a timestamp precedes timers at that timestamp: an alert at the transition would miss the first post-contract tick.
- The alert returns the transition it was armed for, which its name holds. An alert set after its time, at a live start just before a roll, fires at once at the clock's time, when the next roll from that time is already the following one.

The strategy hands the transition to its subscriptions (`strategy::subscriptions`). They subscribe a root's tick series and custom series on its front contract at the start and move them to the post contract at each roll, keeping a pre-contract subscription another series still reads, such as the contract declared beside its root.

The strategy must reset state such as indicators at a roll.

See [strategy authoring](../strategy/README.md) and [live operations](../live/README.md).

## Continuous bars

Bars use Nautilus' continuous-bar machinery, not the roller.

Root bars must be internal LAST bars built from trades, not composite bars. Live refuses them, because a future roll's prices are not known at subscription time.

Transitions are priced using the pre contract's last trade and the post contract's first trade in their respective slices, not simultaneous prices. The run fails if a transition lacks either trade, or if the span has no transition. In the latter case declare the dated contract instead.

Choose the adjustment deliberately. Backward spread and ratio modes anchor on the last contract, so earlier price levels incorporate later roll prices (lookahead). Forward modes anchor on the first and use past rolls.

Two edge cases of the bars, unverified against Nautilus:

- The post-contract trade stamped exactly at a transition reaches no bar, because the subscription-switch timer fires after data at that timestamp.
- A mid-bar roll leaves the pre-roll portion at its old adjustment.

## Calendar

`calendar.toml` is embedded at build time. Its header documents the fields, the contract template and the roll rule.

Business days mean weekdays, not exchange holidays. A holiday on the rule day or a counted day can shift the actual roll closer to the rule day than intended. The deterministic rule is not a guarantee of a volume-based roll.

To use or extend a product's schedule, check its exchange's calendar and liquidity first.

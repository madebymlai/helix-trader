# Futures rolls

The roll calendar maps futures roots to dated contracts. Nautilus data providers and brokers operate on dated contracts, while continuous bars consume a caller-supplied transition table.

## Roots

A root is any instrument listed in [`calendar.toml`](calendar.toml). All other instruments (including dated contracts and vendor continuous symbols) map to themselves.

- **No vendor continuous symbols**: Providers do not serve vendor continuous symbols such as `GC.v.0.GLBX` (LSE rejects them; see [Databento](../venues/databento/README.md)). Declare the calendar root (`GC.GLBX`) instead.
- **Symbology vs. roll schedule**: `dated_root_of` checks whether a dated contract belongs to a root across all month codes, independent of which months the roll calendar trades. For example, an option series on `GC.GLBX` can read options on `GCV26`, even though GC never rolls through October ([Option series](../option_series/README.md#contract-set)).
- **Custom series on a root**: If a custom series uses a root's instrument ID as its identifier, it rolls with the root: each slice reads under the active dated contract's ID (`CustomSeries::at`). Any other identifier stays fixed.

## Transitions and slices

A transition table covers `[start, end]`:

- Transitions occur strictly after `start` and at or before `end` (a roll exactly at `start` is already complete).
- At each transition timestamp, the post-roll contract is active.
- Catalog slices are inclusive at both ends, with each pre-roll slice ending 1 ns before the transition.
- If a contract is declared both directly and via a root, its slices merge to avoid duplicate replay.

The transition table stores schedule boundaries only; [Continuous bars](#continuous-bars) price the rolls.

## Roller and subscriptions

The strategy's `Roller` ([`roller.rs`](roller.rs)) emits contract transitions without managing subscriptions itself. In live mode it also pre-requests the upcoming post-roll contract when arming its roll alert; in backtests all contracts register up front. Roots used exclusively for custom series roll without loading futures contract definitions (`Roller::custom_roots`).

Two timing details to keep in mind:

- **Pre-transition alert**: The roller fires 1 ns before the transition because Nautilus backtests process data before timers at the same timestamp; alerting at the exact transition would miss the first post-roll tick.
- **Alert payload**: Each alert carries the transition it was armed for in its event name. If an alert is armed past its timestamp (such as starting live immediately before a roll), it fires immediately at the current clock time with that armed transition.

Forward each transition to `strategy::subscriptions`, which subscribes root ticks and custom series on the front contract at startup and switches them to the post-roll contract at each roll while keeping any pre-roll contract still required by another series. Strategies are responsible for resetting stateful indicators on each roll.

See [Strategy](../strategy/README.md) and [Live](../live/README.md) for integration details.

## Continuous bars

Continuous root bars use Nautilus' continuous-bar machinery rather than `Roller`:

- **Bar type**: Root bars must be internal `LAST` bars built from trades (never composite bars). Live mode rejects root continuous bars because future roll prices are unknown at subscription time.
- **Roll pricing**: Transitions are priced from the pre-roll contract's last trade and the post-roll contract's first trade in their respective slices (not simultaneous prints). The run fails if either trade is missing or if the window contains no roll transitions (use the dated contract directly in that case).
- **Adjustment mode**: Backward spread/ratio adjustments anchor on the final contract and introduce lookahead into earlier price levels; forward adjustments anchor on the first contract using only past rolls.

Two known Nautilus edge cases (unverified):

- A post-roll trade stamped at the exact transition timestamp misses the bar because the switch timer fires after data at that timestamp.
- A mid-bar roll leaves the pre-roll portion of that bar at the previous adjustment.

## Calendar

[`calendar.toml`](calendar.toml) is embedded at compile time; its file header documents the schema, contract template, and roll rules.

Business days count weekdays (Monday through Friday), not exchange holidays. An exchange holiday on or near a rule date can shift the real roll closer to expiration than intended, and deterministic calendar dates do not guarantee volume-peak rolls. Verify exchange calendars and liquidity before adding or modifying a product schedule.

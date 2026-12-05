//! Subscribes a strategy to bars, ticks and custom series through the plain Nautilus subscription
//! API, in live runs, backtests and dataset runs.
//!
//! A model strategy's `ModelHandle` builds and owns a `Subscriptions`. It starts it from
//! `on_start`, after the warmup's start (`strategy::warmup::Warmup::start`). It then hands it each
//! roll the roller returns (`rolls::Roller::on_time_event`).
//!
//! Every subscription carries the param `start_ns` (`subscription_params`):
//! - At the start, it is the time the warmup's start returns, where a live warmup's requests end.
//! - At a roll, it is the clock's time then.
//!
//! Without it, the data engine of a node with a catalog starts a subscription to quotes, trades,
//! external bars or custom data at the catalog's end, and IB sends every bar since as live. It
//! filters nothing from the live stream.
//!
//! Nautilus keeps one subscription per bar type and actor (`DataActorCore::subscribe_bars`). A bar
//! type given twice is therefore subscribed once, including the target's ATR bar type
//! (`TargetSetter::atr_bar_type`). Bars are subscribed per venue: Nautilus routes a list of bar
//! types to the client of their one venue. Bars on a futures root (`GC.GLBX`) in a backtest are
//! Nautilus' continuous bars (`rolls::ContinuousBars`). Each bar type gets one subscription, with
//! the root's `continuous_future_*` params, which Nautilus takes per bar type.
//!
//! Each tick series is subscribed on the contract standing for its instrument (`rolls::front`). At
//! a roll, the instrument's series move from the pre to the post contract. A series stays
//! subscribed on the pre contract if another series still reads it there (the contract itself,
//! read beside its root).
//!
//! A book is subscribed in the format its venue's live data streams (`venues::book_format`):
//! - Deltas use the format's book type and ask no depth, so each client streams the whole book it
//!   gives.
//! - Depth uses the format's levels, as snapshots of price levels (`L2_MBP`).
//!
//! A replay of the catalog's book reads neither the book type nor the levels of a subscription
//! that manages no book. A venue that streams no book (a cTrader broker's) has its deltas
//! subscribed as `L2_MBP`. A venue that streams no depth (IB) has its depth subscribed with no
//! levels. A live start refuses such a book (`venues::streams`), so only a replay subscribes to it.
//!
//! The contracts of an option series' set are subscribed in its data kind, from the strategy's
//! start, and moved at each rotation (`option_series::Rotator`): the joining contracts subscribed,
//! the leaving dropped, except a contract another series still reads.
//!
//! Custom data is subscribed by its data type, each custom series as it is read at the start
//! (`CustomSeries::at`). In a backtest or a dataset run, the subscription names no client, because
//! its engine has none of the series' source. Nautilus subscribes the message bus alone
//! (`DataActorCore::subscribe_data`), where the replay's rows arrive. On a live node
//! (`Subscriptions::live`):
//! - The subscription names the data client of the live data source in the row for its type
//!   (`venues::custom_data_client`). The node has that client whether or not an instrument of the
//!   run routes to it (`venues::live_clients`).
//! - Nautilus subscribes the message bus and sends that client a `SubscribeCustomData` of no
//!   venue. The data engine routes it by client id alone (`SubscribeCommand::validate_routing`
//!   passes a command of no instrument and no bar type; `DataEngine::get_client` has no
//!   fallback). Nautilus caches and publishes each point the client emits.
//! - A series of a type with no row, or a row with no live data source, names no client live
//!   either, and a live start refuses it (`venues::streams_custom`).
//!
//! A custom series on a root (`GC.GLBX`) is read on the contract standing for it, keyed by the
//! contract's id. It moves at each roll as the root's tick series do, except for a data type
//! another series still reads at the roll. Any other custom series, including a contract's
//! (`GCZ26.GLBX`), stands for itself. A strategy's `on_data` gets its rows but subscribes to none
//! itself.

use std::{collections::BTreeMap, fmt::Debug};

use jiff::{SignedDuration, Timestamp};
use nautilus_common::actor::{DataActor, DataActorNative};
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    data::{BarType, DataType, NautilusDataType},
    enums::BookType,
    identifiers::{ClientId, InstrumentId, Venue},
};
use serde_json::{Value, json};

use crate::{
    option_series::Rotation,
    rolls::{ContinuousBars, Transition, front},
    strategy::requirements::{CustomSeries, TickSeries},
    venues,
};

/// Subscriptions for a strategy's bar types, tick series and custom series (see the module).
///
/// It holds the series alone and works out the contracts from the time and the roll, so a
/// strategy that holds it calls it on a clone (`self.subscriptions.clone().start(self, now)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscriptions {
    bar_types: Vec<BarType>,
    continuous: ContinuousBars,
    ticks: Vec<TickSeries>,
    /// The custom series, each with the data client its subscription names. Only live names one.
    custom: Vec<(CustomSeries, Option<ClientId>)>,
}

impl Subscriptions {
    /// Creates the subscriptions for a backtest or a dataset run.
    ///
    /// No custom series names a client.
    #[must_use]
    pub fn new(bar_types: Vec<BarType>, ticks: Vec<TickSeries>, custom: Vec<CustomSeries>) -> Self {
        Self {
            bar_types,
            continuous: ContinuousBars::default(),
            ticks,
            custom: custom.into_iter().map(|series| (series, None)).collect(),
        }
    }

    /// Returns the subscriptions with the bar types on a root subscribed as continuous bars.
    ///
    /// `continuous` gives each root's params (`backtest::Backtest::continuous_bars`). Live refuses
    /// bars on a root.
    #[must_use]
    pub fn continuous(self, continuous: ContinuousBars) -> Self {
        Self { continuous, ..self }
    }

    /// Returns the subscriptions for a live node.
    ///
    /// Each custom series names its data client (see the module).
    #[must_use]
    pub fn live(self) -> Self {
        let custom = self
            .custom
            .into_iter()
            .map(|(series, _)| {
                let client = venues::custom_data_client(&series);
                (series, client)
            })
            .collect();
        Self { custom, ..self }
    }

    /// Subscribes `actor` to the bars, the tick series and the custom data, all from `now`.
    ///
    /// `now` is the time the warmup's start returns (`Warmup::start`). Each tick series is
    /// subscribed on the contract standing for its instrument at `now` (`rolls::front`). The custom
    /// data is the data read at `now`.
    pub fn start<A>(&self, actor: &mut A, now: Timestamp)
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let from = UnixNanos::from(now);
        self.subscribe_bars(actor, from);
        for instrument_id in self.instrument_ids() {
            self.subscribe(actor, instrument_id, front(instrument_id, now), from);
        }

        for (data_type, client) in self.custom_at(now, None) {
            actor.subscribe_data(data_type, client, Some(subscription_params(from, [])));
        }
    }

    /// Moves the series of each root that `roll` rolls from its pre to its post contract, from now.
    ///
    /// A series stays subscribed on the pre contract if another series still reads it there at the
    /// roll, an option series among them: `options` is what the option series read at the roll
    /// (`option_series::Rotator::reads`), the futures their members sit on among it. The roller
    /// returns `roll` (`rolls::Roller::on_time_event`), at the last nanosecond before it.
    pub fn roll<A>(
        &self,
        actor: &mut A,
        roll: &Transition,
        options: &[(NautilusDataType, InstrumentId)],
    ) where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let now = UnixNanos::from(actor.clock().utc_now());

        for instrument_id in self.instrument_ids() {
            if !rolled_by(instrument_id, roll) {
                continue;
            }
            self.unsubscribe(actor, instrument_id, roll, options);
            self.subscribe(actor, instrument_id, roll.post, now);
        }
        let read = self.custom_at(roll.time, None);
        let pre = roll.time - SignedDuration::from_nanos(1);
        for (data_type, client) in self.custom_at(pre, Some(roll)) {
            if !read.iter().any(|(of, _)| *of == data_type) {
                actor.unsubscribe_data(data_type, client, None);
            }
        }

        for (data_type, client) in self.custom_at(roll.time, Some(roll)) {
            actor.subscribe_data(data_type, client, Some(subscription_params(now, [])));
        }
    }

    /// Subscribes `actor` to the contracts `rotation` adds to its option series' sets, and drops
    /// those it removes, from now.
    ///
    /// A contract a tick series reads in the same kind (the contract itself, listed beside the
    /// series) keeps that subscription alone. The rotator returns `rotation`
    /// (`option_series::Rotator`): at the start, every member joins.
    pub fn rotate<A>(&self, actor: &mut A, rotation: &Rotation)
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let now = actor.clock().utc_now();
        let from = UnixNanos::from(now);
        let ticked = |data: &NautilusDataType, contract: InstrumentId| {
            self.ticks
                .iter()
                .any(|tick| tick.data == *data && front(tick.instrument_id, now) == contract)
        };

        for (data, contract) in rotation.left() {
            if !ticked(data, *contract) {
                unsubscribe_kind(actor, data, *contract);
            }
        }

        for (data, contract) in rotation.joined() {
            if !ticked(data, *contract) {
                subscribe_kind(actor, data, *contract, from);
            }
        }
    }

    /// Returns the data types of the custom series read at `time`, each once with its client.
    ///
    /// If `roll` is given, only the roots it rolls count. A data type that two series read, a
    /// contract's own and its root's, is subscribed once. It stays subscribed while either series
    /// still reads it. Both name one client.
    fn custom_at(
        &self,
        time: Timestamp,
        roll: Option<&Transition>,
    ) -> Vec<(DataType, Option<ClientId>)> {
        let mut read: Vec<(DataType, Option<ClientId>)> = Vec::new();

        for (series, client) in &self.custom {
            let kept = roll.is_none_or(|roll| series.root().is_some_and(|id| rolled_by(id, roll)));
            let data_type = series.at(time).data_type().clone();
            if kept && !read.iter().any(|(of, _)| *of == data_type) {
                read.push((data_type, *client));
            }
        }
        read
    }

    fn subscribe_bars<A>(&self, actor: &mut A, from: UnixNanos)
    where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let (continuous_bars, others): (Vec<BarType>, Vec<BarType>) = self
            .bar_types
            .iter()
            .partition(|bar_type| self.continuous.params(bar_type.instrument_id()).is_some());
        for bar_type in continuous_bars {
            let params = self.continuous.params(bar_type.instrument_id());
            actor.subscribe_bars(
                bar_type,
                None,
                Some(subscription_params(from, params.into_iter().flatten())),
            );
        }
        let mut by_venue: BTreeMap<Venue, Vec<BarType>> = BTreeMap::new();
        for bar_type in others {
            by_venue
                .entry(bar_type.instrument_id().venue)
                .or_default()
                .push(bar_type);
        }

        for venue_bar_types in by_venue.into_values() {
            actor.subscribe_bars(venue_bar_types, None, Some(subscription_params(from, [])));
        }
    }

    fn instrument_ids(&self) -> Vec<InstrumentId> {
        let mut ids: Vec<InstrumentId> = Vec::new();
        for tick in &self.ticks {
            if !ids.contains(&tick.instrument_id) {
                ids.push(tick.instrument_id);
            }
        }
        ids
    }

    fn data_of(&self, instrument_id: InstrumentId) -> impl Iterator<Item = &NautilusDataType> + '_ {
        self.ticks
            .iter()
            .filter(move |tick| tick.instrument_id == instrument_id)
            .map(|tick| &tick.data)
    }

    fn subscribe<A>(
        &self,
        actor: &mut A,
        instrument_id: InstrumentId,
        contract: InstrumentId,
        from: UnixNanos,
    ) where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        for data in self.data_of(instrument_id) {
            subscribe_kind(actor, data, contract, from);
        }
    }

    /// Unsubscribes the kinds of `instrument_id` from the pre contract of `roll`, except those an
    /// instrument or an option series (`options`) still reads there at the roll.
    fn unsubscribe<A>(
        &self,
        actor: &mut A,
        instrument_id: InstrumentId,
        roll: &Transition,
        options: &[(NautilusDataType, InstrumentId)],
    ) where
        A: DataActor + DataActorNative + Debug + 'static,
    {
        let contract = roll.pre;

        for data in self.data_of(instrument_id) {
            let still_read =
                self.ticks.iter().any(|tick| {
                    tick.data == *data && front(tick.instrument_id, roll.time) == contract
                }) || options.contains(&(data.clone(), contract));
            if !still_read {
                unsubscribe_kind(actor, data, contract);
            }
        }
    }
}

/// Subscribes `actor` to the `data` of `contract` from `from`, a book in its venue's format.
fn subscribe_kind<A>(
    actor: &mut A,
    data: &NautilusDataType,
    contract: InstrumentId,
    from: UnixNanos,
) where
    A: DataActor + DataActorNative + Debug + 'static,
{
    let book = venues::book_format(contract.venue);
    let params = Some(subscription_params(from, []));
    match data {
        NautilusDataType::QuoteTick => actor.subscribe_quotes(contract, None, params),
        NautilusDataType::TradeTick => actor.subscribe_trades(contract, None, params),
        NautilusDataType::OrderBookDepth => actor.subscribe_book_depth(
            contract,
            BookType::L2_MBP,
            book.and_then(|book| book.depth),
            None,
            false,
            params,
        ),
        NautilusDataType::OrderBookDelta => actor.subscribe_book_deltas(
            contract,
            book.map_or(BookType::L2_MBP, |book| book.deltas),
            None,
            None,
            false,
            params,
        ),
        other => unreachable!("{other} is not a tick series (see `TickSeries`)"),
    }
}

fn unsubscribe_kind<A>(actor: &mut A, data: &NautilusDataType, contract: InstrumentId)
where
    A: DataActor + DataActorNative + Debug + 'static,
{
    match data {
        NautilusDataType::QuoteTick => actor.unsubscribe_quotes(contract, None, None),
        NautilusDataType::TradeTick => actor.unsubscribe_trades(contract, None, None),
        NautilusDataType::OrderBookDepth => actor.unsubscribe_book_depth(contract, None, None),
        NautilusDataType::OrderBookDelta => actor.unsubscribe_book_deltas(contract, None, None),
        other => unreachable!("{other} is not a tick series (see `TickSeries`)"),
    }
}

fn rolled_by(instrument_id: InstrumentId, roll: &Transition) -> bool {
    Transition::before(instrument_id, roll.time) == Some(*roll)
}

fn subscription_params(
    from: UnixNanos,
    others: impl IntoIterator<Item = (String, Value)>,
) -> Params {
    Params::new(
        [("start_ns".to_string(), json!(from.as_u64()))]
            .into_iter()
            .chain(others)
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, num::NonZeroUsize, rc::Rc};

    use nautilus_common::{
        cache::Cache,
        clock::{Clock, VirtualClock},
        messages::data::{DataCommand, SubscribeCommand, UnsubscribeCommand},
        msgbus::{
            self, MessagingSwitchboard,
            stubs::{TypedIntoMessageSavingHandler, get_typed_into_message_saving_handler},
            switchboard::get_custom_topic,
        },
        timer::{TimeEvent, TimeEventCallback},
    };
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        data::NautilusDataType,
        enums::{AssetClass, BookType, OptionKind},
        identifiers::{InstrumentId, StrategyId, TraderId},
        instruments::{InstrumentAny, OptionContract},
        types::{Currency, Price, Quantity},
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_trading::{
        nautilus_strategy,
        strategy::{StrategyConfig, StrategyCore},
    };
    use rstest::rstest;

    use super::*;
    use crate::option_series::{OptionProduct, OptionSeries, Rotator};

    #[derive(Debug)]
    struct Probe {
        core: StrategyCore,
    }

    nautilus_strategy!(Probe);

    impl DataActor for Probe {}

    #[derive(Debug, PartialEq, Eq)]
    enum Sent {
        Subscribe(NautilusDataType, InstrumentId),
        Unsubscribe(NautilusDataType, InstrumentId),
    }

    fn id(id: &str) -> InstrumentId {
        InstrumentId::from(id)
    }

    fn at(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    fn registered(
        now: Timestamp,
    ) -> (
        Probe,
        Rc<RefCell<VirtualClock>>,
        TypedIntoMessageSavingHandler<DataCommand>,
    ) {
        let (handler, sent) = get_typed_into_message_saving_handler::<DataCommand>(None);
        msgbus::register_data_command_endpoint(
            MessagingSwitchboard::data_engine_queue_execute(),
            handler,
        );
        let mut probe = Probe {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("PROBE-001")),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }),
        };
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().advance_time(now.into(), true);
        clock
            .borrow_mut()
            .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
        let cache = Rc::new(RefCell::new(Cache::default()));
        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        probe
            .core
            .register(TraderId::from("HELIX-001"), clock.clone(), cache, portfolio)
            .unwrap();
        (probe, clock, sent)
    }

    fn sent(commands: &TypedIntoMessageSavingHandler<DataCommand>) -> Vec<Sent> {
        use NautilusDataType as D;
        commands
            .get_messages()
            .into_iter()
            .filter_map(|command| match command {
                DataCommand::Subscribe(command) => {
                    let (data, instrument_id) = match command {
                        SubscribeCommand::Quotes(cmd) => (D::QuoteTick, cmd.instrument_ids[0]),
                        SubscribeCommand::Trades(cmd) => (D::TradeTick, cmd.instrument_ids[0]),
                        SubscribeCommand::BookDepth(cmd) => {
                            (D::OrderBookDepth, cmd.instrument_ids[0])
                        }
                        SubscribeCommand::BookDeltas(cmd) => {
                            (D::OrderBookDelta, cmd.instrument_ids[0])
                        }
                        SubscribeCommand::Bars(_) => return None,
                        other => panic!("unexpected {other:?}"),
                    };
                    Some(Sent::Subscribe(data, instrument_id))
                }
                DataCommand::Unsubscribe(command) => {
                    let (data, instrument_id) = match command {
                        UnsubscribeCommand::Quotes(cmd) => (D::QuoteTick, cmd.instrument_ids[0]),
                        UnsubscribeCommand::Trades(cmd) => (D::TradeTick, cmd.instrument_ids[0]),
                        UnsubscribeCommand::BookDepth(cmd) => {
                            (D::OrderBookDepth, cmd.instrument_ids[0])
                        }
                        UnsubscribeCommand::BookDeltas(cmd) => {
                            (D::OrderBookDelta, cmd.instrument_ids[0])
                        }
                        other => panic!("unexpected {other:?}"),
                    };
                    Some(Sent::Unsubscribe(data, instrument_id))
                }
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    fn ticks(series: &[(NautilusDataType, &str)]) -> Vec<TickSeries> {
        series
            .iter()
            .map(|(data, instrument_id)| TickSeries {
                data: data.clone(),
                instrument_id: id(instrument_id),
            })
            .collect()
    }

    /// The strategy is handed GC's rolls up to `end`, each at the last nanosecond before it
    /// (`rolls::Roller`).
    fn rolled(ticks: Vec<TickSeries>, start: &str, end: &str) -> Vec<Sent> {
        rolled_beside(ticks, &[], start, end)
    }

    /// As `rolled`, beside option series reading `options` throughout.
    fn rolled_beside(
        ticks: Vec<TickSeries>,
        options: &[(NautilusDataType, InstrumentId)],
        start: &str,
        end: &str,
    ) -> Vec<Sent> {
        let subscriptions = Subscriptions::new(vec![], ticks, vec![]);
        let (mut probe, clock, commands) = registered(at(start));
        subscriptions.start(&mut probe, at(start));
        let mut time = at(start);
        while let Some(roll) = Transition::after(id("GC.GLBX"), time)
            && roll.time <= at(end)
        {
            let alert = roll.time - SignedDuration::from_nanos(1);
            clock.borrow_mut().advance_time(alert.into(), true);
            subscriptions.roll(&mut probe, &roll, options);
            time = roll.time;
        }
        sent(&commands)
    }

    /// GC rolls off GCZ26 into GCG27 on 2026-11-26 while an option series still reads GCZ26, the
    /// future its members sit on, so GCZ26's trades stay subscribed.
    #[rstest]
    fn a_roll_keeps_the_pre_contract_an_option_series_reads() {
        use NautilusDataType as D;

        let sent = rolled_beside(
            ticks(&[(D::TradeTick, "GC.GLBX")]),
            &[(D::TradeTick, id("GCZ26.GLBX"))],
            "2026-11-20T00:00:00Z",
            "2026-11-27T00:00:00Z",
        );

        assert_eq!(
            sent,
            [
                Sent::Subscribe(D::TradeTick, id("GCZ26.GLBX")),
                Sent::Subscribe(D::TradeTick, id("GCG27.GLBX")),
            ]
        );
    }

    #[rstest]
    fn a_plain_instruments_series_are_subscribed_once_and_never_moved() {
        use NautilusDataType as D;

        let sent = rolled(
            ticks(&[
                (D::TradeTick, "GCZ26.GLBX"),
                (D::QuoteTick, "XAUUSD.ICMARKETS"),
            ]),
            "2026-08-10T14:30:00Z",
            "2027-02-01T00:00:00Z",
        );

        assert_eq!(
            sent,
            [
                Sent::Subscribe(D::TradeTick, id("GCZ26.GLBX")),
                Sent::Subscribe(D::QuoteTick, id("XAUUSD.ICMARKETS")),
            ]
        );
    }

    /// Reads GCZ26 beside its root GC, which rolls off it into GCG27 on 2026-11-26.
    /// Nautilus keeps one subscription per topic and actor (`DataActorCore::add_subscription_any`),
    /// so GCZ26's own trades, subscribed after the root's, send none.
    #[rstest]
    fn a_roll_keeps_the_series_another_instrument_still_reads_on_the_pre_contract() {
        use NautilusDataType as D;

        let sent = rolled(
            ticks(&[
                (D::TradeTick, "GC.GLBX"),
                (D::OrderBookDepth, "GC.GLBX"),
                (D::TradeTick, "GCZ26.GLBX"),
            ]),
            "2026-08-10T14:30:00Z",
            "2026-12-01T00:00:00Z",
        );

        assert_eq!(
            sent,
            [
                Sent::Subscribe(D::TradeTick, id("GCZ26.GLBX")),
                Sent::Subscribe(D::OrderBookDepth, id("GCZ26.GLBX")),
                Sent::Unsubscribe(D::OrderBookDepth, id("GCZ26.GLBX")),
                Sent::Subscribe(D::TradeTick, id("GCG27.GLBX")),
                Sent::Subscribe(D::OrderBookDepth, id("GCG27.GLBX")),
            ]
        );
    }

    fn subscribers(data_type: &DataType) -> usize {
        msgbus::subscriptions_count_any(get_custom_topic(data_type)).unwrap()
    }

    fn imbalance_subscribers(identifier: &str) -> usize {
        subscribers(&DataType::new(
            "Imbalance",
            None,
            Some(identifier.to_string()),
        ))
    }

    fn us10y_metadata() -> Params {
        Params::new(
            [
                ("source".to_string(), json!("bond_yields")),
                ("symbol".to_string(), json!("US10Y")),
            ]
            .into(),
        )
    }

    fn lse_yields(identifier: &str) -> CustomSeries {
        CustomSeries::new("LseRow", identifier.to_string(), Some(us10y_metadata())).unwrap()
    }

    fn lse_yields_type(identifier: &str) -> DataType {
        DataType::new(
            "LseRow",
            Some(us10y_metadata()),
            Some(identifier.to_string()),
        )
    }

    #[rstest]
    fn a_replay_subscribes_custom_series_at_the_start_naming_no_client() {
        let us02y = CustomSeries::new("Yield", "US02Y".to_string(), None).unwrap();
        let subscriptions = Subscriptions::new(vec![], vec![], vec![lse_yields("US10Y"), us02y]);
        let (mut probe, _, commands) = registered(at("2026-08-10T14:30:00Z"));

        subscriptions.start(&mut probe, at("2026-08-10T14:30:00Z"));

        let us02y = DataType::new("Yield", None, Some("US02Y".to_string()));
        assert_eq!(
            [subscribers(&lse_yields_type("US10Y")), subscribers(&us02y)],
            [1, 1]
        );
        assert!(commands.get_messages().is_empty());
    }

    #[derive(Debug, PartialEq, Eq)]
    enum SentCustom {
        Subscribe(DataType, Option<ClientId>),
        Unsubscribe(DataType, Option<ClientId>),
    }

    fn custom_sent(commands: &TypedIntoMessageSavingHandler<DataCommand>) -> Vec<SentCustom> {
        commands
            .get_messages()
            .into_iter()
            .filter_map(|command| match command {
                DataCommand::Subscribe(SubscribeCommand::Data(cmd)) => {
                    Some(SentCustom::Subscribe(cmd.data_type, cmd.client_id))
                }
                DataCommand::Unsubscribe(UnsubscribeCommand::Data(cmd)) => {
                    Some(SentCustom::Unsubscribe(cmd.data_type, cmd.client_id))
                }
                _ => None,
            })
            .collect()
    }

    #[rstest]
    fn a_live_custom_subscription_names_the_live_data_client_of_its_type_s_row() {
        let subscriptions = Subscriptions::new(
            vec![],
            vec![],
            vec![lse_yields("US10Y"), imbalances("GCZ26.GLBX")],
        )
        .live();
        let (mut probe, _, commands) = registered(at("2026-08-10T14:30:00Z"));

        subscriptions.start(&mut probe, at("2026-08-10T14:30:00Z"));

        assert_eq!(
            custom_sent(&commands),
            [SentCustom::Subscribe(
                lse_yields_type("US10Y"),
                Some(ClientId::from("LSE"))
            )]
        );
        assert_eq!(imbalance_subscribers("GCZ26.GLBX"), 1);
    }

    #[rstest]
    fn a_live_roll_moves_a_roots_custom_series_naming_the_same_client() {
        let subscriptions = Subscriptions::new(vec![], vec![], vec![lse_yields("GC.GLBX")]).live();
        let start = at("2026-08-10T14:30:00Z");
        let (mut probe, clock, commands) = registered(start);
        let roll = Transition::after(id("GC.GLBX"), start).unwrap();

        subscriptions.start(&mut probe, start);
        let alert = roll.time - SignedDuration::from_nanos(1);
        clock.borrow_mut().advance_time(alert.into(), true);
        subscriptions.roll(&mut probe, &roll, &[]);

        let lse = Some(ClientId::from("LSE"));
        assert_eq!(
            custom_sent(&commands),
            [
                SentCustom::Subscribe(lse_yields_type("GCZ26.GLBX"), lse),
                SentCustom::Unsubscribe(lse_yields_type("GCZ26.GLBX"), lse),
                SentCustom::Subscribe(lse_yields_type("GCG27.GLBX"), lse),
            ]
        );
    }

    fn imbalances(identifier: &str) -> CustomSeries {
        CustomSeries::new("Imbalance", identifier.to_string(), None).unwrap()
    }

    fn imbalances_across_the_roll(
        custom: Vec<CustomSeries>,
        identifiers: &[&str],
    ) -> (Vec<usize>, Vec<usize>, bool) {
        let subscriptions = Subscriptions::new(vec![], vec![], custom);
        let start = at("2026-08-10T14:30:00Z");
        let (mut probe, clock, commands) = registered(start);
        let roll = Transition::after(id("GC.GLBX"), start).unwrap();
        let counts = || {
            identifiers
                .iter()
                .map(|&identifier| imbalance_subscribers(identifier))
                .collect::<Vec<_>>()
        };

        subscriptions.start(&mut probe, start);
        let started = counts();
        let alert = roll.time - SignedDuration::from_nanos(1);
        clock.borrow_mut().advance_time(alert.into(), true);
        subscriptions.roll(&mut probe, &roll, &[]);

        (started, counts(), !commands.get_messages().is_empty())
    }

    /// Counts the handlers subscribed to each identifier's imbalances at the start and after GC's
    /// roll into GCG27. No subscription names a client either time.
    #[rstest]
    #[case::of_a_root_moved_at_its_roll(
        vec![imbalances("GC.GLBX")],
        &["GC.GLBX", "GCZ26.GLBX", "GCG27.GLBX"],
        vec![0, 1, 0],
        vec![0, 0, 1]
    )]
    #[case::kept_while_another_reads_it_on_the_pre_contract(
        vec![imbalances("GC.GLBX"), imbalances("GCZ26.GLBX")],
        &["GCZ26.GLBX", "GCG27.GLBX"],
        vec![1, 0],
        vec![1, 1]
    )]
    #[case::of_no_root_never_moved(
        vec![imbalances("GCZ26.GLBX"), imbalances("US10Y")],
        &["GCZ26.GLBX", "US10Y", "GCG27.GLBX"],
        vec![1, 1, 0],
        vec![1, 1, 0]
    )]
    fn a_custom_series_is_subscribed_on_the_contract_standing_for_its_root_and_moved_at_its_roll(
        #[case] custom: Vec<CustomSeries>,
        #[case] identifiers: &[&str],
        #[case] started: Vec<usize>,
        #[case] rolled: Vec<usize>,
    ) {
        let subscribed = imbalances_across_the_roll(custom, identifiers);

        assert_eq!(subscribed, (started, rolled, false));
    }

    fn starts(commands: &TypedIntoMessageSavingHandler<DataCommand>) -> Vec<Option<u64>> {
        commands
            .get_messages()
            .into_iter()
            .filter_map(|command| match command {
                DataCommand::Subscribe(command) => {
                    let params = match command {
                        SubscribeCommand::Bars(cmd) => cmd.params,
                        SubscribeCommand::Quotes(cmd) => cmd.params,
                        SubscribeCommand::Trades(cmd) => cmd.params,
                        other => panic!("unexpected {other:?}"),
                    };
                    Some(params.and_then(|params| params.get_u64("start_ns")))
                }
                _ => None,
            })
            .collect()
    }

    /// A start subscribes from the time it is given, where a live warmup's requests end.
    #[rstest]
    fn a_start_subscribes_from_the_time_it_is_given() {
        use NautilusDataType as D;
        let subscriptions = Subscriptions::new(
            vec![BarType::from("XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL")],
            ticks(&[
                (D::QuoteTick, "EURUSD.ICMARKETS"),
                (D::TradeTick, "GC.GLBX"),
            ]),
            vec![],
        );
        let warmed_to = at("2026-08-10T14:30:00Z");
        let (mut probe, _, commands) = registered(at("2026-08-10T14:30:05Z"));

        subscriptions.start(&mut probe, warmed_to);

        let from = Some(UnixNanos::from(warmed_to).as_u64());
        assert_eq!(starts(&commands), [from, from, from]);
    }

    #[rstest]
    fn a_roll_subscribes_the_post_contract_from_the_time_of_the_roll() {
        let subscriptions = Subscriptions::new(
            vec![],
            ticks(&[(NautilusDataType::TradeTick, "GC.GLBX")]),
            vec![],
        );
        let (mut probe, clock, commands) = registered(at("2026-08-10T14:30:00Z"));
        subscriptions.start(&mut probe, at("2026-08-10T14:30:00Z"));
        let roll = Transition::after(id("GC.GLBX"), at("2026-08-10T14:30:00Z")).unwrap();
        let alert = roll.time - SignedDuration::from_nanos(1);
        clock.borrow_mut().advance_time(alert.into(), true);

        subscriptions.roll(&mut probe, &roll, &[]);

        let started = Some(UnixNanos::from(at("2026-08-10T14:30:00Z")).as_u64());
        let rolled = Some(UnixNanos::from(alert).as_u64());
        assert_eq!(starts(&commands), [started, rolled]);
    }

    fn bars_subscribed(commands: &TypedIntoMessageSavingHandler<DataCommand>) -> Vec<Vec<BarType>> {
        commands
            .get_messages()
            .into_iter()
            .filter_map(|command| match command {
                DataCommand::Subscribe(SubscribeCommand::Bars(cmd)) => Some(cmd.bar_types),
                _ => None,
            })
            .collect()
    }

    #[rstest]
    fn bars_are_subscribed_one_subscription_per_venue() {
        let gold = BarType::from("XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL");
        let euro = BarType::from("EURUSD.ICMARKETS-1-HOUR-MID-INTERNAL");
        let bid = BarType::from("EUR/USD.IDEALPRO-1-MINUTE-BID-EXTERNAL");
        let ask = BarType::from("EUR/USD.IDEALPRO-1-MINUTE-ASK-EXTERNAL");
        let subscriptions = Subscriptions::new(vec![gold, bid, euro, ask], vec![], vec![]);
        let (mut probe, _, commands) = registered(at("2026-08-10T14:30:00Z"));

        subscriptions.start(&mut probe, at("2026-08-10T14:30:00Z"));

        assert_eq!(
            bars_subscribed(&commands),
            [vec![gold, euro], vec![bid, ask]]
        );
    }

    fn books_subscribed(
        commands: &TypedIntoMessageSavingHandler<DataCommand>,
    ) -> Vec<(
        InstrumentId,
        NautilusDataType,
        BookType,
        Option<NonZeroUsize>,
    )> {
        commands
            .get_messages()
            .into_iter()
            .filter_map(|command| match command {
                DataCommand::Subscribe(SubscribeCommand::BookDeltas(cmd)) => Some((
                    cmd.instrument_ids[0],
                    NautilusDataType::OrderBookDelta,
                    cmd.book_type,
                    cmd.depth,
                )),
                DataCommand::Subscribe(SubscribeCommand::BookDepth(cmd)) => Some((
                    cmd.instrument_ids[0],
                    NautilusDataType::OrderBookDepth,
                    cmd.book_type,
                    cmd.depth,
                )),
                _ => None,
            })
            .collect()
    }

    /// Subscribes each book in the format its venue's live data streams.
    ///
    /// A live start refuses a book whose venue's live data streams none of it (`venues::streams`):
    /// a cTrader broker's deltas or an IB instrument's depth. So only a replay subscribes to it. A
    /// replay reads neither the book type nor the levels, so it gets deltas as `L2_MBP` and depth
    /// with no levels.
    #[rstest]
    #[case::streamed_by_its_venue(
        &[
            (NautilusDataType::OrderBookDelta, "GCZ26.GLBX"),
            (NautilusDataType::OrderBookDepth, "GCZ26.GLBX"),
            (NautilusDataType::OrderBookDelta, "ESZ26.CME"),
            (NautilusDataType::OrderBookDelta, "BTC-USDT-SWAP.OKX"),
            (NautilusDataType::OrderBookDepth, "BTC-USDT-SWAP.OKX"),
        ],
        &[
            ("GCZ26.GLBX", NautilusDataType::OrderBookDelta, BookType::L3_MBO, None),
            ("GCZ26.GLBX", NautilusDataType::OrderBookDepth, BookType::L2_MBP, Some(10)),
            ("ESZ26.CME", NautilusDataType::OrderBookDelta, BookType::L2_MBP, None),
            ("BTC-USDT-SWAP.OKX", NautilusDataType::OrderBookDelta, BookType::L2_MBP, None),
            ("BTC-USDT-SWAP.OKX", NautilusDataType::OrderBookDepth, BookType::L2_MBP, Some(5)),
        ],
    )]
    #[case::streamed_by_none(
        &[
            (NautilusDataType::OrderBookDelta, "XAUUSD.ICMARKETS"),
            (NautilusDataType::OrderBookDepth, "SXR8.IBIS"),
        ],
        &[
            ("XAUUSD.ICMARKETS", NautilusDataType::OrderBookDelta, BookType::L2_MBP, None),
            ("SXR8.IBIS", NautilusDataType::OrderBookDepth, BookType::L2_MBP, None),
        ],
    )]
    fn each_book_is_subscribed_in_its_venue_s_format_or_as_l2_mbp_with_no_levels(
        #[case] books: &[(NautilusDataType, &str)],
        #[case] expected: &[(&str, NautilusDataType, BookType, Option<usize>)],
    ) {
        let subscriptions = Subscriptions::new(vec![], ticks(books), vec![]);
        let (mut probe, _, commands) = registered(at("2026-08-10T14:30:00Z"));

        subscriptions.start(&mut probe, at("2026-08-10T14:30:00Z"));

        let expected: Vec<_> = expected
            .iter()
            .map(|(instrument_id, data, book_type, levels)| {
                (
                    id(instrument_id),
                    data.clone(),
                    *book_type,
                    levels.and_then(NonZeroUsize::new),
                )
            })
            .collect();
        assert_eq!(books_subscribed(&commands), expected);
    }

    fn gold_option(id: &str, expiry: &str) -> InstrumentAny {
        gold_option_on(id, "GCG27", expiry)
    }

    fn gold_option_on(id: &str, underlying: &str, expiry: &str) -> InstrumentAny {
        let id = InstrumentId::from(id);
        InstrumentAny::OptionContract(
            OptionContract::builder()
                .instrument_id(id)
                .raw_symbol(id.symbol)
                .asset_class(AssetClass::Commodity)
                .underlying(underlying.into())
                .option_kind(OptionKind::Call)
                .strike_price(Price::from("3700.0"))
                .strike_currency(Currency::USD())
                .quote_currency(Currency::USD())
                .settlement_currency(Currency::USD())
                .activation_ns(UnixNanos::default())
                .expiration_ns(UnixNanos::from(at(expiry)))
                .price_precision(1)
                .price_increment(Price::from("0.1"))
                .multiplier(Quantity::from(100))
                .lot_size(Quantity::from(1))
                .ts_event(UnixNanos::from(at("2026-12-01T10:00:00Z")))
                .ts_init(UnixNanos::from(at("2026-12-01T10:00:00Z")))
                .build()
                .unwrap(),
        )
    }

    fn gold_options(products: &[&str]) -> OptionSeries {
        OptionSeries::new(
            NautilusDataType::TradeTick,
            id("GC.GLBX"),
            products
                .iter()
                .map(|code| OptionProduct::new(code).unwrap())
                .collect(),
            NonZeroUsize::MIN,
        )
        .unwrap()
    }

    /// Runs `subscriptions` and OG's options at their nearest expiry from 27 to 31 December 2026:
    /// OGF27's call, on February's future GCG27, until it expires at 18:30 on the 28th, then
    /// OGG27's, on April's GCJ27. Returns what was sent.
    fn rotated_on_their_futures(subscriptions: &Subscriptions) -> Vec<Sent> {
        let (start, end) = (at("2026-12-27T00:00:00Z"), at("2026-12-31T00:00:00Z"));
        let (mut probe, clock, commands) = registered(start);
        for (option, underlying, expiry) in [
            ("OGF27 C3700.GLBX", "GCG27", "2026-12-28T18:30:00Z"),
            ("OGG27 C3700.GLBX", "GCJ27", "2027-01-26T18:30:00Z"),
        ] {
            probe
                .cache_rc()
                .borrow_mut()
                .add_instrument(gold_option_on(option, underlying, expiry))
                .unwrap();
        }
        let rotator = Rotator::replayed(vec![gold_options(&["OG"])]);

        subscriptions.start(&mut probe, start);
        let rotation = rotator.start(&mut probe, start).unwrap();
        subscriptions.rotate(&mut probe, &rotation);
        let mut now = start;
        while now < end {
            now += SignedDuration::from_hours(1);
            let events = clock.borrow_mut().advance_time(now.into(), true);
            for event in events {
                if let Some(rotation) = rotator.on_time_event(&mut probe, &event).unwrap() {
                    subscriptions.rotate(&mut probe, &rotation);
                }
            }
        }
        sent(&commands)
    }

    /// The future each member of the set sits on is read in the series' data kind, joining and
    /// leaving with its options.
    #[rstest]
    fn the_underlyings_of_an_option_series_set_join_and_leave_with_it() {
        use NautilusDataType as D;

        let sent = rotated_on_their_futures(&Subscriptions::new(vec![], vec![], vec![]));

        assert_eq!(
            sent,
            [
                Sent::Subscribe(D::TradeTick, id("OGF27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("GCG27.GLBX")),
                Sent::Unsubscribe(D::TradeTick, id("OGF27 C3700.GLBX")),
                Sent::Unsubscribe(D::TradeTick, id("GCG27.GLBX")),
                Sent::Subscribe(D::TradeTick, id("OGG27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("GCJ27.GLBX")),
            ]
        );
    }

    /// GC's trades are read on GCG27, its front contract over the span, so the set's reading of
    /// GCG27 neither subscribes it again nor drops it when OGF27's call leaves.
    #[rstest]
    fn an_underlying_a_root_s_series_reads_keeps_that_subscription_alone() {
        use NautilusDataType as D;

        let sent = rotated_on_their_futures(&Subscriptions::new(
            vec![],
            ticks(&[(D::TradeTick, "GC.GLBX")]),
            vec![],
        ));

        assert_eq!(
            sent,
            [
                Sent::Subscribe(D::TradeTick, id("GCG27.GLBX")),
                Sent::Subscribe(D::TradeTick, id("OGF27 C3700.GLBX")),
                Sent::Unsubscribe(D::TradeTick, id("OGF27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("OGG27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("GCJ27.GLBX")),
            ]
        );
    }

    /// OG and OG1 at their nearest expiry hold OGF27's call, then OG1F27's from its expiry on 28
    /// December, then OGG27's from OG1F27's on the 30th. OG alone holds OGF27's, then OGG27's. So
    /// OGF27's call is subscribed once and dropped at its expiry, and OGG27's subscribed there,
    /// once. OG1F27's call is read as a tick series too, which keeps its subscription alone. Every
    /// call here sits on GCG27, so GCG27 is read throughout, subscribed once.
    #[rstest]
    fn a_rotation_moves_the_subscriptions_of_contracts_no_other_series_reads() {
        use NautilusDataType as D;
        let (start, end) = (at("2026-12-27T00:00:00Z"), at("2026-12-31T00:00:00Z"));
        let subscriptions = Subscriptions::new(
            vec![],
            ticks(&[(D::TradeTick, "OG1F27 C3700.GLBX")]),
            vec![],
        );
        let (mut probe, clock, commands) = registered(start);
        for (option, expiry) in [
            ("OGF27 C3700.GLBX", "2026-12-28T18:30:00Z"),
            ("OG1F27 C3700.GLBX", "2026-12-30T18:30:00Z"),
            ("OGG27 C3700.GLBX", "2027-01-26T18:30:00Z"),
        ] {
            probe
                .cache_rc()
                .borrow_mut()
                .add_instrument(gold_option(option, expiry))
                .unwrap();
        }
        let rotator = Rotator::replayed(vec![gold_options(&["OG", "OG1"]), gold_options(&["OG"])]);

        subscriptions.start(&mut probe, start);
        let rotation = rotator.start(&mut probe, start).unwrap();
        subscriptions.rotate(&mut probe, &rotation);
        let mut now = start;
        while now < end {
            now += SignedDuration::from_hours(1);
            let events = clock.borrow_mut().advance_time(now.into(), true);
            for event in events {
                if let Some(rotation) = rotator.on_time_event(&mut probe, &event).unwrap() {
                    subscriptions.rotate(&mut probe, &rotation);
                }
            }
        }

        assert_eq!(
            sent(&commands),
            [
                Sent::Subscribe(D::TradeTick, id("OG1F27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("OGF27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("GCG27.GLBX")),
                Sent::Unsubscribe(D::TradeTick, id("OGF27 C3700.GLBX")),
                Sent::Subscribe(D::TradeTick, id("OGG27 C3700.GLBX")),
            ]
        );
    }
}

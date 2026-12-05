//! Tests a live option series at the node seam.
//!
//! A model strategy reads gold's OG options at their nearest expiry on a Nautilus node, through
//! its `ModelHandle` in live mode: the series' definitions asked first, the rest once they are
//! answered (`model::handle`). Two fake clients answer as the venues' Nautilus clients do:
//! - One named as IB's data client, the definitions client of XCEC, answers the definitions
//!   request with OG's options, each stamped when it loads them, and the GC futures they sit on
//!   only if a contract of the request builds the futures chain: Nautilus' IB client answers an
//!   options chain with the options alone (`load_contract_spec`, which lists the futures it loads
//!   for the chain's underlyings only with `build_futures_chain`).
//! - One on XCEC's route, as LSE's, answers each trades request with no trade and records the
//!   subscriptions, refusing the request and the subscription of an instrument its cache does not
//!   define, as LSE's client does, which reads its prices at the definition's precision.
//!
//! The front expiry's options expire 3 s after the start, the next expiry's a day later. The
//! strategy stops the node at the front expiry's rotation.

use std::{any::Any, cell::RefCell, rc::Rc, time::Duration};

use helix_trader::{
    model::{
        blueprint::ModelBlueprint,
        decide,
        features::{Feature, FeatureSet, OptionSetHandler},
        handle::{Mode, ModelHandle},
    },
    option_series::{OptionProduct, OptionSeries, SetChange},
    strategy::{Declared, IndicatorArgs, Series, requirements::DataRequirements},
    venues::{StreamLimit, StreamLimits},
};
use jiff::SignedDuration;
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::{Cache, CacheView},
    clients::DataClient,
    clock::Clock,
    enums::Environment,
    factories::{ClientConfig, DataClientFactory},
    live::{runner::get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent, DataResponse,
        data::{
            DataResponseEnvelope, InstrumentsResponse, RequestInstruments, RequestTrades,
            SubscribeTrades, TradesResponse, UnsubscribeTrades,
        },
        system::ShutdownSystem,
    },
    msgbus::{self, MessagingSwitchboard, ShareableMessageHandler},
    timer::TimeEvent,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_indicators::indicator::Indicator;
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveNodeConfig, RoutingConfig},
};
use nautilus_model::{
    data::{NautilusDataType, TradeTick},
    enums::{AssetClass, OptionKind},
    identifiers::{ClientId, InstrumentId, StrategyId, Symbol, TraderId, Venue},
    instruments::{FuturesContract, InstrumentAny, OptionContract, stubs::futures_contract_es},
    types::{Currency, Price, Quantity},
};
use nautilus_persistence::config::DataCatalogConfig;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use rstest::rstest;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::common::{dataset, features::tables, ic};

const DAY_NS: u64 = 86_400_000_000_000;

/// What the fake venues were asked.
#[derive(Debug, Default)]
struct Asked {
    /// The definitions requests IB's client took: their venue and params.
    definitions: Vec<(Option<Venue>, Value)>,
    /// The trades requests LSE's client took: the instrument and the window's length.
    trades: Vec<(InstrumentId, Option<SignedDuration>)>,
    subscribed: Vec<InstrumentId>,
    unsubscribed: Vec<InstrumentId>,
    /// What LSE's client refused, as its cache defines none of it.
    undefined: Vec<InstrumentId>,
    /// The instruments IB's client holds, stamped when it answers.
    listed: Vec<InstrumentAny>,
    /// The failure IB's client answers the definitions with, if any.
    failure: Option<&'static str>,
}

#[derive(Debug)]
struct FakeConfig;

impl ClientConfig for FakeConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug)]
struct FakeFactory {
    name: &'static str,
    asked: Rc<RefCell<Asked>>,
}

impl DataClientFactory for FakeFactory {
    fn create(
        &self,
        name: &str,
        _config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(FakeClient {
            id: ClientId::from(name),
            asked: Rc::clone(&self.asked),
            sender: get_data_event_sender(),
            cache,
            connected: false,
        }))
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn config_type(&self) -> &'static str {
        "FakeConfig"
    }
}

struct FakeClient {
    id: ClientId,
    asked: Rc<RefCell<Asked>>,
    sender: EventSender<DataEvent>,
    cache: CacheView,
    connected: bool,
}

impl FakeClient {
    fn defines(&self, id: &InstrumentId) -> bool {
        self.cache.borrow().instrument(id).is_some()
    }
}

/// Whether a definitions request's `ib_contracts` build a futures chain, the one way Nautilus' IB
/// client answers with futures.
fn builds_futures_chain(params: &Value) -> bool {
    params["ib_contracts"].as_array().is_some_and(|contracts| {
        contracts
            .iter()
            .any(|contract| contract["build_futures_chain"] == Value::Bool(true))
    })
}

#[async_trait::async_trait(?Send)]
impl DataClient for FakeClient {
    fn client_id(&self) -> ClientId {
        self.id
    }
    fn venue(&self) -> Option<Venue> {
        None
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn is_connected(&self) -> bool {
        self.connected
    }
    fn is_disconnected(&self) -> bool {
        !self.connected
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        self.connected = true;
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Ok(())
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let now = get_atomic_clock_realtime().get_time_ns();
        let params = serde_json::to_value(request.params.clone()).unwrap();
        let futures = builds_futures_chain(&params);
        let mut asked = self.asked.borrow_mut();
        asked.definitions.push((request.venue, params));

        if let Some(failure) = asked.failure {
            self.sender
                .send(DataEvent::ResponseEnvelope(DataResponseEnvelope::terminal(
                    request.request_id,
                    Some(failure.to_string()),
                )))?;
            return Ok(());
        }
        let listed = asked
            .listed
            .iter()
            .filter(|instrument| {
                futures || !matches!(instrument, InstrumentAny::FuturesContract(_))
            })
            .cloned()
            .map(|instrument| stamped(instrument, now))
            .collect();
        let response = DataResponse::Instruments(InstrumentsResponse::new(
            request.request_id,
            self.id,
            request.venue.unwrap(),
            listed,
            None,
            None,
            now,
            request.params,
        ));
        self.sender
            .send(DataEvent::ResponseEnvelope(DataResponseEnvelope::new(
                response, true, None,
            )))?;
        Ok(())
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        if !self.defines(&id) {
            self.asked.borrow_mut().undefined.push(id);
            self.sender
                .send(DataEvent::ResponseEnvelope(DataResponseEnvelope::terminal(
                    request.request_id,
                    Some(format!("{id} is not in the cache")),
                )))?;
            return Ok(());
        }
        let length = request
            .start
            .zip(request.end)
            .map(|(start, end)| SignedDuration::try_from(end - start).unwrap());
        self.asked.borrow_mut().trades.push((id, length));
        let response = DataResponse::Trades(TradesResponse::new(
            request.request_id,
            self.id,
            id,
            vec![],
            request.start.map(UnixNanos::from),
            request.end.map(UnixNanos::from),
            get_atomic_clock_realtime().get_time_ns(),
            request.params,
        ));
        self.sender
            .send(DataEvent::ResponseEnvelope(DataResponseEnvelope::new(
                response, true, None,
            )))?;
        Ok(())
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        for id in cmd.instrument_ids {
            if !self.defines(&id) {
                self.asked.borrow_mut().undefined.push(id);
                anyhow::bail!("{id} is not in the cache");
            }
            self.asked.borrow_mut().subscribed.push(id);
        }
        Ok(())
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        self.asked
            .borrow_mut()
            .unsubscribed
            .extend(cmd.instrument_ids.iter().copied());
        Ok(())
    }
}

/// `instrument` as a client stamps it when it loads it, at `now`.
fn stamped(instrument: InstrumentAny, now: UnixNanos) -> InstrumentAny {
    match instrument {
        InstrumentAny::OptionContract(option) => InstrumentAny::OptionContract(OptionContract {
            ts_event: now,
            ts_init: now,
            ..option
        }),
        InstrumentAny::FuturesContract(future) => InstrumentAny::FuturesContract(FuturesContract {
            ts_event: now,
            ts_init: now,
            ..future
        }),
        other => other,
    }
}

fn option(id: &str, underlying: &str, expiry: UnixNanos) -> InstrumentAny {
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
            .expiration_ns(expiry)
            .price_precision(1)
            .price_increment(Price::from("0.1"))
            .multiplier(Quantity::from(100))
            .lot_size(Quantity::from(1))
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .unwrap(),
    )
}

fn future(id: &str, expiry: UnixNanos) -> InstrumentAny {
    let mut contract = futures_contract_es(None, None);
    contract.id = InstrumentId::from(id);
    contract.raw_symbol = Symbol::from(id);
    contract.expiration_ns = expiry;
    InstrumentAny::FuturesContract(contract)
}

/// Counts the option trades it reads: a feature on the series, which a model strategy reads it
/// through.
#[derive(Debug, Default)]
struct Trades(u32);

impl Indicator for Trades {
    fn name(&self) -> String {
        "Trades".to_string()
    }

    fn has_inputs(&self) -> bool {
        self.0 > 0
    }

    fn initialized(&self) -> bool {
        self.0 > 0
    }

    fn handle_trade(&mut self, _trade: &TradeTick) {
        self.0 += 1;
    }

    fn reset(&mut self) {
        self.0 = 0;
    }
}

impl Feature for Trades {
    fn value(&self) -> f64 {
        f64::from(self.0)
    }

    fn option_set_handler(&mut self) -> Option<&mut dyn OptionSetHandler> {
        Some(self)
    }
}

impl OptionSetHandler for Trades {
    fn on_set_change(
        &mut self,
        _change: &SetChange,
        _cache: &Rc<RefCell<Cache>>,
        _clock: &Rc<RefCell<dyn Clock>>,
    ) {
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TradesArgs {}

impl IndicatorArgs for TradesArgs {
    type Indicator = Trades;

    fn build(self) -> anyhow::Result<Trades> {
        Ok(Trades::default())
    }
}

const TRADES: Declared<TradesArgs> = Declared::new("trades");

fn gold_options() -> OptionSeries {
    OptionSeries::new(
        NautilusDataType::TradeTick,
        InstrumentId::from("GC.XCEC"),
        vec![OptionProduct::new("OG").unwrap()],
        std::num::NonZeroUsize::new(1).unwrap(),
    )
    .unwrap()
}

/// A model strategy on gold's options, trading IC's gold, as a model strategy's hooks hand its
/// handle what it gets (`model_data_hooks!`). It stops the node after the handle took the alert
/// of the front expiry's rotation, the one time event but its decisions within a second of it.
#[derive(Debug)]
struct Reading {
    core: StrategyCore,
    model: Rc<ModelHandle>,
    front: UnixNanos,
}

nautilus_strategy!(Reading);

impl DataActor for Reading {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.cache_rc()
            .borrow_mut()
            .add_instrument(ic::instrument())?;
        Rc::clone(&self.model).start(self)
    }

    helix_trader::model_data_hooks!(model);

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if decide::is_decision(event) {
            return Ok(());
        }
        Rc::clone(&self.model).on_time_event(self, event)?;

        if event.ts_event.as_u64() + 1_000_000_000 >= self.front.as_u64() {
            self.shutdown_system(Some("the front expiry rotated".to_string()));
        }
        Ok(())
    }
}

struct Ran {
    asked: Asked,
    /// The reasons of each system shutdown asked for.
    shutdowns: Vec<String>,
}

/// Runs the strategy on a node until it stops the node, or 30 s, IB's client holding the contracts
/// `listed` gives of the front and next expiries.
fn run(listed: impl FnOnce(UnixNanos, UnixNanos) -> Vec<InstrumentAny>) -> Ran {
    run_answering(listed, None, StreamLimits::default())
}

/// Runs the strategy as `run` does, IB's client answering with `failure` if any, the live data
/// streaming as many contracts at once as `limits` allow.
fn run_answering(
    listed: impl FnOnce(UnixNanos, UnixNanos) -> Vec<InstrumentAny>,
    failure: Option<&'static str>,
    limits: StreamLimits,
) -> Ran {
    // Before the clock is read: the expiries are seconds away
    let _turn = helix_trader::live::node::turn();
    let now = get_atomic_clock_realtime().get_time_ns();
    let front = UnixNanos::from(now.as_u64() + 3_000_000_000);
    let next = UnixNanos::from(front.as_u64() + DAY_NS);
    let asked = Rc::new(RefCell::new(Asked {
        listed: listed(front, next),
        failure,
        ..Asked::default()
    }));
    let series = gold_options();
    let requirements = DataRequirements {
        bar_types: vec![],
        ticks: vec![],
        custom: vec![],
        options: vec![series.clone()],
        warmup: SignedDuration::from_hours(1),
    };
    let features = FeatureSet::builder()
        .feature(&[Series::Options(series)], TRADES, &tables("trades = {}"))
        .build()
        .unwrap();
    let blueprint = ModelBlueprint::new(
        StrategyId::from("OPTIONS-001"),
        features,
        dataset::config(),
        requirements,
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let model = ModelHandle::new(
        &blueprint,
        &Mode::Live {
            models: dir.path().join("models"),
            limits,
        },
    )
    .unwrap();
    let shutdowns = Rc::new(RefCell::new(Vec::new()));
    let config = LiveNodeConfig {
        environment: Environment::Live,
        trader_id: TraderId::from("OPTIONS-001"),
        load_state: false,
        save_state: false,
        // The warmup writes the venues' certified answers back, which needs a catalog
        catalogs: vec![DataCatalogConfig::new(
            dir.path().to_str().unwrap().to_string(),
            None,
            None,
        )],
        cache: Some(model.warmup().cache_config().unwrap()),
        ..Default::default()
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut node = LiveNodeBuilder::from_config(config)
            .unwrap()
            .with_name("OPTIONS")
            .with_delay_post_stop_secs(0)
            .add_data_client_with_routing(
                None,
                Box::new(FakeFactory {
                    name: "IB",
                    asked: Rc::clone(&asked),
                }),
                Box::new(FakeConfig),
                RoutingConfig::default(),
            )
            .unwrap()
            .add_data_client_with_routing(
                None,
                Box::new(FakeFactory {
                    name: "LSE",
                    asked: Rc::clone(&asked),
                }),
                Box::new(FakeConfig),
                RoutingConfig {
                    default: false,
                    venues: Some(vec!["XCEC".to_string()]),
                },
            )
            .unwrap()
            .build()
            .unwrap();
        let recorded = Rc::clone(&shutdowns);
        msgbus::subscribe_any(
            MessagingSwitchboard::shutdown_system_topic().into(),
            ShareableMessageHandler::from_typed(move |command: &ShutdownSystem| {
                recorded
                    .borrow_mut()
                    .push(command.reason.clone().unwrap_or_default());
            }),
            None,
        );
        node.add_strategy(Reading {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("OPTIONS-001")),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }),
            model,
            front,
        })
        .unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(30), node.run()).await;
        node.dispose();
    });
    Ran {
        asked: Rc::try_unwrap(asked).unwrap().into_inner(),
        shutdowns: shutdowns.take(),
    }
}

fn ids(ids: &[&str]) -> Vec<InstrumentId> {
    ids.iter().map(|&id| InstrumentId::from(id)).collect()
}

/// The strategy asks IB's client for OG's chain once, and starts once it answers: the warmup asks
/// LSE's client for the hour's trades of each member of the set and of the future it sits on, and
/// the strategy subscribes to them, each defined in the cache. As the front expiry passes, its
/// options are dropped and the next expiry's, on another future, subscribed.
#[rstest]
fn a_live_series_reads_the_contracts_its_definitions_client_lists_and_rotates_at_the_expiry() {
    let ran = run(|front, next| {
        vec![
            option("OGF27 C3700.XCEC", "GCG27", front),
            option("OGF27 P3700.XCEC", "GCG27", front),
            option("OGG27 C3700.XCEC", "GCJ27", next),
            future("GCG27.XCEC", next),
            future("GCJ27.XCEC", UnixNanos::from(next.as_u64() + DAY_NS)),
        ]
    });

    assert_eq!(ran.shutdowns, ["the front expiry rotated"]);
    assert_eq!(ran.asked.undefined, []);
    let [(venue, params)] = <[_; 1]>::try_from(ran.asked.definitions).unwrap();
    assert_eq!(venue, Some(Venue::new("XCEC")));
    assert_eq!(params["ib_contracts"][0]["symbol"], "GC");
    let mut warmed = ran.asked.trades.clone();
    warmed.sort();
    let hour = Some(SignedDuration::from_hours(1));
    assert_eq!(
        warmed,
        [
            (InstrumentId::from("GCG27.XCEC"), hour),
            (InstrumentId::from("OGF27 C3700.XCEC"), hour),
            (InstrumentId::from("OGF27 P3700.XCEC"), hour),
        ]
    );
    assert_eq!(
        ran.asked.subscribed,
        ids(&[
            "OGF27 C3700.XCEC",
            "OGF27 P3700.XCEC",
            "GCG27.XCEC",
            "OGG27 C3700.XCEC",
            "GCJ27.XCEC",
        ])
    );

    // The node's stop then drops the rest
    assert!(
        ran.asked.unsubscribed.starts_with(&ids(&[
            "OGF27 C3700.XCEC",
            "OGF27 P3700.XCEC",
            "GCG27.XCEC"
        ])),
        "{:?}",
        ran.asked.unsubscribed
    );
}

/// The start fails after the strategy's `on_start` returned, as the client lists none of the
/// series' product's contracts, over every window up to a year, or fails its answer: the handle
/// stops the node with the failure, naming the series and IB's reason, and nothing is warmed or
/// subscribed.
#[rstest]
#[case::nothing_listed(None, "no contract", &[70, 140, 280, 366])]
#[case::a_failed_answer(Some("IB is not connected"), "IB is not connected", &[70])]
fn a_start_failing_on_the_definitions_answer_stops_the_node_unread(
    #[case] answer: Option<&'static str>,
    #[case] reason: &str,
    #[case] windows: &[u64],
) {
    let ran = run_answering(
        |front, _| vec![option("OG1F27 C3700.XCEC", "GCG27", front)],
        answer,
        StreamLimits::default(),
    );

    let [failure] = <[String; 1]>::try_from(ran.shutdowns).unwrap();
    assert!(
        failure.contains(&gold_options().to_string()) && failure.contains(reason),
        "{failure}"
    );
    let asked: Vec<u64> = ran
        .asked
        .definitions
        .iter()
        .map(|(_, params)| {
            params["ib_contracts"][0]["max_expiry_days"]
                .as_u64()
                .unwrap()
        })
        .collect();
    assert_eq!(asked, windows);
    assert!(ran.asked.trades.is_empty() && ran.asked.subscribed.is_empty());
}

/// The front expiry's two options and GCG27, the future they sit on, are three contracts at
/// Level 1 of XCEC's live data, past a plan holding two at once: the start fails once IB's answer
/// sizes the set, naming the three and the two and what sets the limit, before anything is warmed
/// or subscribed, rather than LSE closing Level 1, the futures' data with it.
#[rstest]
fn a_set_past_the_contracts_its_live_data_streams_at_once_stops_the_node_unread() {
    let limits = StreamLimits::new(vec![StreamLimit::new(
        vec![Venue::new("XCEC")],
        vec![NautilusDataType::QuoteTick, NautilusDataType::TradeTick],
        2,
        "a plan of two",
    )]);

    let ran = run_answering(
        |front, next| {
            vec![
                option("OGF27 C3700.XCEC", "GCG27", front),
                option("OGF27 P3700.XCEC", "GCG27", front),
                option("OGG27 C3700.XCEC", "GCJ27", next),
                future("GCG27.XCEC", next),
                future("GCJ27.XCEC", UnixNanos::from(next.as_u64() + DAY_NS)),
            ]
        },
        None,
        limits,
    );

    let [failure] = <[String; 1]>::try_from(ran.shutdowns).unwrap();
    let numbers: Vec<&str> = failure
        .split(|c: char| !c.is_ascii_digit())
        .filter(|part| !part.is_empty())
        .collect();
    assert!(
        numbers.contains(&"3") && numbers.contains(&"2") && failure.contains("a plan of two"),
        "{failure}"
    );
    assert!(ran.asked.trades.is_empty() && ran.asked.subscribed.is_empty());
}

/// The front expiry's call and put and GCG27 are three contracts at Level 1, which a plan of
/// three holds at the start; the next expiry's three strikes and GCJ27 are four, so at the front
/// expiry's rotation the handle stops the node naming the four and the three and the plan, and
/// subscribes none of the next expiry's contracts.
#[rstest]
fn a_set_grown_past_the_contracts_its_live_data_streams_at_once_stops_the_node_at_the_rotation() {
    let limits = StreamLimits::new(vec![StreamLimit::new(
        vec![Venue::new("XCEC")],
        vec![NautilusDataType::QuoteTick, NautilusDataType::TradeTick],
        3,
        "a plan of three",
    )]);

    let ran = run_answering(
        |front, next| {
            vec![
                option("OGF27 C3700.XCEC", "GCG27", front),
                option("OGF27 P3700.XCEC", "GCG27", front),
                option("OGG27 C3700.XCEC", "GCJ27", next),
                option("OGG27 P3700.XCEC", "GCJ27", next),
                option("OGG27 C3800.XCEC", "GCJ27", next),
                future("GCG27.XCEC", next),
                future("GCJ27.XCEC", UnixNanos::from(next.as_u64() + DAY_NS)),
            ]
        },
        None,
        limits,
    );

    let failure = ran.shutdowns.first().expect("a shutdown");
    let numbers: Vec<&str> = failure
        .split(|c: char| !c.is_ascii_digit())
        .filter(|part| !part.is_empty())
        .collect();
    assert!(
        numbers.contains(&"4") && numbers.contains(&"3") && failure.contains("a plan of three"),
        "{failure}"
    );
    assert_eq!(
        ran.asked.subscribed,
        ids(&["OGF27 C3700.XCEC", "OGF27 P3700.XCEC", "GCG27.XCEC"])
    );
}

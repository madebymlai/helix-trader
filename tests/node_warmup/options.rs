//! Tests a live option series at the node seam.
//!
//! A strategy reads gold's OG options at their nearest expiry on a Nautilus node, its rotator,
//! warmup and subscriptions started as a model handle starts them: the series' definitions asked
//! first, the rest once they are answered (`model::handle`). Two fake clients answer as the
//! venues do: one named as IB's data client, the definitions client of GLBX, answers the
//! definitions request with OG's options and the GC futures they sit on, each stamped when it
//! loads them, as IB's adapter does; one on GLBX's route, as LSE's, answers each trades request
//! with no trade and records the subscriptions. The front expiry's options expire 3 s after the
//! start, the next expiry's a day later.

use std::{any::Any, cell::RefCell, rc::Rc, time::Duration};

use helix_trader::{
    option_series::{OptionProduct, OptionSeries, Rotator},
    strategy::{
        requirements::{DataRequirements, TickSeries},
        subscriptions::Subscriptions,
        warmup::Warmup,
    },
};
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    cache::CacheView,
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
    },
    nautilus_actor,
    timer::TimeEvent,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{
    builder::LiveNodeBuilder,
    config::{LiveNodeConfig, RoutingConfig},
};
use nautilus_model::{
    data::NautilusDataType,
    enums::{AssetClass, OptionKind},
    identifiers::{ClientId, InstrumentId, Symbol, TraderId, Venue},
    instruments::{FuturesContract, InstrumentAny, OptionContract, stubs::futures_contract_es},
    types::{Currency, Price, Quantity},
};
use nautilus_persistence::config::DataCatalogConfig;
use rstest::rstest;
use serde_json::Value;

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
    /// The instruments IB's client answers with, stamped when it answers.
    listed: Vec<InstrumentAny>,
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
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        Ok(Box::new(FakeClient {
            id: ClientId::from(name),
            asked: Rc::clone(&self.asked),
            sender: get_data_event_sender(),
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
    connected: bool,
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
        let mut asked = self.asked.borrow_mut();
        asked.definitions.push((
            request.venue,
            serde_json::to_value(request.params.clone()).unwrap(),
        ));
        let listed = asked
            .listed
            .iter()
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
        self.asked
            .borrow_mut()
            .subscribed
            .extend(cmd.instrument_ids);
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

/// A strategy reading `series`, started as a model handle starts one live (`ModelHandle::start`).
#[derive(Debug)]
struct Reading {
    core: DataActorCore,
    rotator: Rotator,
    warmup: Rc<Warmup>,
    subscriptions: Subscriptions,
    /// The time of each rotation after the start.
    rotated: Rc<RefCell<Vec<Timestamp>>>,
    failure: Rc<RefCell<Option<String>>>,
}

nautilus_actor!(Reading);

impl Reading {
    fn fail(&self, e: &anyhow::Error) {
        *self.failure.borrow_mut() = Some(format!("{e:#}"));
        self.shutdown_system(Some("the start failed".to_string()));
    }

    fn start_reading(&mut self) -> anyhow::Result<()> {
        let now = self.clock().utc_now();
        let rotator = std::mem::replace(&mut self.rotator, Rotator::replayed(vec![]));
        let started = rotator.start(self, now);
        self.rotator = rotator;
        let rotation = started?;
        let read: Vec<TickSeries> = rotation
            .joined()
            .iter()
            .map(|(data, instrument_id)| TickSeries {
                data: data.clone(),
                instrument_id: *instrument_id,
            })
            .collect();
        Rc::clone(&self.warmup).start_reading(self, now, &read, &[])?;
        self.subscriptions.clone().rotate(self, &rotation);
        Ok(())
    }
}

impl DataActor for Reading {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let rotator = std::mem::replace(&mut self.rotator, Rotator::replayed(vec![]));
        let requested = rotator.request(self);
        self.rotator = rotator;

        if !requested? {
            self.start_reading()?;
        }
        Ok(())
    }

    fn on_data_response(&mut self, response: &DataResponseEnvelope) -> anyhow::Result<()> {
        match self.rotator.answered(response) {
            Ok(true) => {
                if let Err(e) = self.start_reading() {
                    self.fail(&e);
                }
                Ok(())
            }
            Ok(false) => Rc::clone(&self.warmup).on_data_response(self, response),
            Err(e) => {
                self.fail(&e);
                Ok(())
            }
        }
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        let rotator = std::mem::replace(&mut self.rotator, Rotator::replayed(vec![]));
        let rotation = rotator.on_time_event(self, event);
        self.rotator = rotator;

        if let Some(rotation) = rotation? {
            self.rotated.borrow_mut().push(rotation.time);
            self.subscriptions.clone().rotate(self, &rotation);
            self.shutdown_system(Some("the front expiry rotated".to_string()));
        }
        Ok(())
    }
}

fn gold_options() -> OptionSeries {
    OptionSeries::new(
        NautilusDataType::TradeTick,
        InstrumentId::from("GC.GLBX"),
        vec![OptionProduct::new("OG").unwrap()],
        std::num::NonZeroUsize::new(1).unwrap(),
    )
    .unwrap()
}

struct Ran {
    asked: Asked,
    rotated: Vec<Timestamp>,
    failure: Option<String>,
    front_expiry: Timestamp,
}

/// Runs the strategy on a node until the front expiry's rotation, or 30 s.
fn run(listed: impl FnOnce(UnixNanos, UnixNanos) -> Vec<InstrumentAny>) -> Ran {
    let now = get_atomic_clock_realtime().get_time_ns();
    let front = UnixNanos::from(now.as_u64() + 3_000_000_000);
    let next = UnixNanos::from(front.as_u64() + DAY_NS);
    let asked = Rc::new(RefCell::new(Asked {
        listed: listed(front, next),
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
    let warmup = Rc::new(Warmup::live(&requirements));
    let rotated = Rc::new(RefCell::new(vec![]));
    let failure = Rc::new(RefCell::new(None));
    // The warmup writes the venues' certified answers back, which needs a catalog
    let catalog = tempfile::tempdir().unwrap();
    let config = LiveNodeConfig {
        environment: Environment::Live,
        trader_id: TraderId::from("OPTIONS-001"),
        load_state: false,
        save_state: false,
        catalogs: vec![DataCatalogConfig::new(
            catalog.path().to_str().unwrap().to_string(),
            None,
            None,
        )],
        cache: Some(warmup.cache_config().unwrap()),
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
                    venues: Some(vec!["GLBX".to_string()]),
                },
            )
            .unwrap()
            .build()
            .unwrap();
        node.add_actor(Reading {
            core: DataActorCore::new(DataActorConfig::default()),
            rotator: Rotator::live(vec![series]),
            warmup,
            subscriptions: Subscriptions::new(vec![], vec![], vec![]).live(),
            rotated: Rc::clone(&rotated),
            failure: Rc::clone(&failure),
        })
        .unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(30), node.run()).await;
        node.dispose();
    });
    Ran {
        asked: Rc::try_unwrap(asked).unwrap().into_inner(),
        rotated: rotated.take(),
        failure: failure.take(),
        front_expiry: Timestamp::from(front),
    }
}

fn ids(ids: &[&str]) -> Vec<InstrumentId> {
    ids.iter().map(|&id| InstrumentId::from(id)).collect()
}

/// The strategy asks IB's client for OG's chain once, and starts once it answers: the warmup asks
/// LSE's client for the hour's trades of each member of the set and of the future it sits on, and
/// the strategy subscribes to them. As the front expiry passes, its options are dropped and the
/// next expiry's, on another future, subscribed.
#[rstest]
fn a_live_series_reads_the_contracts_its_definitions_client_lists_and_rotates_at_the_expiry() {
    let ran = run(|front, next| {
        vec![
            option("OGF27 C3700.GLBX", "GCG27", front),
            option("OGF27 P3700.GLBX", "GCG27", front),
            option("OGG27 C3700.GLBX", "GCJ27", next),
            future("GCG27.GLBX", next),
            future("GCJ27.GLBX", UnixNanos::from(next.as_u64() + DAY_NS)),
        ]
    });

    assert_eq!(ran.failure, None);
    let [(venue, params)] = <[_; 1]>::try_from(ran.asked.definitions).unwrap();
    assert_eq!(venue, Some(Venue::new("GLBX")));
    assert_eq!(params["ib_contracts"][0]["symbol"], "GC");
    let mut warmed = ran.asked.trades.clone();
    warmed.sort();
    let hour = Some(SignedDuration::from_hours(1));
    assert_eq!(
        warmed,
        [
            (InstrumentId::from("GCG27.GLBX"), hour),
            (InstrumentId::from("OGF27 C3700.GLBX"), hour),
            (InstrumentId::from("OGF27 P3700.GLBX"), hour),
        ]
    );
    assert_eq!(
        ran.asked.subscribed,
        ids(&[
            "OGF27 C3700.GLBX",
            "OGF27 P3700.GLBX",
            "GCG27.GLBX",
            "OGG27 C3700.GLBX",
            "GCJ27.GLBX",
        ])
    );
    // The node's stop then drops the rest
    assert!(
        ran.asked.unsubscribed.starts_with(&ids(&[
            "OGF27 C3700.GLBX",
            "OGF27 P3700.GLBX",
            "GCG27.GLBX"
        ])),
        "{:?}",
        ran.asked.unsubscribed
    );
    assert_eq!(ran.rotated, [ran.front_expiry]);
}

/// The client lists none of the series' product's contracts, so the start is refused naming it,
/// and nothing is warmed or subscribed.
#[rstest]
fn a_series_whose_product_its_client_lists_nothing_of_is_refused_at_the_start_unread() {
    let ran = run(|front, _| vec![option("OG1F27 C3700.GLBX", "GCG27", front)]);

    let failure = ran.failure.expect("the start refused");
    assert!(failure.contains("OG"), "{failure}");
    assert_eq!(ran.asked.definitions.len(), 1);
    assert!(ran.asked.trades.is_empty() && ran.asked.subscribed.is_empty());
}

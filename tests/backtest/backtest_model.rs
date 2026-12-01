//! A strategy trades on its models (`model::handle`). The probe of `common::dataset` decides every
//! hour on the last mid of IC's gold, using the models of a store. The tests cover three cases:
//! - On baseline long models, each predicting its own R whatever the row, each decision's level
//!   names the model it used: the latest valid at or before it.
//! - A LightGBM model published as a train would, then reloaded in the node, predicts on its probe
//!   rows exactly as when fitted. One splitting on the payoff features alone predicts on every
//!   decision as on the dataset's row for it.
//! - On the hand-worked quotes (`backtest_targets`), each trade of a model of either side realizes
//!   the P&L its dataset row recorded for that side.

use std::{any::Any, cell::RefCell, path::Path, rc::Rc};

use helix_trader::{
    model::{
        config::{Level, Margins, ModelConfig, SideMargin},
        dataset::DatasetRow,
        decide::DecisionRule,
        learner::{LearnerConfig, LightGbmConfig, TrainingSet},
        store::{Probe, StoredModel},
        targets::{BracketSpec, Distance, Exit, Side, Target, TargetConfig},
    },
    strategy::risk::R,
};
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    messages::execution::TradingCommand,
    msgbus::{self, BusTap, Endpoint, MStr, MessagingSwitchboard, Topic},
};
use nautilus_core::UnixNanos;
use nautilus_model::types::{Money, Price};
use rstest::rstest;
use rust_decimal::Decimal;

use crate::{
    backtest_targets::hand_worked_quotes,
    common::{
        dataset::{
            baseline_of, blueprint, config, features, hourly_trades, model_set, r, replay_of,
            requirements, target, trade, walk, with_margins,
        },
        ic,
    },
};

/// The last hours before a train time that a hand-fitted model is not fitted on, but probed and
/// traded on from their start.
const HELD_OUT: SignedDuration = SignedDuration::from_hours(12);

fn publish(models: &Path, config: &ModelConfig, valid_from: Timestamp, model: StoredModel) {
    blueprint(features(), config.clone())
        .model_store(models)
        .unwrap()
        .publish(&model_set(valid_from, model, None))
        .unwrap();
}

/// Decisions are hourly from midnight of the 21st to 06:00. Models are valid from 02:00, 04:00,
/// 04:30 and 09:00 (after the run), so nothing trades before 02:00.
#[rstest]
fn each_decision_uses_the_latest_model_valid_at_or_before_it() {
    let catalog = walk(
        ic::at("00:00:00") - SignedDuration::from_hours(1),
        ic::at("07:00:00"),
    );
    let models = tempfile::tempdir().unwrap();
    let mut config = with_margins(
        hourly_trades(),
        Margins {
            long: Some(SideMargin::AtLeast(R::new(0.0))),
            short: None,
        },
    );
    config.levels.primary.learner = LearnerConfig::Baseline {};

    for (valid_from, tenths) in [
        ("02:00:00", 7),
        ("04:00:00", 8),
        ("04:30:00", 9),
        ("09:00:00", 9),
    ] {
        publish(
            models.path(),
            &config,
            ic::at(valid_from),
            baseline_of(&features(), &config, Side::Long, tenths),
        );
    }

    let record = trade(
        &catalog,
        ic::at("00:00:00"),
        ic::at("06:30:00"),
        &config,
        models.path(),
    );

    let decisions: Vec<UnixNanos> = record.rows.iter().map(|row| row.ts_event).collect();
    let hour = |h: &str| UnixNanos::from(ic::at(&format!("{h}:00:00.010")));
    assert_eq!(
        decisions,
        ["00", "01", "02", "03", "04", "05", "06"].map(hour)
    );
    let levels: Vec<(UnixNanos, f64)> = record
        .trades
        .iter()
        .map(|(time, trade)| (*time, trade.level))
        .collect();
    assert_eq!(
        levels,
        [
            (hour("02"), r(7)),
            (hour("03"), r(7)),
            (hour("04"), r(8)),
            (hour("05"), r(9)),
            (hour("06"), r(9)),
        ]
    );
}

/// The model is fitted on the long's rows of the 72 hours before t (16:00 of the 25th) but the last
/// 12, and published straight, as the walk has no edge for a train to publish. The mids fall on
/// both sides of the split, so the probes fall in different leaves.
#[rstest]
fn a_reloaded_model_predicts_in_the_node_as_its_probes() {
    let catalog = walk(
        ic::at("00:00:00") - SignedDuration::from_hours(1),
        ic::at("00:00:00") + SignedDuration::from_hours(115),
    );
    let models = tempfile::tempdir().unwrap();
    let t = ic::at("00:00:00") + SignedDuration::from_hours(112);
    let learner = LearnerConfig::LightGbm(
        LightGbmConfig::builder()
            .num_iterations(20)
            .min_sum_hessian_in_leaf(20.0)
            .build(),
    );
    let mut config = with_margins(
        hourly_trades(),
        Margins {
            long: Some(SideMargin::Any),
            short: None,
        },
    );
    config.levels.primary.learner = learner.clone();
    config.levels.primary.window = SignedDuration::from_hours(72);
    let primary = &config.levels.primary;
    let holdout = t - HELD_OUT;
    let rows = std::thread::scope(|scope| {
        scope
            .spawn(|| replay_of(&catalog, features(), &config, t - primary.window, t).unwrap())
            .join()
            .unwrap()
    });
    let (fitted, held_out): (Vec<_>, Vec<_>) = rows
        .iter()
        .filter(|row| row.settled_at <= UnixNanos::from(t))
        .map(DatasetRow::of)
        .partition(|row| row.ts_event < UnixNanos::from(holdout));
    let primary = features().level(Level::Primary);
    let long = |row: &DatasetRow| primary.side_row(&row.features, row.payoffs().long);
    let set = TrainingSet::new(
        5,
        fitted.iter().flat_map(long).collect(),
        fitted
            .iter()
            .map(|row| row.long_pnl / row.long_unit)
            .collect(),
    )
    .unwrap();
    let fitted = learner.fit(&set).unwrap();
    let mut model = baseline_of(&features(), &config, Side::Long, 5);
    model.manifest.learner = learner;
    model.manifest.probes = held_out
        .iter()
        .map(|row| Probe {
            row: long(row),
            prediction: fitted.predict(&long(row)).unwrap(),
        })
        .collect();
    model.model = fitted.save().unwrap();
    publish(models.path(), &config, holdout, model.clone());

    let record = trade(&catalog, holdout, t, &config, models.path());

    let probes = &model.manifest.probes;
    let mut predictions: Vec<u64> = probes.iter().map(|p| p.prediction.to_bits()).collect();
    predictions.sort_unstable();
    predictions.dedup();
    assert!(predictions.len() > 1, "{probes:?}");

    for probe in probes {
        // The decision whose mid is the probe's first feature
        let row = record
            .rows
            .iter()
            .find(|row| row.features[..] == probe.row[..1])
            .unwrap_or_else(|| panic!("no decision on the probe {probe:?}"));
        let (_, trade) = record
            .trades
            .iter()
            .find(|(time, _)| *time == row.ts_event)
            .unwrap_or_else(|| panic!("no prediction at {}", row.ts_event));
        assert_eq!(
            trade.level.to_bits(),
            probe.prediction.to_bits(),
            "{probe:?}"
        );
    }
}

/// A decision reads each side's row as the dataset holds it: the decision's features, then the
/// side's payoff features. The model's mid is zeroed, so its trees split on the payoff features
/// alone (whether the take profit's R is above its median).
#[rstest]
fn a_decision_reads_each_sides_row_as_its_dataset_row_holds_it() {
    let catalog = walk(
        ic::at("00:00:00") - SignedDuration::from_hours(1),
        ic::at("00:00:00") + SignedDuration::from_hours(115),
    );
    let models = tempfile::tempdir().unwrap();
    let t = ic::at("00:00:00") + SignedDuration::from_hours(112);
    let learner = LearnerConfig::LightGbm(
        LightGbmConfig::builder()
            .num_iterations(20)
            .min_sum_hessian_in_leaf(20.0)
            .build(),
    );
    // Every decision a long, to record its prediction
    let mut config = with_margins(
        hourly_trades(),
        Margins {
            long: Some(SideMargin::Any),
            short: None,
        },
    );
    config.levels.primary.learner = learner.clone();
    config.levels.primary.window = SignedDuration::from_hours(72);
    let primary = &config.levels.primary;
    let holdout = t - HELD_OUT;
    let rows: Vec<DatasetRow> = std::thread::scope(|scope| {
        scope
            .spawn(|| replay_of(&catalog, features(), &config, t - primary.window, t).unwrap())
            .join()
            .unwrap()
    })
    .iter()
    .map(DatasetRow::of)
    .collect();

    // A long's row: the mid, then its take profit's R, its stop's nominal loss, its spread and its
    // commission
    let long_rows: Vec<Vec<f64>> = rows
        .iter()
        .map(|row| {
            features()
                .level(Level::Primary)
                .side_row(&row.features, row.payoffs().long)
        })
        .collect();
    let mut take_profits: Vec<f64> = long_rows.iter().map(|row| row[1]).collect();
    take_profits.sort_by(f64::total_cmp);
    let median = take_profits[take_profits.len() / 2];
    let set = TrainingSet::new(
        5,
        long_rows
            .iter()
            .flat_map(|row| [0.0, row[1], row[2], row[3], row[4]])
            .collect(),
        long_rows
            .iter()
            .map(|row| f64::from(u8::from(row[1] > median)))
            .collect(),
    )
    .unwrap();
    let fitted = learner.fit(&set).unwrap();
    let mut model = baseline_of(&features(), &config, Side::Long, 5);
    model.manifest.learner = learner;
    model.manifest.probes.clear();
    model.model = fitted.save().unwrap();
    publish(models.path(), &config, holdout, model);

    let record = trade(&catalog, holdout, t, &config, models.path());

    let mut read = vec![];

    for (time, decision) in &record.trades {
        let Some(row) = rows.iter().find(|row| row.ts_event == *time) else {
            continue;
        };
        let expected = fitted
            .predict(
                &features()
                    .level(Level::Primary)
                    .side_row(&row.features, row.payoffs().long),
            )
            .unwrap();
        assert_eq!(
            decision.level.to_bits(),
            expected.to_bits(),
            "at {time}: {decision:?}, the dataset's {row:?}"
        );
        read.push(expected.to_bits());
    }
    assert!(read.len() >= 6, "{} decisions with a row", read.len());
    read.sort_unstable();
    read.dedup();
    assert!(read.len() > 1, "{read:?}");
}

/// The hand-worked bracket of `backtest_targets`: 7.5 bps of the decision's mid on both sides,
/// closing after 45 minutes, trading `side` alone at every decision.
pub(crate) fn hand_worked(side: Side) -> ModelConfig {
    let traded = Some(SideMargin::Any);
    let margins = match side {
        Side::Long => Margins {
            long: traded,
            short: None,
        },
        Side::Short => Margins {
            long: None,
            short: traded,
        },
    };
    let bps = Distance::BasisPoints(Decimal::new(75, 1));
    let mut config = with_margins(config(), margins);
    config.levels.primary.learner = LearnerConfig::Baseline {};
    ModelConfig {
        target: TargetConfig {
            spec: Target::builder()
                .bracket(BracketSpec {
                    take_profit: bps,
                    stop: bps,
                    atr: None,
                })
                .limit(SignedDuration::from_mins(45))
                .build(),
            ..target()
        },
        ..config
    }
}

/// Observes the bracket commands before the venue fills one leg and cancels the other, as a fill
/// price alone cannot identify a stop.
#[derive(Default)]
struct BracketSubmissions(RefCell<Vec<(UnixNanos, Price, Price)>>);

impl BusTap for BracketSubmissions {
    fn on_publish(&self, _: MStr<Topic>, _: &dyn Any) {}

    fn on_send(&self, endpoint: MStr<Endpoint>, message: &dyn Any) {
        if endpoint == MessagingSwitchboard::risk_engine_queue_execute()
            && let Some(TradingCommand::SubmitOrderList(list)) = message.downcast_ref()
        {
            let stop = list
                .order_inits
                .iter()
                .find_map(|o| o.trigger_price)
                .unwrap();
            let take = list.order_inits.iter().find_map(|o| o.price).unwrap();
            self.0.borrow_mut().push((list.ts_init, stop, take));
        }
    }
}

/// The quarter hours ending at 10:00 and 10:15 give a two-bar simple ATR of 3. The spike after
/// 10:15 makes the forming bar's range 10, yet at 10:16 the distance is still 3 around the new
/// 4010.10 mid.
#[rstest]
fn minute_decisions_label_and_submit_brackets_on_completed_quarter_hours() {
    let mut config = hand_worked(Side::Long);
    config.decision = DecisionRule::Every(SignedDuration::from_mins(1));
    config.target.spec = toml::from_str(
        r#"
        limit = "45s"
        [bracket]
        take_profit = { atr = 1 }
        stop = { atr = 1 }
        atr = { period = 2, ma_type = "SIMPLE", bar_interval = "15m" }
    "#,
    )
    .unwrap();
    let (from, to) = (ic::at("09:45:00"), ic::at("10:16:40"));
    let quotes = [
        ("09:45:01", "4000.00", "4000.20"),
        ("09:50:00", "4002.00", "4002.20"),
        ("09:59:30", "4000.00", "4000.20"),
        ("10:05:00", "4004.00", "4004.20"),
        ("10:13:30", "4000.00", "4000.20"),
        ("10:14:59", "4000.00", "4000.20"),
        ("10:15:30", "4010.00", "4010.20"),
        ("10:16:30", "4006.90", "4007.10"),
        ("10:16:40", "4006.90", "4007.10"),
    ];
    let catalog = ic::catalog_of(
        quotes.map(|(t, b, a)| ic::quote(ic::at(t), b, a)).to_vec(),
        from,
        to,
    );
    let rows = std::thread::scope(|scope| {
        scope
            .spawn(|| replay_of(&catalog, features(), &config, from, to))
            .join()
            .unwrap()
            .unwrap()
    });
    let models = tempfile::tempdir().unwrap();
    publish(
        models.path(),
        &config,
        ic::at("10:15:00"),
        baseline_of(&features(), &config, Side::Long, 8),
    );
    let submitted = Rc::new(BracketSubmissions::default());
    msgbus::set_bus_tap(submitted.clone());
    trade(&catalog, from, to, &config, models.path());
    msgbus::clear_bus_tap();

    let ns = |time| UnixNanos::from(ic::at(time));
    let close = ns("10:15:00.010");
    let between = ns("10:16:00.010");
    let unit = Money::from("3 USD");
    let outcomes: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.decision.ts_event,
                row.settled_at,
                row.outcomes.long.exit,
                row.outcomes.short.exit,
                row.outcomes.long.unit,
                row.outcomes.short.unit,
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            (
                close,
                ns("10:15:30"),
                Exit::TakeProfit,
                Exit::Stop,
                unit,
                unit
            ),
            (
                between,
                ns("10:16:30"),
                Exit::Stop,
                Exit::TakeProfit,
                unit,
                unit
            ),
        ]
    );
    assert_eq!(
        submitted.0.take(),
        [
            (close, Price::from("3997.10"), Price::from("4003.10")),
            (between, Price::from("4007.10"), Price::from("4013.10")),
        ]
    );
}

/// Both minutes buy and sell one ounce in the dataset. In execution, the constant long signal waits
/// for the rise that settles 10:00, not the five-minute limit, to be eligible again at 10:02.
#[rstest]
fn overlapping_decisions_settle_independently_but_executable_entries_wait_until_flat() {
    let mut config = hand_worked(Side::Long);
    config.decision = DecisionRule::Every(SignedDuration::from_mins(1));
    config.target.spec.limit = SignedDuration::from_mins(5);
    config.validate(&requirements()).unwrap();

    let (from, to) = (ic::at("09:59:59"), ic::at("10:02:01"));
    let quotes = [
        ("09:59:59", "4000.00", "4000.20"),
        ("10:01:00", "4001.00", "4001.20"),
        ("10:01:10", "3998.00", "3998.20"),
        ("10:01:20", "3997.80", "3998.00"),
        ("10:01:30", "4003.20", "4003.40"),
        ("10:02:01", "4003.20", "4003.40"),
    ];
    let catalog = ic::catalog_of(
        quotes.map(|(t, b, a)| ic::quote(ic::at(t), b, a)).to_vec(),
        from,
        to,
    );
    let rows = std::thread::scope(|scope| {
        scope
            .spawn(|| replay_of(&catalog, features(), &config, from, to))
            .join()
            .unwrap()
            .unwrap()
    });
    let ns = |t| UnixNanos::from(ic::at(t));
    let outcomes: Vec<_> = rows
        .iter()
        .map(|row| {
            let side = |o: helix_trader::model::targets::Outcome| (o.exit, o.pnl);
            (
                row.decision.ts_event,
                row.settled_at,
                side(row.outcomes.long),
                side(row.outcomes.short),
            )
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            (
                ns("10:01:00.010"),
                ns("10:01:20"),
                (Exit::Stop, Money::from("-3.44 USD")),
                (Exit::TakeProfit, Money::from("2.66 USD"))
            ),
            (
                ns("10:00:00.010"),
                ns("10:01:30"),
                (Exit::TakeProfit, Money::from("2.66 USD")),
                (Exit::Stop, Money::from("-3.64 USD"))
            ),
        ]
    );

    let models = tempfile::tempdir().unwrap();
    publish(
        models.path(),
        &config,
        from,
        baseline_of(&features(), &config, Side::Long, 8),
    );
    let record = trade(&catalog, from, to, &config, models.path());
    let entries: Vec<_> = record.entries.iter().map(|entry| entry.0).collect();
    assert_eq!(entries, [ns("10:00:00.010"), ns("10:02:00.010")]);
}

/// The hand-worked quotes have a dip at 09:20, a spike at 10:45:00.010, and a rise from 11:20.
/// Over 08:30 to 12:30, a model of one side trades every decision on its bracket. The 12:00 trade
/// is still open at the end, and its row is unsettled.
#[rstest]
fn a_model_strategy_realizes_per_trade_the_pnl_its_dataset_row_recorded() {
    let catalog = ic::catalog_of(hand_worked_quotes(), ic::at("08:00:00"), ic::at("13:00:00"));
    let (from, to) = (ic::at("08:30:00"), ic::at("12:30:00"));
    let decision = |hour: &str| UnixNanos::from(ic::at(&format!("{hour}:00:00.010")));
    let rows = std::thread::scope(|scope| {
        scope
            .spawn(|| replay_of(&catalog, features(), &hand_worked(Side::Long), from, to))
            .join()
            .unwrap()
            .unwrap()
    });

    for (side, pnls) in [
        (Side::Long, ["-3.64 USD", "2.66 USD", "0.56 USD"]),
        (Side::Short, ["2.66 USD", "-3.64 USD", "-1.44 USD"]),
    ] {
        let config = hand_worked(side);
        let models = tempfile::tempdir().unwrap();
        publish(
            models.path(),
            &config,
            from,
            baseline_of(&features(), &config, side, 8),
        );
        let record = std::thread::scope(|scope| {
            scope
                .spawn(|| trade(&catalog, from, to, &config, models.path()))
                .join()
                .unwrap()
        });

        let expected: Vec<(UnixNanos, Money)> = ["09", "10", "11"]
            .into_iter()
            .zip(pnls)
            .map(|(hour, pnl)| (decision(hour), Money::from(pnl)))
            .collect();
        let recorded: Vec<(UnixNanos, Money)> = rows
            .iter()
            .map(|row| {
                let outcome = match side {
                    Side::Long => row.outcomes.long,
                    Side::Short => row.outcomes.short,
                };
                (row.decision.ts_event, outcome.pnl)
            })
            .collect();
        assert_eq!(recorded, expected, "{side:?}");
        assert_eq!(record.closed, expected, "{side:?}");
    }
}

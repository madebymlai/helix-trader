use std::str::FromStr;

use jiff::Timestamp;
use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    timer::{TimeEvent, TimeEventCallback},
};
use nautilus_core::UUID4;
use nautilus_indicators::average::MovingAverageType;
use nautilus_model::{
    data::NautilusDataType,
    enums::AggressorSide,
    identifiers::{Symbol, TradeId, TraderId, Venue},
    instruments::{
        CryptoPerpetual, InstrumentAny,
        stubs::{audusd_sim, btcusd_bybit, default_fx_ccy},
    },
    types::Currency,
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use rstest::rstest;

use super::*;
use crate::{
    model::{
        blueprint::ModelBlueprint,
        config::ModelConfig,
        dataset::DatasetRow,
        deciding::testing::{self, GOLD, gold},
        features::testing::last_mid,
    },
    strategy::requirements::TickSeries,
};

/// Reads a setter's sides alone, at no time, for the targets of no `realized_vol` label.
trait SidesAt {
    fn sides_at<S>(&self, strategy: &S) -> anyhow::Result<Result<PerSide<SideTarget>, NoTarget>>
    where
        S: DataActor + DataActorNative;
}

impl SidesAt for TargetSetter {
    fn sides_at<S>(&self, strategy: &S) -> anyhow::Result<Result<PerSide<SideTarget>, NoTarget>>
    where
        S: DataActor + DataActorNative,
    {
        Ok(self
            .at(strategy, UnixNanos::default())?
            .map(|targets| targets.sides))
    }
}

fn every(minutes: i64) -> DecisionRule {
    DecisionRule::Every(SignedDuration::from_mins(minutes))
}

fn rule() -> DecisionRule {
    every(15)
}

fn exits_of_config() -> BracketSpec {
    BracketSpec {
        take_profit: Distance::BasisPoints(Decimal::from(20)),
        stop: Distance::Atr(Decimal::new(15, 1)),
        atr: Some(atr_of(14)),
    }
}

fn risk() -> Risk {
    "0.3%".parse().unwrap()
}

fn venue_of(commission: Commission) -> DatasetVenue {
    DatasetVenue {
        commission,
        balance: Money::from("100000 USD"),
        latency: None,
    }
}

fn config() -> TargetConfig {
    TargetConfig::builder()
        .instrument_id(InstrumentId::from(GOLD))
        .risk(risk())
        .spec(Target {
            bracket: Some(exits_of_config()),
            limit: SignedDuration::from_hours(2),
            atr: None,
        })
        .build()
}

fn of(spec: Target) -> TargetConfig {
    TargetConfig { spec, ..config() }
}

fn bracket() -> Target {
    config().spec
}

fn exiting(exits: BracketSpec) -> Target {
    Target {
        bracket: Some(exits),
        ..bracket()
    }
}

fn time_only(limit: SignedDuration) -> TargetConfig {
    of(Target::builder().limit(limit).atr(DEFAULT_ATR).build())
}

fn atr_of(period: usize) -> TargetAtrConfig {
    AtrArgs {
        period,
        ..DEFAULT_ATR
    }
    .into()
}

fn in_bps(take_profit: i64, stop: i64) -> Target {
    exiting(BracketSpec {
        take_profit: Distance::BasisPoints(Decimal::from(take_profit)),
        stop: Distance::BasisPoints(Decimal::from(stop)),
        atr: None,
    })
}

#[rstest]
fn a_target_atr_naming_its_bar_type_is_refused_at_load() {
    let toml = r#"
        limit = "2h"
        [bracket]
        take_profit = { atr = 2 }
        stop = { atr = 1.5 }
        atr = { bar_type = "XAUUSD.ICMARKETS-1-MINUTE-MID-INTERNAL", period = 14 }
    "#;

    let err = toml::from_str::<Target>(toml).unwrap_err();

    assert!(err.to_string().contains("bar_type"), "{err}");
}

fn reading(ticks: &[&str], bar_types: &[&str]) -> DataRequirements {
    DataRequirements {
        bar_types: bar_types
            .iter()
            .map(|&bar_type| BarType::from(bar_type))
            .collect(),
        ticks: ticks
            .iter()
            .map(|data| TickSeries {
                data: NautilusDataType::from_str(data).unwrap(),
                instrument_id: InstrumentId::from(GOLD),
            })
            .collect(),
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::ZERO,
    }
}

fn quotes() -> DataRequirements {
    reading(&["quotes"], &[])
}

fn atr_bars(config: &TargetConfig, rule: DecisionRule) -> Option<(String, usize)> {
    atr_bars_reading(config, rule, &quotes())
}

fn atr_bars_reading(
    config: &TargetConfig,
    rule: DecisionRule,
    requirements: &DataRequirements,
) -> Option<(String, usize)> {
    config
        .atr_bars(rule, requirements)
        .unwrap()
        .map(|atr| (atr.bar_type.to_string(), atr.args.period))
}

fn atr_bar_type(rule: DecisionRule, requirements: &DataRequirements) -> String {
    atr_bars_reading(&config(), rule, requirements).unwrap().0
}

fn atr_refused(rule: DecisionRule, requirements: &DataRequirements) -> String {
    assert!(Targets::new(config(), rule, requirements, &venue_of(commission())).is_err());
    format!("{:#}", config().validate(rule, requirements).unwrap_err())
}

/// On bars alone, the ATR's bars are composite bars of the cadence, built from the longest
/// source bars whose length divides it, so each bar takes the fewest source bars.
#[rstest]
#[case::quarters(quotes(), every(15), "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL")]
#[case::hours(quotes(), every(60), "XAUUSD.ICMARKETS-1-HOUR-MID-INTERNAL")]
#[case::two_hours(quotes(), every(120), "XAUUSD.ICMARKETS-2-HOUR-MID-INTERNAL")]
#[case::days(quotes(), every(24 * 60), "XAUUSD.ICMARKETS-1-DAY-MID-INTERNAL")]
#[case::bars_of_quotes(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-BID-INTERNAL"]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
)]
#[case::quotes_and_trades(
    reading(&["trades", "quotes"], &[]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
)]
#[case::trades(
    reading(&["trades"], &[]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-LAST-INTERNAL"
)]
#[case::bars_of_trades(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL"]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-LAST-INTERNAL"
)]
#[case::source_bars(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"]),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-LAST-INTERNAL@1-MINUTE-EXTERNAL"
)]
#[case::source_bars_hourly(
    reading(&[], &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"]),
    every(60),
    "XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"
)]
#[case::longest_of_five_minutes(
    several_source_bars(),
    rule(),
    "XAUUSD.ICMARKETS-15-MINUTE-ASK-INTERNAL@5-MINUTE-EXTERNAL"
)]
#[case::longest_of_an_hour(
    several_source_bars(),
    every(120),
    "XAUUSD.ICMARKETS-2-HOUR-LAST-INTERNAL@1-HOUR-EXTERNAL"
)]
#[case::longest_of_a_minute(
    several_source_bars(),
    every(3),
    "XAUUSD.ICMARKETS-3-MINUTE-BID-INTERNAL@1-MINUTE-EXTERNAL"
)]
fn the_atr_is_on_the_instruments_prices_built_at_the_decision_cadence(
    #[case] requirements: DataRequirements,
    #[case] rule: DecisionRule,
    #[case] expected: &str,
) {
    assert_eq!(atr_bar_type(rule, &requirements), expected);
}

/// An interval under a minute is the ATR's own, as the decision cadence is refused, and its step is
/// in its largest whole unit.
#[rstest]
#[case::seconds(
    SignedDuration::from_secs(30),
    "XAUUSD.ICMARKETS-30-SECOND-MID-INTERNAL"
)]
#[case::milliseconds(
    SignedDuration::from_millis(250),
    "XAUUSD.ICMARKETS-250-MILLISECOND-MID-INTERNAL"
)]
fn an_atr_interval_under_a_minute_is_in_its_largest_whole_unit(
    #[case] interval: SignedDuration,
    #[case] expected: &str,
) {
    let target = of(toml::from_str(&format!(
        "limit = '2h'\natr = {{ period = 14, bar_interval = '{interval:#}' }}"
    ))
    .unwrap());

    let bars = atr_bars(&target, DecisionRule::Every(interval)).unwrap();

    assert_eq!(bars.0, expected);
}

#[rstest]
fn target_atr_interval_selects_its_own_longest_compatible_source() {
    let target =
        of(toml::from_str("limit = '2h'\natr = { period = 14, bar_interval = '15m' }").unwrap());
    let bars = atr_bars_reading(&target, every(1), &several_source_bars()).unwrap();

    assert_eq!(
        bars.0,
        "XAUUSD.ICMARKETS-15-MINUTE-ASK-INTERNAL@5-MINUTE-EXTERNAL"
    );
}

#[rstest]
#[case(45, false)]
#[case(40, false)]
#[case(75, true)]
fn explicit_atr_closes_after_the_decision_margin(#[case] millis: i64, #[case] safe: bool) {
    let target =
        of(toml::from_str("limit = '2h'\natr = { period = 1, bar_interval = '50ms' }").unwrap());
    let rule = DecisionRule::Every(SignedDuration::from_millis(millis));
    assert_eq!(target.validate(rule, &quotes()).is_ok(), safe);
}

fn several_source_bars() -> DataRequirements {
    reading(
        &[],
        &[
            "XAUUSD.ICMARKETS-1-HOUR-BID-INTERNAL@1-MINUTE-EXTERNAL",
            "XAUUSD.ICMARKETS-4-HOUR-ASK-INTERNAL@5-MINUTE-EXTERNAL",
            "XAUUSD.ICMARKETS-1-DAY-LAST-INTERNAL@1-HOUR-EXTERNAL",
        ],
    )
}

#[rstest]
#[case::hours(
    "XAUUSD.ICMARKETS-1-DAY-LAST-INTERNAL@1-HOUR-EXTERNAL",
    "XAUUSD.ICMARKETS-1-HOUR-LAST-EXTERNAL"
)]
#[case::ticks(
    "XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@100-TICK-EXTERNAL",
    "XAUUSD.ICMARKETS-100-TICK-LAST-EXTERNAL"
)]
fn an_atr_on_bars_alone_not_dividing_the_cadence_is_refused_naming_both(
    #[case] bar_type: &str,
    #[case] source: &str,
) {
    let err = atr_refused(rule(), &reading(&[], &[bar_type]));

    assert!(err.contains("15m"), "{err}");
    assert!(err.contains(source), "{err}");
}

#[rstest]
fn an_atr_on_an_instrument_the_strategy_reads_no_prices_of_is_refused() {
    let elsewhere = DataRequirements {
        bar_types: vec![BarType::from(
            "EURUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL",
        )],
        ticks: vec![
            TickSeries {
                data: NautilusDataType::QuoteTick,
                instrument_id: InstrumentId::from("EURUSD.ICMARKETS"),
            },
            TickSeries {
                data: NautilusDataType::OrderBookDepth,
                instrument_id: InstrumentId::from(GOLD),
            },
        ],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::ZERO,
    };

    let err = atr_refused(rule(), &elsewhere);

    assert!(err.contains(GOLD), "{err}");
    assert!(err.contains("model.target.bracket.atr"), "{err}");
    assert!(of(in_bps(20, 10)).validate(rule(), &elsewhere).is_ok());
    let time = time_only(SignedDuration::from_hours(1));
    let err = format!("{:#}", time.validate(rule(), &elsewhere).unwrap_err());
    assert!(err.contains(GOLD), "{err}");
    assert!(err.contains("model.target.atr"), "{err}");
}

/// An `atr` distance without an `atr` table has an ATR of 14 bars, Wilder's period.
#[rstest]
fn an_atr_distance_without_an_atr_table_has_an_atr_of_14_bars() {
    let default = of(exiting(BracketSpec {
        atr: None,
        ..exits_of_config()
    }));
    let overridden = of(exiting(BracketSpec {
        atr: Some(atr_of(20)),
        ..exits_of_config()
    }));

    assert!(default.validate(rule(), &quotes()).is_ok());
    assert_eq!(atr_bars(&default, rule()).unwrap().1, 14);
    assert_eq!(atr_bars(&overridden, rule()).unwrap().1, 20);
    assert_eq!(atr_bars(&of(in_bps(20, 10)), rule()), None);
}

fn refused_alone(config: &TargetConfig) -> (String, String) {
    match config.validate(rule(), &quotes()).unwrap_err() {
        ConfigError::InvalidValue { field, reason } => (field, reason),
        err => panic!("not one invalid value: {err:?}"),
    }
}

fn blueprint(target: TargetConfig) -> anyhow::Result<ModelBlueprint> {
    ModelBlueprint::new(
        StrategyId::from("TARGETS-001"),
        last_mid(InstrumentId::from(GOLD)).build().unwrap(),
        ModelConfig {
            decision: rule(),
            target,
            ..testing::config()
        },
        quotes(),
    )
}

#[rstest]
fn an_atr_table_beside_a_bracket_is_refused_under_the_targets() {
    let config = of(Target {
        atr: Some(DEFAULT_ATR.into()),
        ..bracket()
    });

    let (field, reason) = refused_alone(&config);

    assert_eq!(field, "model.target.atr");
    assert!(reason.contains("bracket"), "{reason}");
}

/// Nautilus builds only bars whose step divides the next unit (`BarSpecification::new_checked`).
#[rstest]
#[case::ninety_minutes(90, "1h 30m")]
#[case::seven_minutes(7, "7m")]
fn an_atr_on_a_cadence_nautilus_builds_no_bars_of_is_refused(
    #[case] minutes: i64,
    #[case] cadence: &str,
) {
    let err = format!(
        "{:#}",
        config().validate(every(minutes), &quotes()).unwrap_err()
    );

    assert!(err.contains(&format!("cadence {cadence}")), "{err}");
}

#[rstest]
fn a_bracket_and_a_time_only_target_are_valid() {
    assert!(config().validate(rule(), &quotes()).is_ok());
    assert!(
        time_only(SignedDuration::from_hours(1))
            .validate(rule(), &quotes())
            .is_ok()
    );
}

#[rstest]
#[case::stop_of_no_atr(
    of(exiting(BracketSpec {
        stop: Distance::Atr(Decimal::ZERO),
        ..exits_of_config()
    })),
    "model.target.bracket"
)]
#[case::bracket_of_no_limit(
    of(Target {
        limit: SignedDuration::ZERO,
        ..bracket()
    }),
    "model.target.limit"
)]
#[case::time_only_of_a_negative_limit(
    time_only(SignedDuration::from_mins(-5)),
    "model.target.limit"
)]
fn a_distance_or_a_limit_not_positive_is_refused_under_its_field(
    #[case] config: TargetConfig,
    #[case] field: &str,
) {
    let (refused, _) = refused_alone(&config);
    let err = format!("{:#}", blueprint(config).unwrap_err());

    assert_eq!(refused, field);
    assert!(err.contains(field), "{err}");
}

/// Nautilus' `AverageTrueRange::new` panics on arguments it refuses. Validating builds the ATR, so
/// the load stops there.
#[rstest]
#[should_panic(expected = "period")]
fn an_atr_of_no_bars_panics_as_validated() {
    let config = of(exiting(BracketSpec {
        atr: Some(atr_of(0)),
        ..exits_of_config()
    }));
    let _ = config.validate(rule(), &quotes());
}

fn half_point() -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from("HALF-PERP.TEST"))
            .raw_symbol(Symbol::from("HALF-PERP"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDT())
            .settlement_currency(Currency::USDT())
            .is_inverse(false)
            .price_precision(1)
            .size_precision(0)
            .price_increment(Price::from("0.5"))
            .size_increment(Quantity::from(1))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(1))
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .unwrap(),
    )
}

fn exits(target: Target, reference: &str, atr: Option<f64>) -> [(String, String); 2] {
    let reference = Decimal::from_str_exact(reference).unwrap();
    let exits = super::exits(target.bracket.unwrap(), &half_point(), reference, atr)
        .unwrap()
        .expect("exits off the reference");
    [exits.long, exits.short].map(|bracket| {
        (
            bracket.take_profit.to_string(),
            bracket.stop_loss.to_string(),
        )
    })
}

/// Each exit lands on the nearest half-point tick, and a tie goes away from the reference.
#[rstest]
#[case::basis_points_on_and_below_a_half_tick(
    in_bps(10, 12),
    None,
    [("1001.0", "999.0"), ("999.0", "1001.0")]
)]
#[case::basis_points_above_a_half_tick(
    in_bps(13, 10),
    None,
    [("1001.5", "999.0"), ("998.5", "1001.0")]
)]
#[case::a_tie_between_two_ticks(
    exiting(BracketSpec {
        take_profit: Distance::BasisPoints(Decimal::new(125, 1)),
        stop: Distance::BasisPoints(Decimal::from(10)),
        atr: None,
    }),
    None,
    [("1001.5", "999.0"), ("998.5", "1001.0")]
)]
#[case::multiples_of_the_atr(
    exiting(BracketSpec {
        take_profit: Distance::Atr(Decimal::new(15, 1)),
        stop: Distance::Atr(Decimal::from(2)),
        ..exits_of_config()
    }),
    Some(2.1),
    [("1003.0", "996.0"), ("997.0", "1004.0")]
)]
fn exits_are_their_distances_from_the_reference_on_the_nearest_tick(
    #[case] target: Target,
    #[case] atr: Option<f64>,
    #[case] expected: [(&str, &str); 2],
) {
    assert_eq!(
        exits(target, "1000.0", atr),
        expected.map(|(take_profit, stop)| (take_profit.to_string(), stop.to_string()))
    );
}

/// A tiny ATR of 0.1 on half-point ticks from 1000.0. An exit on the decision's price is no
/// distance, so P&L in R has no stop to measure by.
#[rstest]
fn an_exit_rounding_onto_the_reference_gives_no_exits() {
    let exits_of = |take_profit: Decimal, stop: Decimal| {
        let bracket = BracketSpec {
            take_profit: Distance::Atr(take_profit),
            stop: Distance::Atr(stop),
            atr: None,
        };
        super::exits(bracket, &half_point(), Decimal::from(1000), Some(0.1)).unwrap()
    };

    assert_eq!(exits_of(Decimal::from(10), Decimal::ONE), None);
    assert_eq!(exits_of(Decimal::new(15, 1), Decimal::from(10)), None);
    assert!(exits_of(Decimal::from(10), Decimal::from(10)).is_some());
}

fn config_atr(change: impl FnOnce(&mut AtrArgs)) -> TargetConfig {
    let mut atr = atr_of(14);
    change(&mut atr.args);
    of(exiting(BracketSpec {
        atr: Some(atr),
        ..exits_of_config()
    }))
}

#[rstest]
#[case::risk(TargetConfig {
    risk: "0.4%".parse().unwrap(),
    ..config()
})]
#[case::take_profit_in_bps(of(exiting(BracketSpec {
    take_profit: Distance::BasisPoints(Decimal::from(21)),
    ..exits_of_config()
})))]
#[case::take_profit_in_atrs(of(exiting(BracketSpec {
    take_profit: Distance::Atr(Decimal::from(20)),
    ..exits_of_config()
})))]
#[case::stop(of(exiting(BracketSpec {
    stop: Distance::Atr(Decimal::from(2)),
    ..exits_of_config()
})))]
#[case::atr_period(config_atr(|atr| atr.period = 15))]
#[case::atr_moving_average(config_atr(|atr| atr.ma_type = Some(MovingAverageType::Simple)))]
#[case::atr_use_previous(config_atr(|atr| atr.use_previous = Some(false)))]
#[case::atr_value_floor(config_atr(|atr| atr.value_floor = Some(0.5)))]
#[case::limit(of(Target {
    limit: SignedDuration::from_hours(3),
    ..bracket()
}))]
fn the_fingerprint_changes_with_every_target_spec(#[case] changed: TargetConfig) {
    let base = last_mid(InstrumentId::from(GOLD))
        .build()
        .unwrap()
        .fingerprint();

    assert_eq!(
        fingerprint(base, &config(), None, rule(), &quotes()).unwrap(),
        fingerprint(base, &config(), None, rule(), &quotes()).unwrap()
    );
    assert_ne!(
        fingerprint(base, &config(), None, rule(), &quotes()).unwrap(),
        base
    );
    assert_ne!(
        fingerprint(base, &changed, None, rule(), &quotes()).unwrap(),
        fingerprint(base, &config(), None, rule(), &quotes()).unwrap()
    );
}

#[rstest]
fn a_time_only_and_a_bracket_target_of_one_limit_and_two_limits_are_keyed_apart() {
    let base = Fingerprint::default();
    let keyed = |config: &TargetConfig| fingerprint(base, config, None, rule(), &quotes()).unwrap();
    let limit = SignedDuration::from_hours(1);
    let time = time_only(limit);
    let with_exits = of(Target {
        limit,
        ..in_bps(20, 10)
    });

    assert_ne!(keyed(&time), keyed(&with_exits));
    assert_ne!(keyed(&time), keyed(&time_only(limit * 2)));
    assert_ne!(
        keyed(&with_exits),
        keyed(&of(Target {
            limit: limit * 2,
            ..in_bps(20, 10)
        }))
    );
    assert_eq!(keyed(&time), keyed(&time_only(limit)));
}

#[rstest]
#[case::bracket("[bracket]\ntake_profit = { bps = 20 }\nstop = { atr = 1.5 }\n[bracket.atr]")]
#[case::time_only("[atr]")]
fn dataset_fingerprint_keys_the_effective_target_atr_interval(#[case] table: &str) {
    let features = last_mid(InstrumentId::from(GOLD)).build().unwrap();
    let keyed = |interval: &str| {
        let spec =
            toml::from_str(&format!("limit = '2h'\n{table}\nperiod = 14\n{interval}")).unwrap();
        crate::model::dataset::fingerprint(
            &features,
            every(1),
            &of(spec),
            None,
            &quotes(),
            &venue_of(commission()),
        )
        .unwrap()
    };

    let omitted = keyed("");
    assert_eq!(omitted, keyed("bar_interval = '60s'"));
    assert_ne!(omitted, keyed("bar_interval = '15m'"));
}

#[rstest]
fn the_fingerprint_reads_the_atrs_default_period_as_written_out() {
    let base = last_mid(InstrumentId::from(GOLD))
        .build()
        .unwrap()
        .fingerprint();
    let default = of(exiting(BracketSpec {
        atr: None,
        ..exits_of_config()
    }));
    let written_out = of(exiting(BracketSpec {
        atr: Some(
            AtrArgs {
                period: 14,
                ma_type: Some(MovingAverageType::Wilder),
                use_previous: Some(true),
                value_floor: Some(0.0),
            }
            .into(),
        ),
        ..exits_of_config()
    }));

    assert_eq!(
        fingerprint(base, &default, None, rule(), &quotes()).unwrap(),
        fingerprint(base, &config(), None, rule(), &quotes()).unwrap()
    );
    assert_eq!(
        fingerprint(base, &written_out, None, rule(), &quotes()).unwrap(),
        fingerprint(base, &config(), None, rule(), &quotes()).unwrap()
    );
}

#[rstest]
fn a_time_only_targets_atr_changes_the_fingerprint() {
    let keyed = |period| {
        let time = of(Target::builder()
            .limit(SignedDuration::from_hours(1))
            .atr(atr_of(period))
            .build());
        fingerprint(Fingerprint::default(), &time, None, rule(), &quotes()).unwrap()
    };

    assert_ne!(keyed(14), keyed(15));
}

#[rstest]
fn the_source_of_the_atrs_bars_changes_the_fingerprint() {
    let base = Fingerprint::default();
    let keyed = |config: &TargetConfig, requirements: &DataRequirements| {
        fingerprint(base, config, None, rule(), requirements).unwrap()
    };
    let trades = reading(&["trades"], &[]);
    let bars = reading(
        &[],
        &["XAUUSD.ICMARKETS-1-HOUR-LAST-INTERNAL@1-MINUTE-EXTERNAL"],
    );

    assert_ne!(keyed(&config(), &quotes()), keyed(&config(), &trades));
    assert_ne!(keyed(&config(), &quotes()), keyed(&config(), &bars));
    assert_ne!(keyed(&config(), &trades), keyed(&config(), &bars));
    let bps = of(in_bps(20, 10));
    assert_eq!(keyed(&bps, &quotes()), keyed(&bps, &trades));
    let time = time_only(SignedDuration::from_hours(1));
    assert_ne!(keyed(&time, &quotes()), keyed(&time, &trades));
}

#[rstest]
fn a_decision_settles_within_its_limit() {
    let time = time_only(SignedDuration::from_hours(1));

    assert_eq!(config().settles_within(), SignedDuration::from_hours(2));
    assert_eq!(time.settles_within(), SignedDuration::from_hours(1));
}

#[rstest]
#[case::a_gain("0.0005 USDT", 1)]
#[case::a_loss("-0.44 USD", -1)]
#[case::nought("0 USD", 0)]
fn an_outcome_has_the_sign_of_its_pnl(#[case] pnl: &str, #[case] sign: i8) {
    let outcome = Outcome {
        pnl: Money::from(pnl),
        commission: Money::from("0.1 USD"),
        exit: Exit::Time,
        unit: Money::from("1 USD"),
    };

    assert_eq!(outcome.sign(), sign);
}

/// A stop of 3.00 on gold, which trades in whole ounces. On a dataset balance of 100 USD the
/// reference stake buys 0.1 oz, which rounds down to none on either side.
#[rstest]
fn a_target_whose_size_at_the_reference_stake_rounds_to_none_is_none() {
    let probe = Probe::holding(Some(gold()));
    probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
    let venue = DatasetVenue {
        balance: Money::from("100 USD"),
        ..venue_of(commission())
    };

    let set = setter_on(&of(wide_take_profit()), &venue)
        .sides_at(&probe)
        .unwrap();

    assert_eq!(
        set,
        Err(NoTarget::NoSize {
            instrument_id: InstrumentId::from(GOLD),
            side: Side::Long,
            one_r: Decimal::from(3),
            stake: Stake::new(risk()),
            balance: Money::from("100 USD"),
        })
    );
}

/// Fails a run with a denial of the order `D7-L-E` at 00:00:02, and with a size of none at the
/// decision of 00:00:00.000000001 on a dataset balance of 100 USD, in the order given; returns the
/// run's failure (`SettledRows::take`).
fn failed_by(denied_first: bool) -> String {
    let mut probe = Probe::holding(Some(gold()));
    probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
    let config = of(wide_take_profit());
    let targets = Targets::new(
        config.clone(),
        rule(),
        &reading_its_quotes(&config),
        &holding("100 USD"),
    )
    .unwrap();
    let rows = SettledRows::default();
    let denied = OrderDenied::new(
        TraderId::from("HELIX-001"),
        StrategyId::from("S-001"),
        InstrumentId::from(GOLD),
        ClientOrderId::from("D7-L-E"),
        Ustr::from("QUANTITY_BELOW_MINIMUM"),
        UUID4::new(),
        UnixNanos::from(2_000_000_000),
        UnixNanos::from(2_000_000_000),
    );

    if denied_first {
        targets.on_order_denied(&probe, &denied, &rows);
    }
    targets.open(&mut probe, decision(), &rows).unwrap();
    if !denied_first {
        targets.on_order_denied(&probe, &denied, &rows);
    }
    format!("{:#}", rows.take().unwrap_err())
}

#[rstest]
#[case::a_denial_then_a_size_of_none(true, "D7-L-E", "00:00:00.000000001")]
#[case::a_size_of_none_then_a_denial(false, "00:00:00.000000001", "D7-L-E")]
fn a_dataset_run_failed_twice_reports_its_first_failure(
    #[case] denied_first: bool,
    #[case] first: &str,
    #[case] second: &str,
) {
    let failure = failed_by(denied_first);

    assert!(failure.contains(first), "{first}: {failure}");
    assert!(!failure.contains(second), "{second}: {failure}");
}

/// A dataset run sends each side at the reference stake of the dataset balance, whatever the
/// account holds.
#[rstest]
fn a_dataset_run_sends_each_side_at_the_size_its_row_is_priced_at() {
    let mut probe = Probe::holding(Some(aud()));
    probe.quoted(InstrumentId::from(AUD), "0.70000");
    let targets = targets(on_aud(in_bps(20, 10)));

    targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap();

    for entry in ["D0-L-E", "D0-S-E"] {
        let order = probe.cache().order(&ClientOrderId::from(entry)).unwrap();
        assert_eq!(order.quantity(), Quantity::from(428_571), "{entry}");
        assert_eq!(
            orders::entry_risk(&order),
            Some(orders::EntryRisk {
                r: Money::from_str_exact("299.9997 USD").unwrap(),
                multiple: Decimal::ONE,
            }),
            "{entry}"
        );
    }
}

#[rstest]
#[case::a_balance_in_euros(
    DatasetVenue {
        balance: Money::from("100000 EUR"),
        ..venue_of(commission())
    },
    &["EUR", "balance"]
)]
#[case::a_commission_in_euros(venue_of(in_euros()), &["EUR"])]
fn a_dataset_venue_in_another_currency_than_the_targets_pnl_is_refused_as_the_targets_start(
    #[case] venue: DatasetVenue,
    #[case] named: &[&str],
) {
    let probe = Probe::holding(Some(gold()));
    let targets = Targets::new(lot(no_exits()), rule(), &quotes(), &venue).unwrap();

    let err = format!("{:#}", targets.start(&probe).unwrap_err());

    for named in named {
        assert!(err.contains(named), "{named}: {err}");
    }
}

/// The pair through which a target on AUD/USD converts a dataset balance in EUR.
const EURUSD: &str = "EUR/USD.SIM";

fn converting_through_eurusd() -> TargetConfig {
    TargetConfig {
        conversions: Conversions::new(vec![InstrumentId::from(EURUSD)]),
        ..on_aud(in_bps(20, 10))
    }
}

fn holding(balance: &str) -> DatasetVenue {
    DatasetVenue {
        balance: Money::from(balance),
        ..venue_of(commission())
    }
}

fn holding_eurusd() -> Probe {
    let probe = Probe::holding(Some(aud()));
    probe
        .cache_rc()
        .borrow_mut()
        .add_instrument(InstrumentAny::CurrencyPair(default_fx_ccy(
            Symbol::from("EUR/USD"),
            Some(Venue::from("SIM")),
        )))
        .unwrap();
    probe
}

/// Unconverted, 100,000 would buy 428,571. At the rate swapped, 80,000 USD would buy 342,857.
#[rstest]
fn the_reference_stake_is_of_the_dataset_balance_converted_at_the_decisions_rate() {
    let probe = holding_eurusd();
    probe.quoted(InstrumentId::from(AUD), "0.70000");
    probe.quoted_at(InstrumentId::from(EURUSD), "1.24990", "1.25010");

    let set = setter_on(&converting_through_eurusd(), &holding("100000 EUR"))
        .sides_at(&probe)
        .unwrap()
        .unwrap();

    for side in [&set.long, &set.short] {
        assert_eq!(side.equity, Money::from("125000 USD"));
        assert_eq!(side.unit, Money::from_str_exact("374.9998 USD").unwrap());
    }
}

#[rstest]
fn a_decision_with_no_rate_of_the_dataset_balance_sets_no_target() {
    let probe = holding_eurusd();
    probe.quoted(InstrumentId::from(AUD), "0.70000");
    let config = converting_through_eurusd();

    let set = setter_on(&config, &holding("100000 EUR"))
        .sides_at(&probe)
        .unwrap();

    assert_eq!(
        set,
        Err(NoTarget::NoRate {
            instrument_id: InstrumentId::from(AUD),
            balance: Money::from("100000 EUR"),
            pnl: Currency::USD(),
            rates: config.conversions.rates(),
        })
    );
}

#[rstest]
fn a_dataset_balance_the_pairs_reach_the_pnl_from_starts_the_targets_and_another_is_refused() {
    let targets_on = |balance| {
        let config = converting_through_eurusd();
        let requirements = reading_its_quotes(&config);
        Targets::new(config, rule(), &requirements, &holding(balance)).unwrap()
    };
    let probe = holding_eurusd();

    targets_on("100000 EUR").start(&probe).unwrap();
    let err = format!(
        "{:#}",
        targets_on("15000000 JPY").start(&probe).unwrap_err()
    );

    assert!(err.contains("JPY") && err.contains(EURUSD), "{err}");
}

/// A strategy registered without a node, as the handle's tests do.
#[derive(Debug)]
struct Probe {
    core: StrategyCore,
}

nautilus_strategy!(Probe);

impl DataActor for Probe {}

impl Probe {
    fn holding(instrument: Option<InstrumentAny>) -> Self {
        let mut probe = Self {
            core: StrategyCore::new(StrategyConfig {
                strategy_id: Some(StrategyId::from("S-001")),
                order_id_tag: Some("001".to_string()),
                ..Default::default()
            }),
        };
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock
            .borrow_mut()
            .register_default_handler(TimeEventCallback::from(|_: TimeEvent| {}));
        let cache = Rc::new(RefCell::new(Cache::default()));
        if let Some(instrument) = instrument {
            cache.borrow_mut().add_instrument(instrument).unwrap();
        }
        let portfolio = Rc::new(RefCell::new(Portfolio::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        probe
            .core
            .register(TraderId::from("HELIX-001"), clock, cache, portfolio)
            .unwrap();
        probe
    }

    fn quoted(&self, instrument_id: InstrumentId, mid: &str) {
        let mid = Decimal::from_str_exact(mid).unwrap();
        let tick = Decimal::new(1, 5);
        self.quoted_at(
            instrument_id,
            &(mid - tick).to_string(),
            &(mid + tick).to_string(),
        );
    }

    fn quoted_at(&self, instrument_id: InstrumentId, bid: &str, ask: &str) {
        self.cache_rc()
            .borrow_mut()
            .add_quote(QuoteTick::new(
                instrument_id,
                Price::from(bid),
                Price::from(ask),
                Quantity::from(1),
                Quantity::from(1),
                UnixNanos::default(),
                UnixNanos::default(),
            ))
            .unwrap();
    }

    fn orders(&self) -> Vec<String> {
        let cache = self.cache();
        let mut orders: Vec<String> = cache
            .orders(None, None, None, None, None)
            .iter()
            .map(|order| order.client_order_id().to_string())
            .collect();
        orders.sort();
        orders
    }
}

const AUD: &str = "AUD/USD.SIM";

fn aud() -> InstrumentAny {
    InstrumentAny::CurrencyPair(audusd_sim())
}

fn inverse() -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(btcusd_bybit())
}

fn trading(spec: Target, instrument_id: InstrumentId) -> TargetConfig {
    TargetConfig::builder()
        .instrument_id(instrument_id)
        .risk(risk())
        .spec(spec)
        .build()
}

fn on_aud(spec: Target) -> TargetConfig {
    trading(spec, InstrumentId::from(AUD))
}

fn no_exits() -> Target {
    Target::builder()
        .limit(SignedDuration::from_hours(1))
        .atr(atr_of(1))
        .build()
}

/// AUD/USD ticks are 0.00001, so the stop is a tick from 0.70000 and none from 0.07000.
fn tight_stop() -> Target {
    exiting(BracketSpec {
        take_profit: Distance::BasisPoints(Decimal::from(20)),
        stop: Distance::BasisPoints(Decimal::new(1, 1)),
        atr: None,
    })
}

fn commission() -> Commission {
    Commission::Rate(Decimal::new(3, 5))
}

fn reading_its_quotes(config: &TargetConfig) -> DataRequirements {
    DataRequirements {
        bar_types: vec![],
        ticks: vec![TickSeries {
            data: NautilusDataType::QuoteTick,
            instrument_id: config.instrument_id,
        }],
        custom: vec![],
        options: vec![],
        warmup: SignedDuration::ZERO,
    }
}

fn setter(config: &TargetConfig) -> TargetSetter {
    setter_on(config, &venue_of(commission()))
}

fn setter_on(config: &TargetConfig, venue: &DatasetVenue) -> TargetSetter {
    TargetSetter::new(config, rule(), &reading_its_quotes(config), venue).unwrap()
}

fn targets(config: TargetConfig) -> Rc<Targets> {
    let requirements = reading_its_quotes(&config);
    Targets::new(config, rule(), &requirements, &venue_of(commission())).unwrap()
}

fn feeding(setter: &TargetSetter) -> Warmup {
    setter.warmed(Warmup::replayed(&quotes()))
}

fn warmed(setter: TargetSetter, bar: &Bar) -> TargetSetter {
    feeding(&setter).on_bar(bar).unwrap();
    setter
}

fn quarter(instrument_id: &str, [open, high, low, close]: [&str; 4]) -> Bar {
    Bar::new(
        BarType::from(format!("{instrument_id}-15-MINUTE-MID-INTERNAL").as_str()),
        Price::from(open),
        Price::from(high),
        Price::from(low),
        Price::from(close),
        Quantity::from(1),
        UnixNanos::default(),
        UnixNanos::default(),
    )
}

fn decision() -> FeatureRow {
    FeatureRow {
        strategy_id: StrategyId::from("S-001"),
        features: vec![1.0],
        ts_event: UnixNanos::from(1),
        ts_init: UnixNanos::from(1),
    }
}

#[rstest]
fn a_bracket_is_set_on_each_side_with_the_worth_of_its_stop_at_the_reference_stake() {
    let probe = Probe::holding(Some(aud()));
    probe.quoted(InstrumentId::from(AUD), "0.70000");

    let set = setter(&on_aud(in_bps(20, 10)))
        .sides_at(&probe)
        .unwrap()
        .unwrap();

    assert_eq!(
        set.long.bracket,
        Some(Bracket {
            take_profit: Price::from("0.70140"),
            stop_loss: Price::from("0.69930"),
        })
    );
    assert_eq!(
        set.short.bracket,
        Some(Bracket {
            take_profit: Price::from("0.69860"),
            stop_loss: Price::from("0.70070"),
        })
    );

    for side in [&set.long, &set.short] {
        assert_eq!(side.reference, Price::from("0.70000"));
        assert_eq!(side.time_limit, SignedDuration::from_hours(2));
        assert_eq!(side.one_r, Decimal::new(70, 5));
        assert_eq!(side.equity, Money::from("100000 USD"));
        assert_eq!(side.unit, Money::from_str_exact("299.9997 USD").unwrap());
    }
}

#[rstest]
fn a_trade_on_a_stop_worth_under_half_a_cent_realizes_over_its_exact_worth() {
    let probe = Probe::holding(Some(aud()));
    let aud = InstrumentId::from(AUD);
    probe.quoted_at(aud, "0.70000", "0.70001");
    let venue = DatasetVenue {
        balance: Money::from("1 USD"),
        ..venue_of(commission())
    };

    let set = setter_on(&trading(in_bps(20, 3), aud), &venue)
        .sides_at(&probe)
        .unwrap()
        .unwrap();

    assert_eq!(
        set.long.unit,
        Money::from_str_exact("0.002795 USD").unwrap()
    );
    let outcome = |unit| Outcome {
        pnl: Money::from_str_exact("-0.00559 USD").unwrap(),
        commission: Money::from("0 USD"),
        exit: Exit::Stop,
        unit,
    };
    let row = DatasetRow::of(&TargetRow {
        decision: decision(),
        payoff: PerSide {
            long: set.long.payoff.clone(),
            short: set.short.payoff.clone(),
        },
        outcomes: Outcomes {
            long: outcome(set.long.unit),
            short: outcome(set.short.unit),
        },
        volatility: None,
        settled_at: UnixNanos::from(2),
    });

    for side in [Side::Long, Side::Short] {
        let realized = row.trade(side).realized();
        assert!((realized + 2.0).abs() < 1e-12, "{side:?}: {realized}");
    }
}

const SWAP: &str = "BTC-USDT-SWAP.OKX";

/// BTC-USDT-SWAP as OKX defines it.
fn swap() -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from(SWAP))
            .raw_symbol(Symbol::from("BTC-USDT-SWAP"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDT())
            .settlement_currency(Currency::USDT())
            .is_inverse(false)
            .price_precision(1)
            .size_precision(2)
            .price_increment(Price::from("0.1"))
            .size_increment(Quantity::from("0.01"))
            .multiplier(Quantity::from("0.01"))
            .lot_size(Quantity::from("0.01"))
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .unwrap(),
    )
}

#[rstest]
fn a_time_only_target_is_set_with_the_worth_of_its_atr_through_the_multiplier() {
    let probe = Probe::holding(Some(swap()));
    probe.quoted_at(InstrumentId::from(SWAP), "99999.9", "100000.1");
    let config = trading(no_exits(), InstrumentId::from(SWAP));
    let bar = quarter(SWAP, ["100000.0", "100075.0", "99925.0", "100000.0"]);
    let venue = DatasetVenue {
        balance: Money::from("100000 USDT"),
        ..venue_of(Commission::Rate(Decimal::ZERO))
    };
    let setter = warmed(setter_on(&config, &venue), &bar);

    let set = setter.sides_at(&probe).unwrap().unwrap();

    for side in [&set.long, &set.short] {
        assert_eq!(side.one_r, Decimal::from(150));
        assert_eq!(side.unit, Money::from("300 USDT"));
        assert_eq!(side.bracket, None);
        assert_eq!(side.reference, Price::from("100000.00"));
        assert_eq!(side.time_limit, SignedDuration::from_hours(1));
    }
}

#[rstest]
#[case::time_only(no_exits())]
#[case::a_bracket_in_atrs(exiting(BracketSpec {
    take_profit: Distance::Atr(Decimal::from(2)),
    stop: Distance::Atr(Decimal::ONE),
    atr: Some(atr_of(1)),
}))]
fn a_target_on_an_atr_of_nought_says_so_and_names_its_bars(#[case] spec: Target) {
    let probe = Probe::holding(Some(gold()));
    probe.quoted_at(InstrumentId::from(GOLD), "3999.90", "4000.10");
    let flat = quarter(GOLD, ["4000.00"; 4]);

    let set = warmed(setter(&of(spec)), &flat).sides_at(&probe).unwrap();

    assert_eq!(
        set,
        Err(NoTarget::FlatAtr(BarType::from(
            "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
        )))
    );
}

#[rstest]
#[case::a_bracket(in_bps(20, 10))]
#[case::time_only(no_exits())]
fn a_target_with_no_price_to_set_it_from_says_so(#[case] spec: Target) {
    let probe = Probe::holding(Some(gold()));

    let set = warmed(setter(&of(spec)), &gold_bar())
        .sides_at(&probe)
        .unwrap();

    assert_eq!(set, Err(NoTarget::NoPrice(InstrumentId::from(GOLD))));
}

fn symmetric() -> TargetConfig {
    let distance = Distance::Atr(Decimal::new(3, 1));
    of(Target {
        bracket: Some(BracketSpec {
            take_profit: distance,
            stop: distance,
            atr: Some(atr_of(4)),
        }),
        limit: SignedDuration::from_mins(5),
        atr: None,
    })
}

fn gold_bar() -> Bar {
    let price = |p: &str| Price::from(p);
    Bar::new(
        BarType::from("XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"),
        price("4000.00"),
        price("4001.00"),
        price("3999.00"),
        price("4000.00"),
        Quantity::from(1),
        UnixNanos::default(),
        UnixNanos::default(),
    )
}

fn wide_gold_bar() -> Bar {
    let price = |p: &str| Price::from(p);
    Bar::new(
        BarType::from("XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"),
        price("4000.00"),
        price("4003.00"),
        price("3997.00"),
        price("4000.00"),
        Quantity::from(1),
        UnixNanos::default(),
        UnixNanos::default(),
    )
}

#[rstest]
fn a_setter_sharing_a_width_sets_its_exits_at_the_width_read_then() {
    let config = symmetric();
    let width = config.width(rule(), &quotes()).unwrap();
    let setter = TargetSetter::sharing(
        &config,
        rule(),
        &quotes(),
        &venue_of(commission()),
        Some(&width),
        None,
    )
    .unwrap();
    let probe = Probe::holding(Some(gold()));
    probe.quoted_at(InstrumentId::from(GOLD), "3999.99", "4000.01");
    let warmup = feeding(&setter);
    let read = |probe: &Probe| {
        let set = setter.sides_at(probe).unwrap().ok();
        let stop = set.map(|set| set.long.bracket.unwrap().stop_loss);
        (width.length(4000.0), stop)
    };

    for _ in 0..3 {
        warmup.on_bar(&gold_bar()).unwrap();
    }
    let cold = read(&probe);
    warmup.on_bar(&gold_bar()).unwrap();
    let warm = read(&probe);
    warmup.on_bar(&wide_gold_bar()).unwrap();
    let wider = read(&probe);

    assert_eq!(cold, (None, None));
    assert_eq!(warm, (Some(0.6), Some(Price::from("3999.40"))));
    assert_eq!(wider, (Some(0.9), Some(Price::from("3999.10"))));
}

#[rstest]
#[case::of_another_period(
    Target {
        bracket: symmetric().spec.bracket.map(|bracket| BracketSpec {
            atr: Some(DEFAULT_ATR.into()),
            ..bracket
        }),
        ..symmetric().spec
    },
    "period: 14"
)]
#[case::in_basis_points(in_bps(10, 10), "ATR None")]
fn a_setter_refuses_to_share_the_atr_of_another_width(#[case] other: Target, #[case] shared: &str) {
    let width = of(other).width(rule(), &quotes()).unwrap();

    let err = TargetSetter::sharing(
        &symmetric(),
        rule(),
        &quotes(),
        &venue_of(commission()),
        Some(&width),
        None,
    )
    .unwrap_err()
    .to_string();

    assert!(err.contains(shared), "{err}");
    assert!(err.contains("period: 4,"), "{err}");
}

#[rstest]
fn a_width_in_basis_points_is_of_the_price_it_is_read_at() {
    let width = of(in_bps(10, 10)).width(rule(), &quotes()).unwrap();

    assert!(width.initialized());
    assert_eq!(width.length(4000.0), Some(4.0));
    assert_eq!(width.length(2000.0), Some(2.0));
}

#[rstest]
#[case::time_only(time_only(SignedDuration::from_hours(1)), &["bracket"])]
#[case::two_distances(of(in_bps(20, 10)), &["20 bps", "10 bps"])]
fn a_width_needs_a_bracket_of_one_distance(#[case] config: TargetConfig, #[case] named: &[&str]) {
    let err = config.width(rule(), &quotes()).unwrap_err().to_string();

    for named in named {
        assert!(err.contains(named), "{named}: {err}");
    }
}

/// The width is read at the target's cadence, every 15 minutes, each firing 10 ms after its grid
/// time.
#[rstest]
fn a_width_is_read_at_the_decisions_of_its_cadence() {
    let width = symmetric().width(rule(), &quotes()).unwrap();
    let quarter = "2026-10-21T10:15:00Z".parse::<Timestamp>().unwrap();
    let at = |offset: SignedDuration| UnixNanos::from(quarter + offset);

    assert_eq!(
        width.decision(at(SignedDuration::from_millis(10))),
        at(SignedDuration::ZERO)
    );
    assert_eq!(
        width.decision(at(SignedDuration::from_nanos(10_000_001))),
        at(SignedDuration::from_mins(15))
    );
    assert_eq!(width.limit(), SignedDuration::from_mins(5));
}

#[rstest]
fn a_target_on_a_cold_atr_says_so_and_names_its_bars() {
    let probe = Probe::holding(None);

    let set = setter(&config()).sides_at(&probe).unwrap();

    assert_eq!(
        set,
        Err(NoTarget::ColdAtr(BarType::from(
            "XAUUSD.ICMARKETS-15-MINUTE-MID-INTERNAL"
        )))
    );
}

#[rstest]
fn a_target_with_an_exit_on_the_price_says_so_and_names_the_price() {
    let probe = Probe::holding(Some(aud()));
    probe.quoted(InstrumentId::from(AUD), "0.07000");

    let set = setter(&on_aud(tight_stop())).sides_at(&probe).unwrap();

    assert_eq!(
        set,
        Err(NoTarget::ExitOnPrice {
            instrument_id: InstrumentId::from(AUD),
            reference: Price::from("0.07000"),
        })
    );
}

/// Only an instrument seen to be inverse is refused. One missing from the cache is an error at each
/// decision, as `TargetSetter::at` has it.
#[rstest]
fn a_bracket_on_an_instrument_not_in_the_cache_starts() {
    let probe = Probe::holding(None);

    targets(on_aud(in_bps(20, 10))).start(&probe).unwrap();
}

#[rstest]
fn a_stop_with_no_worth_at_a_decision_is_an_error_before_any_order() {
    let instrument = inverse();
    let mut probe = Probe::holding(Some(instrument.clone()));
    probe.quoted(instrument.id(), "100000.00000");
    let targets = targets(trading(in_bps(20, 10), instrument.id()));

    let err = targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap_err();

    assert!(format!("{err:#}").contains("inverse"), "{err:#}");
    assert_eq!(probe.orders(), Vec::<String>::new());
}

#[rstest]
fn a_time_only_target_missing_its_instrument_errs_before_any_order() {
    let mut probe = Probe::holding(None);
    probe.quoted(InstrumentId::from(AUD), "0.70000");
    let targets = targets(on_aud(no_exits()));
    targets.start(&probe).unwrap();
    targets
        .warmed(Warmup::replayed(&quotes()))
        .on_bar(&quarter(AUD, ["0.70000", "0.70050", "0.69950", "0.70000"]))
        .unwrap();

    let err = targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap_err();

    assert!(format!("{err:#}").contains(AUD), "{err:#}");
    assert_eq!(probe.orders(), Vec::<String>::new());
    probe.cache_rc().borrow_mut().add_instrument(aud()).unwrap();
    targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap();
    assert_eq!(probe.orders(), ["D0-L-E", "D0-S-E"]);
}

fn lot(spec: Target) -> TargetConfig {
    of(spec)
}

fn wide_take_profit() -> Target {
    exiting(BracketSpec {
        take_profit: Distance::BasisPoints(Decimal::from(15)),
        stop: Distance::BasisPoints(Decimal::new(75, 1)),
        atr: None,
    })
}

fn per_order() -> Commission {
    Commission::PerOrder(Money::from("3 USD"))
}

fn per_ounce() -> Commission {
    Commission::PerQuantity(Money::from_str_exact("0.035 USD").unwrap())
}

fn payoff_on(probe: &Probe, spec: Target, commission: Commission) -> PerSide<Vec<f64>> {
    let setter = TargetSetter::new(&lot(spec), rule(), &quotes(), &venue_of(commission)).unwrap();
    warmed(setter, &gold_bar())
        .sides_at(probe)
        .unwrap()
        .unwrap()
        .map(|target| target.payoff)
}

fn payoff_quoted(spec: Target, commission: Commission) -> PerSide<Vec<f64>> {
    let probe = Probe::holding(Some(gold()));
    probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
    payoff_on(&probe, spec, commission)
}

fn assert_near(got: &PerSide<Vec<f64>>, want: &PerSide<Vec<f64>>) {
    for side in Side::BOTH {
        let (got, want) = (got.of(side), want.of(side));
        assert_eq!(got.len(), want.len(), "{side:?}: {got:?}, not {want:?}");
        for (g, w) in got.iter().zip(want) {
            assert!((g - w).abs() < 1e-12, "{side:?}: {got:?}, not {want:?}");
        }
    }
}

#[rstest]
fn a_target_names_the_payoff_features_of_the_barriers_it_has() {
    assert_eq!(
        lot(wide_take_profit()).payoff_names(),
        ["take_profit_r", "stop_loss_r", "spread_r", "commission_r"]
    );
    assert_eq!(lot(no_exits()).payoff_names(), ["spread_r", "commission_r"]);
}

/// Gold quoted at 4001.50/4001.70, a stop worth 300 USD on 100 ounces. The spread is 0.20 on 100
/// ounces, 20 USD. At a rate of 0.00003, a fill at the ask costs 12.01 USD (12.0051) and one at the
/// bid 12.00 (12.0045), 24.01 the round trip on either side; 3 USD an order is 6; 0.035 USD an
/// ounce is 3.50 a fill, 7.
#[rstest]
#[case::at_a_rate(
    commission(),
    [565.97, 334.01, 20.0, 24.01],
    [566.01, 334.01, 20.0, 24.01]
)]
#[case::per_order(per_order(), [584.0, 316.0, 20.0, 6.0], [584.0, 316.0, 20.0, 6.0])]
#[case::per_ounce(per_ounce(), [583.0, 317.0, 20.0, 7.0], [583.0, 317.0, 20.0, 7.0])]
fn a_brackets_payoff_is_worked_out_by_hand_on_each_side(
    #[case] commission: Commission,
    #[case] long: [f64; 4],
    #[case] short: [f64; 4],
) {
    let payoff = payoff_quoted(wide_take_profit(), commission);

    assert_near(
        &payoff,
        &PerSide {
            long: long.map(|usd| usd / 300.0).to_vec(),
            short: short.map(|usd| usd / 300.0).to_vec(),
        },
    );
}

/// Gold quoted at 4001.50/4001.70, an ATR of 2 worth 300 USD on 150 ounces. The spread is 0.20 on
/// 150 ounces, 30 USD. At a rate of 0.00003, a fill at the ask costs 18.01 USD (18.00765) and one
/// at the bid 18.01 (18.00675), 36.02 the round trip on either side; 3 USD an order is 6; 0.035 USD
/// an ounce is 5.25 a fill, 10.50.
#[rstest]
#[case::at_a_rate(commission(), 36.02)]
#[case::per_order(per_order(), 6.0)]
#[case::per_ounce(per_ounce(), 10.5)]
fn a_time_only_targets_spread_and_commission_are_over_the_worth_of_its_atr_on_each_side(
    #[case] commission: Commission,
    #[case] round_trip: f64,
) {
    let payoff = payoff_quoted(no_exits(), commission);

    let side = vec![30.0 / 300.0, round_trip / 300.0];
    assert_near(
        &payoff,
        &PerSide {
            long: side.clone(),
            short: side,
        },
    );
}

/// Gold's last bar closed at 4000.00, with no quote or trade: both sides enter and leave at the
/// close, with no spread. 150 ounces at a rate of 0.00003 cost 18.00 USD a fill.
#[rstest]
#[case::at_a_rate(commission(), 36.0)]
#[case::per_order(per_order(), 6.0)]
#[case::per_ounce(per_ounce(), 10.5)]
fn a_time_only_target_on_bars_alone_pays_the_round_trip_commission_at_the_close_and_no_spread(
    #[case] commission: Commission,
    #[case] round_trip: f64,
) {
    let probe = Probe::holding(Some(gold()));
    probe.cache_rc().borrow_mut().add_bar(gold_bar()).unwrap();

    let payoff = payoff_on(&probe, no_exits(), commission);

    let side = vec![0.0, round_trip / 300.0];
    assert_near(
        &payoff,
        &PerSide {
            long: side.clone(),
            short: side,
        },
    );
}

/// A trade of gold at 4001.60 with no quote. Both sides enter and leave at the trade, with no
/// spread: 100 ounces at a rate of 0.00003 cost 12.00 USD (12.0048) a fill.
#[rstest]
fn a_bracket_on_trades_alone_reads_its_payoff_from_the_last_trade_with_no_spread() {
    let probe = Probe::holding(Some(gold()));
    probe
        .cache_rc()
        .borrow_mut()
        .add_trade(TradeTick::new(
            InstrumentId::from(GOLD),
            Price::from("4001.60"),
            Quantity::from(1),
            AggressorSide::NoAggressor,
            TradeId::from("1"),
            UnixNanos::default(),
            UnixNanos::default(),
        ))
        .unwrap();

    let payoff = payoff_on(&probe, wide_take_profit(), commission());

    assert_near(
        &payoff,
        &PerSide {
            long: vec![575.98 / 300.0, 324.0 / 300.0, 0.0, 24.0 / 300.0],
            short: vec![576.01 / 300.0, 324.01 / 300.0, 0.0, 24.0 / 300.0],
        },
    );
}

/// A commission of 3 EUR an order on gold, whose P&L is in USD. The commission is not converted.
fn in_euros() -> Commission {
    Commission::PerOrder(Money::from("3 EUR"))
}

/// Live, the instrument may come after the start. The setter refuses the commission at each
/// decision instead.
#[rstest]
#[case::a_bracket(wide_take_profit())]
#[case::time_only(no_exits())]
fn a_commission_in_another_currency_than_the_targets_pnl_is_an_error_at_a_decision(
    #[case] spec: Target,
) {
    let probe = Probe::holding(Some(gold()));
    probe.quoted_at(InstrumentId::from(GOLD), "4001.50", "4001.70");
    let setter = TargetSetter::new(&lot(spec), rule(), &quotes(), &venue_of(in_euros())).unwrap();

    let err = warmed(setter, &gold_bar()).sides_at(&probe).unwrap_err();

    assert!(format!("{err:#}").contains("EUR"), "{err:#}");
}

#[rstest]
fn a_decision_with_no_price_takes_a_number_and_one_with_an_exit_on_the_price_none() {
    let mut probe = Probe::holding(Some(aud()));
    let aud = InstrumentId::from(AUD);
    let targets = targets(on_aud(tight_stop()));

    targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap();
    assert_eq!(probe.orders(), Vec::<String>::new());
    probe.quoted(aud, "0.07000");
    targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap();
    assert_eq!(probe.orders(), Vec::<String>::new());
    probe.quoted(aud, "0.70000");
    targets
        .open(&mut probe, decision(), &SettledRows::default())
        .unwrap();

    assert_eq!(
        probe.orders(),
        [
            "D1-L-E", "D1-L-SL", "D1-L-TP", "D1-S-E", "D1-S-SL", "D1-S-TP"
        ]
    );
}

/// Gold's 7.5 bps stop on a limit of 2 hours, in 6 steps of 20 minutes, with a window of 6 steps.
fn measuring_volatility() -> TargetSetter {
    let label = RealizedVolLabel {
        band: crate::model::config::Band {
            floor: R::new(0.5),
            ceiling: None,
        },
        sub_intervals: Some(6),
        trailing: SignedDuration::from_hours(2),
    };
    let config = lot(wide_take_profit());
    TargetSetter::sharing(
        &config,
        rule(),
        &reading_its_quotes(&config),
        &venue_of(commission()),
        None,
        Some(&label),
    )
    .unwrap()
}

/// Hands `setter`'s realized volatility a quote of `instrument_id` at the mid of each of `mids`,
/// one on each step's end, the first at the epoch's step 1.
fn quoting(setter: &TargetSetter, instrument_id: &str, mids: &[f64]) {
    let warmup = feeding(setter);

    for (step, &mid) in (1..).zip(mids) {
        let ts = UnixNanos::from(step * 20 * 60 * 1_000_000_000);
        let quote = QuoteTick::new(
            InstrumentId::from(instrument_id),
            Price::new(mid - 0.1, 2),
            Price::new(mid + 0.1, 2),
            Quantity::from(1),
            Quantity::from(1),
            ts,
            ts,
        );
        warmup.on_quote(&quote).unwrap();
    }
}

/// The read at the seventh step's end, when six returns have closed.
fn seventh_step() -> UnixNanos {
    UnixNanos::from(7 * 20 * 60 * 1_000_000_000)
}

fn measured(setter: &TargetSetter) -> Result<DecisionTargets, NoTarget> {
    let probe = Probe::holding(Some(gold()));
    probe.quoted(InstrumentId::from(GOLD), "4000.10");
    setter.at(&probe, seventh_step()).unwrap()
}

#[rstest]
fn a_trailing_volatility_short_of_its_window_sets_no_target() {
    let setter = measuring_volatility();
    let mids = [4000.0, 4004.0, 4000.0, 4004.0, 4000.0, 4004.0];
    quoting(&setter, GOLD, &mids);

    assert_eq!(
        measured(&setter).map(drop),
        Err(NoTarget::ColdVol(VolSeries::Ticks(TickSource::Quotes)))
    );
}

#[rstest]
fn a_trailing_volatility_of_nought_sets_no_target() {
    let setter = measuring_volatility();
    quoting(&setter, GOLD, &[4000.0; 7]);

    assert_eq!(
        measured(&setter).map(drop),
        Err(NoTarget::FlatVol(VolSeries::Ticks(TickSource::Quotes)))
    );
}

/// Six returns of `ln(4004 / 4000)`, `σ_base = √(6 / 6 · Σ)`, over `r` = 7.5 bps. Another
/// instrument's quotes are not read.
#[rstest]
fn a_warm_trailing_volatility_is_set_over_one_r_of_the_unrounded_stop() {
    let setter = measuring_volatility();
    quoting(&setter, AUD, &[1.0, 2.0, 1.0, 2.0, 1.0, 2.0, 1.0]);
    quoting(
        &setter,
        GOLD,
        &[4000.0, 4004.0, 4000.0, 4004.0, 4000.0, 4004.0, 4000.0],
    );

    let base_vol = measured(&setter).unwrap().base_vol.unwrap().in_r().as_f64();

    let expected = (6.0 * (4004f64 / 4000.0).ln().powi(2)).sqrt() / 0.00075;
    assert!(
        (base_vol - expected).abs() <= 1e-12 * expected,
        "{base_vol}"
    );
}

#[rstest]
fn a_setter_without_a_label_sets_no_base_volatility() {
    let probe = Probe::holding(Some(gold()));
    probe.quoted(InstrumentId::from(GOLD), "4000.10");

    let set = setter(&lot(wide_take_profit()))
        .at(&probe, seventh_step())
        .unwrap()
        .unwrap();

    assert_eq!(set.base_vol, None);
}

//! The `model_ema` strategy (`strategy::model_ema`) runs end to end on a fixture catalog of IC's
//! gold: `train` publishes a model at a time, and a backtest trades on the store. The fake learner
//! takes every trade, so `train` publishes, and fails only on a fold fitted on fewer horizons than
//! `min_horizons`, as a live node's launcher (`model::launcher`) does when it starts `train`. A
//! baseline published straight to the store (`common::dataset`) trades from its valid-from: a long
//! at every decision on a time-only target closed 30 minutes later.
//!
//! The strategy decides hourly on 1-minute bars, with a window of 46 hours calibrated out of fold.
//! Each decision settles before the next, so no fold is purged of more than its own rows. The train time t is midnight of the 23rd,
//! so its window starts at 02:00 of the 21st and its replay, warmed up, at 23:00 of the 20th. The
//! catalog runs from 21:00 of the 20th to 04:00 of the 23rd.

use std::{
    cell::RefCell,
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::{Command, Output},
    rc::Rc,
    time::Duration,
};

use helix_trader::{
    backtest::Backtest,
    model::{
        config::Level,
        handle::Mode,
        launcher::{Launcher, RetrainActor, Retrained},
        learner::TrainingSet,
        store::{ModelRole, ModelStore, StoredModel},
    },
    strategy::{
        Part, Runnable,
        model_ema::{ModelEma, ModelEmaConfig, ModelEmaParams},
    },
};
use jiff::{SignedDuration, Timestamp};
use nautilus_common::{
    actor::{DataActor, registry::deregister_actor},
    cache::Cache,
    clock::VirtualClock,
    component::{Component, deregister_component, register_component_actor, start_component},
    testing::wait_until_async,
};
use nautilus_core::UnixNanos;
use nautilus_model::{
    identifiers::TraderId,
    types::{Currency, Money},
};
use rstest::rstest;
use tempfile::TempDir;
use ustr::Ustr;

use crate::common::{
    dataset::{baseline_stored, model_set, r, walk},
    ic,
};

const CONFIG: &str = r#"
    [data]
    series = [
        { data = "bars", instrument_id = "XAUUSD.ICMARKETS", bar_spec = { step = 1, aggregation = "MINUTE", price_type = "MID" } },
    ]
    warmup = "1h"

    [indicators.fast]
    period = 10

    [indicators.slow]
    period = 30

    [trade]
    instruments = [{ instrument_id = "XAUUSD.ICMARKETS" }]
    risk = "0.5%"

    [model]
    decision = { every = "1h" }
    target = { limit = "30m", atr = { period = 1 } }
    retrain = "24h"
    dataset = { commission = { rate = "0.00003" }, balance = "10000000 USD" }

    [model.primary]
    window = "46h"
    label = { net_r = { margin = { long = "any" } } }
    min_horizons = 1
    learner = { kind = "fake" }
"#;

fn replaced(line: &str, with: &str) -> String {
    assert!(CONFIG.contains(line), "{line}");
    CONFIG.replace(line, with)
}

fn of_min_horizons(min_horizons: usize) -> String {
    replaced(
        "min_horizons = 1",
        &format!("min_horizons = {min_horizons}"),
    )
}

fn with_meta_section(lines: &str) -> String {
    format!("{CONFIG}\n    [model.meta]\n{lines}")
}

const META: &str = r#"
    window = "24h"
    label = { net_r = { margin = "-1e9R" } }
    min_horizons = 1
    learner = { kind = "fake" }
"#;

/// Returns midnight of the 23rd.
fn t() -> Timestamp {
    ic::at("00:00:00") + SignedDuration::from_hours(48)
}

fn train(config: &Path, catalog: &Path, models: &Path, at: Timestamp) -> Output {
    Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .arg("train")
        .arg("model_ema")
        .arg("--config")
        .arg(config)
        .arg("--catalog")
        .arg(catalog)
        .arg("--models")
        .arg(models)
        .args(["--at", &at.to_string()])
        .output()
        .unwrap()
}

fn trained(config: &Path, catalog: &Path, models: &Path, at: Timestamp) -> String {
    let output = train(config, catalog, models, at);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

fn train_failed(config: &Path, catalog: &Path, models: &Path, at: Timestamp) -> String {
    let output = train(config, catalog, models, at);
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(
        !output.status.success(),
        "{}\n{stderr}",
        String::from_utf8_lossy(&output.stdout)
    );
    stderr
}

fn model_store(config: &str, models: &Path) -> ModelStore {
    ModelEmaConfig::load(config)
        .unwrap()
        .blueprint()
        .unwrap()
        .unwrap()
        .model_store(models)
        .unwrap()
}

fn model_sets(config: &str, models: &Path) -> Vec<Timestamp> {
    model_store(config, models).model_sets().unwrap()
}

fn assert_too_few_rows(text: &str, fold: &str, rows: usize, min_horizons: usize) {
    for fact in [
        fold.to_string(),
        format!("{rows} rows"),
        format!("min_horizons {min_horizons}"),
    ] {
        assert!(text.contains(&fact), "{fact}: {text}");
    }
}

fn publish(models: &Path, at: Timestamp) {
    publish_with(models, at, |_| {});
}

fn publish_with(models: &Path, at: Timestamp, change: impl FnOnce(&mut StoredModel)) {
    let config = ModelEmaConfig::load(CONFIG).unwrap();
    let blueprint = config.blueprint().unwrap().unwrap();
    let features = ModelEmaParams::features(&config).unwrap().unwrap();
    let names = features
        .level(Level::Primary)
        .side_names(&config.model().target.payoff_names());
    let set = TrainingSet::new(names.len(), vec![0.5; names.len()], vec![r(6)]).unwrap();
    let mut model = baseline_stored(
        blueprint.fingerprint().unwrap().to_string(),
        names,
        &config.model(),
        ModelRole::Long,
        &set,
    );
    change(&mut model);
    blueprint
        .model_store(models)
        .unwrap()
        .publish(&model_set(at, model, None))
        .unwrap();
}

fn catalog() -> TempDir {
    walk(
        ic::at("00:00:00") - SignedDuration::from_hours(3),
        t() + SignedDuration::from_hours(4),
    )
}

#[rstest]
fn the_train_subcommand_publishes_a_model_without_an_edge_which_trades_from_its_valid_from() {
    let catalog = catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, CONFIG).unwrap();

    let stdout = trained(&config_path, catalog.path(), &models, t());

    assert!(
        report(&stdout, t())[0].contains("published the model set"),
        "{stdout}"
    );
    assert_eq!(model_sets(CONFIG, &models), [t()]);
    assert_eq!(traded(&catalog, models), (6, 3));
}

/// At t the window holds the 46 decisions from 02:00 of the 21st, in folds of 9, 9, 9, 9 and 10, so
/// 37 rows fit each of the first four and 36 the last. At 00:15 it holds the 45 from 03:00, the
/// 02:00 decision before it, in folds of 9 rows, 36 fitting each.
#[rstest]
#[case::at_t(SignedDuration::ZERO, 37, "fold 5 of 5", 36)]
#[case::at_t_the_first_fold_alone(SignedDuration::ZERO, 38, "fold 1 of 5", 37)]
#[case::off_the_hour(SignedDuration::from_mins(15), 37, "fold 1 of 5", 36)]
fn a_train_with_a_fold_fitted_on_fewer_rows_than_the_minimum_fails_naming_it_and_publishes_nothing(
    #[case] after: SignedDuration,
    #[case] min_horizons: usize,
    #[case] fold: &str,
    #[case] rows: usize,
) {
    let catalog = catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    let config = of_min_horizons(min_horizons);
    std::fs::write(&config_path, &config).unwrap();

    let stderr = train_failed(&config_path, catalog.path(), &models, t() + after);

    assert_too_few_rows(&stderr, fold, rows, min_horizons);
    assert_eq!(model_sets(&config, &models), []);
}

/// The meta's rows are the 24 decisions of the 22nd, in folds of 4, 5, 5, 5 and 5, so 20 rows fit
/// the first and 19 each other.
#[rstest]
#[case::the_first_fold(21, "fold 1 of 5", 20)]
#[case::the_second_fold(20, "fold 2 of 5", 19)]
fn a_meta_with_a_fold_fitted_on_fewer_rows_than_its_minimum_fails_naming_it_and_publishes_no_model_set(
    #[case] min_horizons: usize,
    #[case] fold: &str,
    #[case] rows: usize,
) {
    let catalog = walk(
        ic::at("00:00:00") - SignedDuration::from_hours(27),
        t() + SignedDuration::from_hours(4),
    );
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    let config = with_meta_section(&META.replace(
        "min_horizons = 1",
        &format!("min_horizons = {min_horizons}"),
    ));
    std::fs::write(&config_path, &config).unwrap();

    let stderr = train_failed(&config_path, catalog.path(), &models, t());

    let meta = stderr
        .split_once("the meta model: ")
        .unwrap_or_else(|| panic!("{stderr}"))
        .1;
    assert_too_few_rows(meta, fold, rows, min_horizons);
    assert_eq!(model_sets(&config, &models), []);
}

fn report(stdout: &str, at: Timestamp) -> Vec<&str> {
    let named = format!("the train at {at}: ");
    let mut lines = stdout.lines().skip_while(|line| !line.starts_with(&named));
    let first = lines
        .next()
        .unwrap_or_else(|| panic!("no {named:?}: {stdout}"));
    std::iter::once(first)
        .chain(lines.take_while(|line| line.starts_with("  ")))
        .collect()
}

/// The figures that vary per run are present, and their values are not asserted.
fn assert_run_figures(report: &[&str]) {
    let figure = |name: &str| {
        let line = report
            .iter()
            .find(|line| line.starts_with(&format!("  {name}: ")))
            .unwrap_or_else(|| panic!("no {name}: {report:#?}"));
        line.split_once(": ").unwrap().1
    };
    assert!(!figure("Wall time").is_empty(), "{report:#?}");
    let cpu = figure("CPU time");
    assert!(cpu.contains("user") && cpu.contains("system"), "{cpu}");
    assert!(!figure("Peak memory").is_empty(), "{report:#?}");
}

fn assert_figures(report: &[&str], lines: &[&str]) {
    for line in lines {
        assert!(report.contains(line), "{line}: {report:#?}");
    }

    for figure in ["  Rows of ", "  Picks of "] {
        assert_eq!(
            report
                .iter()
                .filter(|line| line.starts_with(figure))
                .count(),
            lines.iter().filter(|line| line.starts_with(figure)).count(),
            "{figure}: {report:#?}"
        );
    }
}

fn assert_no_performance(report: &[&str]) {
    for figure in [
        "skill",
        "expectancy",
        "win rate",
        "earnings",
        "stress",
        "holdout",
        "slope",
    ] {
        assert!(
            report
                .iter()
                .all(|line| !line.to_lowercase().contains(figure)),
            "{figure}: {report:#?}"
        );
    }
}

/// The train at t writes the 21st alone, as the 22nd's last decision does not settle by t. The
/// primary's margin of `any` picks every row of its window.
#[rstest]
fn a_train_reports_its_model_set_run_figures_dataset_days_and_rows_of_its_window_and_folds() {
    let catalog = catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, CONFIG).unwrap();
    let later = t() + SignedDuration::from_mins(15);

    let first = trained(&config_path, catalog.path(), &models, t());
    let second = trained(&config_path, catalog.path(), &models, later);

    let store = model_store(CONFIG, &models);

    for (stdout, at, days, rows, picks) in [
        (
            &first,
            t(),
            "2 built, 0 cached",
            "46 in the window (46.00 horizons), 36 fitting the smallest fold (36.00 horizons)",
            "46 of 46 rows",
        ),
        (
            &second,
            later,
            "2 built, 1 cached",
            "45 in the window (45.00 horizons), 36 fitting the smallest fold (36.00 horizons)",
            "45 of 45 rows",
        ),
    ] {
        let report = report(stdout, at);
        let model_set = store.directory().join(at.to_string());
        assert_eq!(
            report[0],
            format!(
                "the train at {at}: published the model set {}",
                model_set.display()
            )
        );
        assert_run_figures(&report);
        assert_figures(
            &report,
            &[
                &format!("  Dataset days: {days}"),
                &format!("  Rows of the primary: {rows}, min_horizons 1"),
                &format!("  Picks of the primary: {picks}"),
            ],
        );
        assert_no_performance(&report);
    }
}

/// The train at t builds the 20th to the 22nd, from the window of its out-of-fold pair. The pairs'
/// margin of `any` and the meta's of -1e9R pick every row of their windows.
#[rstest]
fn a_train_with_a_meta_reports_the_rows_of_its_primary_out_of_fold_pair_and_meta() {
    let catalog = walk(
        ic::at("00:00:00") - SignedDuration::from_hours(27),
        t() + SignedDuration::from_hours(4),
    );
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, with_meta_section(META)).unwrap();

    let stdout = trained(&config_path, catalog.path(), &models, t());

    let report = report(&stdout, t());
    assert!(report[0].contains("published the model set"), "{report:#?}");
    assert_run_figures(&report);
    assert_figures(
        &report,
        &[
            "  Dataset days: 3 built, 0 cached",
            "  Rows of the primary: 46 in the window (46.00 horizons), 36 fitting the smallest \
             fold (36.00 horizons), min_horizons 1",
            "  Picks of the primary: 46 of 46 rows",
            "  Rows of the out-of-fold pair: 46 in the window (46.00 horizons), 36 fitting the \
             smallest fold (36.00 horizons), min_horizons 1",
            "  Picks of the out-of-fold pair: 46 of 46 rows",
            "  Rows of the meta: 24 in the window (24.00 horizons), 19 fitting the smallest fold \
             (19.00 horizons), min_horizons 1",
            "  Picks of the meta: 24 of 24 rows",
        ],
    );
    assert_no_performance(&report);
}

/// When the meta fails, no sides are fitted, as the meta trains first. A level a train did not
/// calibrate reports no picks.
#[rstest]
#[case::primary(
    of_min_horizons(37),
    "36 rows to fit fold 5 of 5 on",
    &[
        "  Dataset days: 2 built, 0 cached",
        "  Rows of the primary: 46 in the window (46.00 horizons), 36 fitting the smallest fold \
         (36.00 horizons), min_horizons 37",
    ],
)]
#[case::meta(
    with_meta_section(&META.replace("min_horizons = 1", "min_horizons = 20")),
    "19 rows to fit fold 2 of 5 on",
    &[
        "  Dataset days: 3 built, 0 cached",
        "  Rows of the out-of-fold pair: 46 in the window (46.00 horizons), 36 fitting the \
         smallest fold (36.00 horizons), min_horizons 1",
        "  Picks of the out-of-fold pair: 46 of 46 rows",
        "  Rows of the meta: 24 in the window (24.00 horizons), 19 fitting the smallest fold \
         (19.00 horizons), min_horizons 20",
    ],
)]
fn a_failed_train_reports_the_figures_it_reached_and_its_reason(
    #[case] config: String,
    #[case] reason: &str,
    #[case] lines: &[&str],
) {
    let catalog = walk(
        ic::at("00:00:00") - SignedDuration::from_hours(27),
        t() + SignedDuration::from_hours(4),
    );
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, &config).unwrap();

    let output = train(&config_path, catalog.path(), &models, t());

    let (stdout, stderr) = (
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    );
    assert!(!output.status.success(), "{stdout}\n{stderr}");
    let report = report(&stdout, t());
    assert!(
        report[0].contains("failed") && report[0].contains(reason),
        "{report:#?}"
    );
    assert!(!report[0].contains("published"), "{report:#?}");
    assert_run_figures(&report);
    assert_figures(&report, lines);
    assert!(stderr.contains(reason), "{stderr}");
    assert_eq!(model_sets(&config, &models), []);
}

#[rstest]
fn a_backtest_from_the_valid_from_first_decides_once_its_features_are_initialized() {
    let catalog = catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, CONFIG).unwrap();
    trained(&config_path, catalog.path(), &models, t());

    assert_eq!(traded_from(&catalog, models, t()), (4, 2));
}

fn traded(catalog: &TempDir, models: PathBuf) -> (usize, usize) {
    traded_from(catalog, models, t() - SignedDuration::from_hours(2))
}

fn traded_from(catalog: &TempDir, models: PathBuf, start: Timestamp) -> (usize, usize) {
    let config = ModelEmaConfig::load(CONFIG).unwrap();
    let requirements = config.data_requirements();
    let backtest = Backtest {
        bar_types: requirements.bar_types,
        ticks: requirements.ticks,
        start,
        end: t() + SignedDuration::from_hours(3),
        pairs: vec![],
        balance: Money::from("100000 USD"),
        ..ic::backtest(catalog)
    };
    let strategy = ModelEma::new(
        config,
        Mode::Backtest {
            models,
            deciding_from: start,
        },
    )
    .unwrap();
    let outcome = backtest.run(strategy).unwrap();
    (outcome.result.total_orders, outcome.result.total_positions)
}

/// Returns the arguments `train` gets when a live node starts it, all but `--at`
/// (`LiveArgs::train_args`).
fn live_train_args(config: &Path, catalog: &Path, models: &Path) -> Vec<OsString> {
    [
        "train".as_ref(),
        "model_ema".as_ref(),
        "--config".as_ref(),
        config.as_os_str(),
        "--catalog".as_ref(),
        catalog.as_os_str(),
        "--models".as_ref(),
        models.as_os_str(),
    ]
    .map(OsStr::to_os_string)
    .to_vec()
}

#[rstest]
fn a_live_retrain_through_the_train_subcommand_failing_fails_with_its_reason() {
    let catalog = catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, of_min_horizons(37)).unwrap();
    let launcher = Launcher::process(
        env!("CARGO_BIN_EXE_helix-trader").into(),
        live_train_args(&config_path, catalog.path(), &models),
    );

    let retrained = launcher.launch(t()).wait();

    let Retrained::Failed(why) = retrained else {
        panic!("{retrained:?}");
    };
    assert_too_few_rows(&why, "fold 5 of 5", 36, 37);
    assert_eq!(traded(&catalog, models), (0, 0));
}

fn added(mut actor: RetrainActor, now: Timestamp) -> Ustr {
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    clock.borrow_mut().advance_time(UnixNanos::from(now), true);
    Component::register(
        &mut actor,
        TraderId::from("HELIX-001"),
        clock,
        Rc::new(RefCell::new(Cache::default())),
    )
    .unwrap();
    let id = actor.actor_id().inner();
    register_component_actor(actor);
    start_component(&id).unwrap();
    id
}

/// Starts a live node at 00:30 on the 23rd with an empty store. Its model set equals the one
/// `train --at t` publishes into another store on a catalog of the same quotes. On the same
/// catalog, `train --at` would replay the 22nd from its own warmup, the 21st cached, and its
/// averages, remembering their start, would differ in the 22nd's early rows, which its probes read.
#[rstest]
fn a_live_node_started_after_a_retrain_time_trains_it_at_start_as_train_at_it_does() {
    let (catalog, again) = (catalog(), catalog());
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("model_ema.toml");
    let (live, trained_at) = (dir.path().join("live"), dir.path().join("trained"));
    std::fs::write(&config_path, CONFIG).unwrap();
    let config = ModelEmaConfig::load(CONFIG).unwrap();
    let actor = RetrainActor::new(
        config.strategy_id(),
        config.model().retrain,
        catalog.path().to_path_buf(),
        config.data_requirements(),
        model_store(CONFIG, &live),
        Launcher::process(
            env!("CARGO_BIN_EXE_helix-trader").into(),
            live_train_args(&config_path, catalog.path(), &live),
        ),
    )
    .unwrap();

    let id = added(actor, t() + SignedDuration::from_mins(30));

    // On a runtime of its own: the fixtures start theirs
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(wait_until_async(
            || {
                let published = model_sets(CONFIG, &live) == [t()];
                async move { published }
            },
            Duration::from_secs(300),
        ));
    deregister_component(&id);
    deregister_actor(&id);
    trained(&config_path, again.path(), &trained_at, t());

    assert_eq!(
        model_store(CONFIG, &live).read(t()).unwrap(),
        model_store(CONFIG, &trained_at).read(t()).unwrap()
    );
}

fn backtest_at(
    config: &Path,
    catalog: &Path,
    models: &Path,
    (start, end): (Timestamp, Timestamp),
    costs: &[&str],
) -> (String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .arg("backtest")
        .arg("model_ema")
        .arg("--config")
        .arg(config)
        .arg("--catalog")
        .arg(catalog)
        .arg("--models")
        .arg(models)
        .args(["--start", &start.to_string(), "--end", &end.to_string()])
        .args(costs)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stdout}\n{stderr}");
    (stdout, stderr)
}

/// Builds the catalog from 21:00 of the 22nd to 03:00 of the 25th.
fn backtest_catalog() -> TempDir {
    walk(
        t() - SignedDuration::from_hours(3),
        t() + SignedDuration::from_hours(51),
    )
}

/// Commission, balance and latency belong to the backtest's account alone. Its models are the
/// config's (`[model] dataset`). The trades file is written after the report, before the scores.
#[rstest]
fn the_binarys_backtest_reports_its_own_costs_and_its_models_then_each_periods_scores() {
    let catalog = backtest_catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, CONFIG).unwrap();
    let (start, end) = (t(), t() + SignedDuration::from_hours(36));
    let next = t() + SignedDuration::from_hours(24);
    for at in [t(), next] {
        publish(&models, at);
    }
    let trades = dir.path().join("trades.parquet");
    let trades = trades.to_str().unwrap();
    let other_costs = [
        "--commission-rate",
        "0.0001",
        "--balance",
        "100000 USD",
        "--latency",
        "150ms",
        "--trades",
        trades,
    ];

    let (stdout, _) = backtest_at(
        &config_path,
        catalog.path(),
        &models,
        (start, end),
        &other_costs,
    );

    assert!(
        stdout.contains(
            "Run at: commission rate 0.0001, balance 100000.00 USD, latency 150ms \
             (--commission, --balance, --latency)"
        ),
        "{stdout}"
    );
    assert!(
        stdout.contains("Models trained at: commission rate 0.00003, balance 10000000 USD"),
        "{stdout}"
    );
    let scores = stdout.find("Long model scores").expect(&stdout);
    assert!(stdout.find("Final balances").unwrap() < scores, "{stdout}");
    let written = stdout.find("Trades: ").expect(&stdout);
    assert!(
        stdout.find("Models trained at").unwrap() < written && written < scores,
        "{stdout}"
    );

    for (from, to) in [(t(), next), (next, end)] {
        assert!(
            stdout.contains(&format!(
                "Long model scores, out of sample, from {from} to {to}\n  Model valid from: {from}"
            )),
            "{stdout}"
        );
    }
    assert!(stdout.contains("over the span"), "{stdout}");
}

/// The long in the second model set has another fingerprint, so it fails its load check.
#[rstest]
fn the_binarys_backtest_stops_new_entries_on_a_model_set_failing_a_check_naming_it() {
    let catalog = backtest_catalog();
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, CONFIG).unwrap();
    let (start, end) = (t(), t() + SignedDuration::from_hours(36));
    let next = t() + SignedDuration::from_hours(24);
    publish(&models, t());
    publish_with(&models, next, |long| {
        long.manifest.fingerprint = "f".repeat(64);
    });

    let costs = ["--commission-rate", "0.00003", "--balance", "10000000 USD"];
    let (stdout, stderr) = backtest_at(&config_path, catalog.path(), &models, (start, end), &costs);

    let output = format!("{stdout}\n{stderr}");
    let refusal = format!("no new entry until the model set valid from {next} loads");
    assert!(output.contains(&refusal), "{output}");
    assert!(
        output.contains("the primary's long model: its fingerprint ffff"),
        "{output}"
    );
    assert!(
        stdout.contains(&format!(
            "Long model scores, out of sample, from {next} to {end}\n  Model valid from: none"
        )),
        "{stdout}"
    );
    assert!(
        stdout.contains(&format!(
            "Long model scores, out of sample, from {} to {next}\n  Model valid from: {}",
            t(),
            t()
        )),
        "{stdout}"
    );
}

/// Runs `subcommand` of the strategy in `config`'s directory with no environment, which keeps the
/// shell and any `.env` above the crate's root from supplying a venue credential. The run fails.
fn refused(
    subcommand: &str,
    config: &Path,
    catalog: &Path,
    models: &Path,
    args: &[String],
) -> (String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_helix-trader"))
        .env_clear()
        .current_dir(config.parent().unwrap())
        .args([subcommand, "model_ema", "--config"])
        .arg(config)
        .arg("--catalog")
        .arg(catalog)
        .arg("--models")
        .arg(models)
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success(), "{stdout}\n{stderr}");
    (stdout, stderr)
}

/// A config is refused at load, naming the key, if it declares the holdout, its minimums, a
/// calibration or `min_rows`, lacks `min_horizons`, sets it below one, sets a level's key of the
/// flat layout, naming where it now goes, or pairs a primary with a meta's rule. `train` refuses
/// it before any replay, so no store is made.
#[rstest]
#[case::a_holdout(
    replaced("min_horizons = 1", "min_horizons = 1\n    holdout = \"12h\""),
    "unknown field `holdout`"
)]
#[case::a_minimum_of_trades(
    replaced("min_horizons = 1", "min_horizons = 1\n    min_trades = 30"),
    "unknown field `min_trades`"
)]
#[case::a_minimum_expectancy(
    replaced("min_horizons = 1", "min_horizons = 1\n    min_expectancy = \"0.1R\""),
    "unknown field `min_expectancy`"
)]
#[case::no_minimum_of_horizons(replaced("min_horizons = 1\n", ""), "missing field `min_horizons`")]
#[case::a_minimum_of_no_horizon(of_min_horizons(0), "model.primary.min_horizons")]
#[case::a_min_rows(
    replaced("min_horizons = 1", "min_rows = 1"),
    "`min_rows` is now `min_horizons`"
)]
#[case::a_calibration(
    replaced("min_horizons = 1", "min_horizons = 1\n    calibration = \"12h\""),
    "`calibration` is no key"
)]
#[case::a_flat_window(
    replaced("retrain = \"24h\"", "retrain = \"24h\"\n    window = \"46h\""),
    "[model.primary]"
)]
#[case::a_primary_with_a_margin(
    replaced("margin = { long = \"any\" }", "margin = \"-1e9R\""),
    "model.primary.label.net_r.margin"
)]
#[case::a_metas_flat_margin(
    with_meta_section(&META.replace("label = { net_r = { margin = \"-1e9R\" } }", "margin = \"-1e9R\"")),
    "label = { net_r = { margin"
)]
#[case::a_meta_holdout(with_meta_section(&format!("{META}    holdout = \"6h\"\n")), "unknown field `holdout`")]
#[case::a_meta_minimum_of_trades(
    with_meta_section(&format!("{META}    min_trades = 30\n")),
    "unknown field `min_trades`"
)]
#[case::a_meta_minimum_expectancy(
    with_meta_section(&format!("{META}    min_expectancy = \"0R\"\n")),
    "unknown field `min_expectancy`"
)]
#[case::no_meta_minimum_of_horizons(
    with_meta_section(&META.replace("    min_horizons = 1\n", "")),
    "missing field `min_horizons`"
)]
#[case::a_meta_minimum_of_no_horizon(
    with_meta_section(&META.replace("min_horizons = 1", "min_horizons = 0")),
    "model.meta.min_horizons"
)]
#[case::a_meta_min_rows(
    with_meta_section(&META.replace("min_horizons = 1", "min_rows = 1")),
    "`min_rows` is now `min_horizons`"
)]
#[case::a_meta_calibration(
    with_meta_section(&format!("{META}    calibration = \"6h\"\n")),
    "`calibration` is no key"
)]
fn a_config_of_the_old_acceptance_or_without_room_to_fit_is_refused_at_load_naming_the_key(
    #[case] config: String,
    #[case] key: &str,
) {
    let catalog = walk(ic::at("00:00:00"), ic::at("06:00:00"));
    let dir = tempfile::tempdir().unwrap();
    let (config_path, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config_path, config).unwrap();

    let (stdout, stderr) = refused(
        "train",
        &config_path,
        catalog.path(),
        &models,
        &usd_args("train", dir.path()),
    );

    assert!(stderr.contains(key), "{key}: {stderr}");
    assert!(!stdout.contains("BacktestEngine"), "{stdout}");
    assert!(!models.exists());
}

fn eur_config() -> String {
    let (usd, eur) = (r#"balance = "10000000 USD""#, r#"balance = "10000000 EUR""#);
    assert!(CONFIG.contains(usd));
    CONFIG.replace(usd, eur)
}

/// A dataset balance in EUR is refused before any dataset day, replay or node, because IC's gold
/// has its P&L in USD.
#[rstest]
#[case::backtest("backtest")]
#[case::train("train")]
#[case::live("live")]
fn a_dataset_balance_in_another_currency_than_the_pnl_is_refused_before_any_node(
    #[case] subcommand: &str,
) {
    let catalog = walk(ic::at("00:00:00"), ic::at("06:00:00"));
    let dir = tempfile::tempdir().unwrap();
    let (config, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config, eur_config()).unwrap();
    let args = usd_args(subcommand, dir.path());

    let (stdout, stderr) = refused(subcommand, &config, catalog.path(), &models, &args);

    assert!(
        ["dataset balance", "EUR", "USD", ic::INSTRUMENT_ID]
            .iter()
            .all(|named| stderr.contains(named)),
        "{stderr}"
    );
    assert!(!stdout.contains("BacktestEngine"), "{stdout}");
    assert!(!dir.path().join("staging").exists());
}

fn converting_config(balance: &str) -> String {
    let (risk, usd) = (r#"risk = "0.5%""#, r#"balance = "10000000 USD""#);
    assert!(CONFIG.contains(risk) && CONFIG.contains(usd));
    let conversions = format!("{risk}\n    conversions = [\"{}\"]", ic::EURUSD);
    CONFIG
        .replace(risk, &conversions)
        .replace(usd, &format!("balance = \"{balance}\""))
}

/// Builds `walk`'s catalog of IC's gold over `[from, to)`, with IC's EURUSD at 1.24990 / 1.25010
/// every minute.
fn walk_with_eurusd(from: Timestamp, to: Timestamp) -> TempDir {
    let catalog = walk(from, to);
    ic::store_defined(
        catalog.path(),
        ic::pair(ic::EURUSD, Currency::EUR(), Currency::USD(), 5),
        ic::pair_quotes_over(ic::EURUSD, "1.24990", "1.25010", from, to),
        from,
        to,
    );
    catalog
}

/// A dataset balance in JPY is refused, because EURUSD, the pair the config converts through, does
/// not reach USD from JPY. The error names the pair as the catalog defines it.
#[rstest]
#[case::live("live")]
#[case::backtest("backtest")]
#[case::train("train")]
fn a_dataset_balance_its_conversions_do_not_reach_the_pnl_from_is_refused_before_any_node(
    #[case] subcommand: &str,
) {
    let catalog = walk_with_eurusd(ic::at("00:00:00"), ic::at("06:00:00"));
    let dir = tempfile::tempdir().unwrap();
    let (config, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config, converting_config("15000000 JPY")).unwrap();
    let args = usd_args(subcommand, dir.path());

    let (stdout, stderr) = refused(subcommand, &config, catalog.path(), &models, &args);

    assert!(
        [
            "dataset balance",
            "JPY",
            "USD",
            ic::INSTRUMENT_ID,
            ic::EURUSD
        ]
        .iter()
        .all(|named| stderr.contains(named)),
        "{stderr}"
    );
    assert!(!stdout.contains("BacktestEngine"), "{stdout}");
    assert!(!dir.path().join("staging").exists());
}

/// `train` builds the dataset at the balance converted at each row's rate.
#[rstest]
fn the_train_subcommand_accepts_a_dataset_balance_its_conversions_reach_the_pnl_from() {
    let catalog = walk_with_eurusd(
        ic::at("00:00:00") - SignedDuration::from_hours(3),
        t() + SignedDuration::from_hours(4),
    );
    let dir = tempfile::tempdir().unwrap();
    let (config, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    std::fs::write(&config, converting_config("10000000 EUR")).unwrap();

    let stdout = trained(&config, catalog.path(), &models, t());

    assert!(
        report(&stdout, t())[0].contains("published the model set"),
        "{stdout}"
    );
}

/// Returns the arguments of `subcommand` beyond config, catalog and store.
fn usd_args(subcommand: &str, dir: &Path) -> Vec<String> {
    let args: Vec<&str> = match subcommand {
        "backtest" => vec![
            "--start",
            "2026-07-21T03:00:00Z",
            "--end",
            "2026-07-21T05:00:00Z",
            "--commission-rate",
            "0.00003",
            "--balance",
            "10000000 USD",
        ],
        "train" => vec!["--at", "2026-07-21T05:00:00Z"],
        "live" => vec!["--staging"],
        _ => unreachable!("{subcommand}"),
    };
    let staging = (subcommand == "live").then(|| dir.join("staging").display().to_string());
    args.into_iter().map(String::from).chain(staging).collect()
}

#[rstest]
#[case::live("live")]
#[case::backtest("backtest")]
#[case::train("train")]
fn a_missing_catalog_is_refused_with_an_error_not_a_panic(#[case] subcommand: &str) {
    let dir = tempfile::tempdir().unwrap();
    let (config, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    let catalog = dir.path().join("no-catalog");
    std::fs::write(&config, CONFIG).unwrap();
    let args = usd_args(subcommand, dir.path());

    let (_, stderr) = refused(subcommand, &config, &catalog, &models, &args);

    assert!(!stderr.contains("panicked"), "{stderr}");
    assert!(stderr.contains(&catalog.display().to_string()), "{stderr}");
}

/// The refusal comes before any node is built and names `--catalog` and the instrument, not the
/// dataset balance.
#[rstest]
fn a_live_model_strategy_on_a_catalog_without_its_traded_instrument_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (config, models) = (dir.path().join("model_ema.toml"), dir.path().join("models"));
    let catalog = dir.path().join("catalog");
    std::fs::create_dir(&catalog).unwrap();
    std::fs::write(&config, CONFIG).unwrap();

    let (_, stderr) = refused(
        "live",
        &config,
        &catalog,
        &models,
        &usd_args("live", dir.path()),
    );

    assert!(
        stderr.contains("--catalog") && stderr.contains(ic::INSTRUMENT_ID),
        "{stderr}"
    );
    assert!(!stderr.contains("dataset balance"), "{stderr}");
    assert!(!dir.path().join("staging").exists());
}

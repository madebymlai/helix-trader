//! Command line with one subcommand per process (fill-catalog, backtest, live, train).
//!
//! Nautilus runs no two nodes of a process at once. So the retrain of a live node is a process of
//! its own, and a backtest runs its nodes one after another, disposing each before the next. A
//! strategy that trades on a model runs through `model::ModelStrategy`.

use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    pin::Pin,
    str::FromStr,
};

use anyhow::Context;
use clap::{Args, Parser, Subcommand, ValueEnum};
use helix_trader::{
    backtest::{self, Backtest, Commission, Latency},
    catalog,
    live::{Live, Recording},
    model::{
        ModelStrategy, dataset,
        handle::{Mode, SettledRows},
        launcher::{Launcher, RetrainActor},
        report::{Meter, Report},
        schedule::Retrain,
        targets::TargetRow,
        train::Trained,
    },
    strategy::{
        Part, PlainStrategy, StandardConfig, StrategyName, Visitor, requirements::DataRequirements,
    },
    venues::{self, HistoryVenueArgs, LiveVenueArgs},
};
use jiff::Timestamp;
use nautilus_common::logging::{
    bridge::init_tracing, init_logging, logger::LoggerConfig, writer::FileWriterConfig,
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    identifiers::{InstrumentId, TraderId},
    types::Money,
};

#[derive(Debug, Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Fills the Nautilus catalog with the strategy's history. OKX supplies the OKX instruments.
    /// LSE supplies the LSEDGE instruments, and the CME Group, XNAS and OPRA instruments that
    /// Databento defines. cTrader supplies the IC Markets and Pepperstone instruments. Interactive
    /// Brokers supplies the others.
    FillCatalog(FillCatalogArgs),
    /// Backtests the strategy over a window of the catalog and prints the results.
    Backtest(Box<BacktestArgs>),
    /// Runs the strategy on a live node with Interactive Brokers, IC Markets, Pepperstone or OKX.
    /// Stops on Ctrl-C.
    Live(Box<LiveArgs>),
    /// Trains the strategy's models at one time, or at each retrain time in a span, for those
    /// without a model valid from that time. Replays the days its dataset lacks. Prints a report
    /// for each train: the model set published or already published, or why the train failed, plus
    /// its times, memory, dataset days, rows per slice and each calibrated level's picks of its
    /// window's rows. Fails if any train failed.
    Train(Box<TrainArgs>),
}

#[derive(Debug, Args)]
struct RunArgs {
    /// The strategy whose instruments and warmup are used.
    strategy: StrategyName,
    /// The strategy's TOML config.
    #[arg(long)]
    config: PathBuf,
    /// Window start: a UTC date (2024-01-02) or an RFC 3339 timestamp.
    #[arg(long, value_parser = parse_time)]
    start: Timestamp,
    /// Window end, same format as --start.
    #[arg(long, value_parser = parse_time)]
    end: Timestamp,
    /// The catalog directory.
    #[arg(long, default_value = "catalog")]
    catalog: PathBuf,
}

impl RunArgs {
    fn window(&self) -> anyhow::Result<(Timestamp, Timestamp)> {
        let (start, end) = (self.start, self.end);
        anyhow::ensure!(start < end, "start {start} must be before end {end}");
        Ok((start, end))
    }
}

#[derive(Debug, Args)]
struct FillCatalogArgs {
    #[command(flatten)]
    run: RunArgs,
    #[command(flatten)]
    venues: HistoryVenueArgs,
}

#[derive(Debug, Args)]
struct BacktestArgs {
    #[command(flatten)]
    run: RunArgs,
    #[command(flatten)]
    commission: CommissionArgs,
    /// Starting balance of the simulated account, for example "10000 EUR"; a model strategy's
    /// dataset runs use its config's (`[model] dataset`).
    #[arg(long, value_parser = parse_money)]
    balance: Money,
    /// The latency of the simulated account's venues, a duration such as "150ms". Each order
    /// command reaches a venue that long after it is sent, and a market order fills on the first
    /// quote from then on. Left out, there is none. A model strategy's dataset runs use its
    /// config's (`[model] dataset`).
    #[arg(long, value_parser = Latency::from_str)]
    latency: Option<Latency>,
    /// The model store that a strategy trading on a model reads its models from. At each
    /// decision, it reads the latest model valid then. A backtest trains none, but `train` does.
    /// The backtest refuses to run if the store holds no model to trade on at its start.
    #[arg(long, default_value = "models")]
    models: PathBuf,
    /// The Parquet file to write each position of the run to, one row each, open ones included:
    /// Nautilus' columns of a position, whether it is an archived cycle, then the R its trade was
    /// sent at, the expected R of the model decision that sent it and the bid and ask quoted at its
    /// send. Left out, none is written.
    #[arg(long, value_parser = parse_trades_file)]
    trades: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct TrainArgs {
    /// The strategy whose model is trained.
    strategy: StrategyName,
    /// The strategy's TOML config.
    #[arg(long)]
    config: PathBuf,
    /// The one time to train at, the models' valid-from. Same format as --start. A strategy never
    /// retrained is trained so alone.
    #[arg(long, value_parser = parse_time, required_unless_present = "from", conflicts_with = "from")]
    at: Option<Timestamp>,
    /// The start of a span to train over instead. It trains at each retrain time in order, which
    /// are the times a backtest from --from to --to trades on, starting from the last one not
    /// after --from. Same format as --start.
    #[arg(long, value_parser = parse_time, requires = "to")]
    from: Option<Timestamp>,
    /// The end of the span, in the same format. A retrain time at the end is not trained, because
    /// a backtest ending there trades no model valid from it.
    #[arg(long, value_parser = parse_time, requires = "from")]
    to: Option<Timestamp>,
    /// The catalog directory: the data replayed, and the dataset.
    #[arg(long, default_value = "catalog")]
    catalog: PathBuf,
    /// The model store the model is published in.
    #[arg(long, default_value = "models")]
    models: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trains {
    At(Timestamp),
    Over { from: Timestamp, to: Timestamp },
}

impl TrainArgs {
    fn trains(&self) -> anyhow::Result<Trains> {
        match (self.at, self.from, self.to) {
            (Some(at), None, None) => Ok(Trains::At(at)),
            (None, Some(from), Some(to)) => {
                anyhow::ensure!(from < to, "--from {from} must be before --to {to}");
                Ok(Trains::Over { from, to })
            }
            times => unreachable!("clap requires --at or both --from and --to: {times:?}"),
        }
    }
}

#[derive(Debug, Args)]
#[group(required = true, multiple = false)]
struct CommissionArgs {
    /// Commission charged once per order, for example "3 EUR".
    #[arg(long, value_parser = Commission::per_order)]
    commission: Option<Commission>,
    /// Commission rate on the value of each fill, with no minimum, for example 0.0005 (0.05%).
    #[arg(long, value_parser = Commission::rate)]
    commission_rate: Option<Commission>,
    /// Commission charged on each unit of quantity in each fill, for example "0.035 USD" (3.5 USD
    /// per 100 oz of gold, Pepperstone's). Each fill's charge is rounded to the currency's
    /// precision.
    #[arg(long, value_parser = Commission::per_quantity)]
    commission_per_quantity: Option<Commission>,
}

impl CommissionArgs {
    fn commission(&self) -> Commission {
        [
            self.commission,
            self.commission_rate,
            self.commission_per_quantity,
        ]
        .into_iter()
        .flatten()
        .next()
        .expect("clap requires one commission flag")
    }
}

#[derive(Debug, Args)]
struct LiveArgs {
    /// The strategy to run.
    strategy: StrategyName,
    /// The strategy's TOML config.
    #[arg(long)]
    config: PathBuf,
    #[command(flatten)]
    venues: LiveVenueArgs,
    /// The node's trader, whose cache in Redis each run loads. Live processes running at once
    /// each need their own, and on one venue account their own tag, the part after the last
    /// hyphen. Nautilus puts only the tag in client order, order list and
    /// position ids, so `HELIX-001` and `OTHER-001` collide. Parsed by the checked `FromStr`,
    /// since clap would otherwise pick `TraderId: From<&str>`, which panics.
    #[arg(long, default_value = "HELIX-001", value_parser = TraderId::from_str)]
    trader_id: TraderId,
    /// The catalog directory. The warmup is read from it first, and a cTrader broker's history is
    /// written back to it. A strategy trading on a model requires it to exist and to hold the
    /// instruments the strategy trades.
    #[arg(long, default_value = "catalog")]
    catalog: PathBuf,
    /// The directory outside the catalog where the node stages the data it streams. It also keeps
    /// each trader's instance id.
    #[arg(long, default_value = "staging")]
    staging: PathBuf,
    /// The model store that a strategy trading on a model reads its models from. At each decision
    /// it reads the latest model valid then, and its retrains publish in the same store. Defaults
    /// to the store in its config, keyed by `[model] dataset`.
    #[arg(long, default_value = "models")]
    models: PathBuf,
}

impl LiveArgs {
    /// The arguments of the node's retrain `train`, except its `--at`, which the launcher gives
    /// (`Launcher::process`).
    fn train_args(&self) -> Vec<OsString> {
        let strategy = self
            .strategy
            .to_possible_value()
            .expect("every strategy has a name");
        let mut args: Vec<OsString> = vec!["train".into(), strategy.get_name().into()];
        args.extend([
            "--config".into(),
            self.config.clone().into_os_string(),
            "--catalog".into(),
            self.catalog.clone().into_os_string(),
        ]);
        args.extend(["--models".into(), self.models.clone().into_os_string()]);
        args
    }

    fn recording(&self) -> Recording {
        Recording {
            staging: self.staging.clone(),
        }
    }
}

fn parse_time(s: &str) -> Result<Timestamp, String> {
    s.parse::<UnixNanos>()
        .map(Timestamp::from)
        .map_err(|e| e.to_string())
}

/// Refuses a trades file that names no file, such as `/` or `out/..`, before the run.
fn parse_trades_file(s: &str) -> Result<PathBuf, String> {
    let path = PathBuf::from(s);
    match path.file_name() {
        Some(_) => Ok(path),
        None => Err(format!("{s} names no file")),
    }
}

/// Explicit, since clap would otherwise pick `Money: From<&str>`, which panics.
fn parse_money(s: &str) -> Result<Money, String> {
    s.parse()
}

fn load_config<P: Part>(path: &Path) -> anyhow::Result<StandardConfig<P>> {
    let read = || StandardConfig::load(&fs::read_to_string(path)?);
    read().with_context(|| format!("loading the config {}", path.display()))
}

fn data_requirements(strategy: StrategyName, path: &Path) -> anyhow::Result<DataRequirements> {
    strategy.visit(Requirements(path))
}

struct Requirements<'a>(&'a Path);

impl Visitor for Requirements<'_> {
    type Output = anyhow::Result<DataRequirements>;

    fn plain<S: PlainStrategy>(self) -> Self::Output {
        Ok(load_config::<S::Params>(self.0)?.data_requirements())
    }

    fn model<S: ModelStrategy>(self) -> Self::Output {
        Ok(load_config::<S::Params>(self.0)?.data_requirements())
    }
}

fn logger_config(spec: Result<String, std::env::VarError>) -> anyhow::Result<LoggerConfig> {
    match spec {
        Err(std::env::VarError::NotPresent) => Ok(LoggerConfig::default()),
        spec => LoggerConfig::from_spec(&spec?).context("parsing NAUTILUS_LOG"),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Before parsing, since arguments fall back on the environment
    dotenvy::dotenv().ok();
    // Before any config loads, since its custom series are checked against Nautilus' registry
    venues::register_custom_data();

    match Cli::parse().command {
        Command::FillCatalog(args) => run_fill_catalog(args).await,
        Command::Backtest(args) => run_backtest(&args),
        Command::Live(args) => run_live(*args).await,
        Command::Train(args) => run_train(&args),
    }
}

async fn run_fill_catalog(args: FillCatalogArgs) -> anyhow::Result<()> {
    let (start, end) = args.run.window()?;
    let requirements = data_requirements(args.run.strategy, &args.run.config)?;
    // A fill whose catalog lacks nothing runs no node, so install Nautilus' logger here, as its
    // logging guide says for a run without a kernel.
    let _log_guard = init_logging(
        TraderId::default(),
        UUID4::new(),
        logger_config(std::env::var("NAUTILUS_LOG"))?,
        FileWriterConfig::default(),
    )?;
    init_tracing()?;
    let catalog_dir = &args.run.catalog;
    fs::create_dir_all(catalog_dir)
        .with_context(|| format!("creating the catalog {}", catalog_dir.display()))?;
    venues::fill_history(&requirements, start, end, &args.venues, catalog_dir).await
}

/// Runs the strategy over the window of the catalog and prints the results.
///
/// A strategy trading on a model trades on the models that `train` published (`model::walk`). It
/// builds its dataset over the span in this process and prints the out-of-sample scores of its
/// models.
fn run_backtest(args: &BacktestArgs) -> anyhow::Result<()> {
    let (start, end) = args.run.window()?;
    // The node installs Nautilus' logger from its engine config
    let logging = logger_config(std::env::var("NAUTILUS_LOG"))?;
    let dataset_logging = logging.clone();
    let backtest = |requirements: DataRequirements, pairs: &[InstrumentId]| Backtest {
        catalog: args.run.catalog.clone(),
        bar_types: requirements.bar_types,
        start,
        end,
        ticks: requirements.ticks,
        custom: requirements.custom,
        options: requirements.options,
        commission: args.commission.commission(),
        latency: args.latency,
        pairs: pairs.to_vec(),
        balance: args.balance,
        logging,
    };
    args.run.strategy.visit(Backtesting {
        args,
        dataset_logging,
        backtest,
    })
}

struct Backtesting<'a, B> {
    args: &'a BacktestArgs,
    dataset_logging: LoggerConfig,
    backtest: B,
}

impl<B: FnOnce(DataRequirements, &[InstrumentId]) -> Backtest> Visitor for Backtesting<'_, B> {
    type Output = anyhow::Result<()>;

    fn plain<S: PlainStrategy>(self) -> Self::Output {
        let (start, _) = self.args.run.window()?;
        let config = load_config::<S::Params>(&self.args.run.config)?;
        let requirements = config.data_requirements();
        let warmup = requirements.warmup;
        let backtest = (self.backtest)(requirements, &config.trade.untraded_pairs());
        backtest.refuse_accounts(&config.trade)?;
        let outcome = backtest.run_after_warmup(S::backtest(config, start)?, warmup)?;
        print!("{}", backtest::report(&outcome));
        write_trades(self.args, &outcome)
    }

    fn model<S: ModelStrategy>(self) -> Self::Output {
        backtest_on_models::<S>(self.args, self.dataset_logging, self.backtest)
    }
}

/// Runs the backtest of `args` for the model strategy `S` on the models in its store.
///
/// Refuses to run, before any replay, if the store holds no model to trade on at the start
/// (`WalkForward::untrained`). The error names the retrain time there and the `train` that fills
/// it. Each node is disposed before the next starts, which Nautilus supports.
fn backtest_on_models<S: ModelStrategy>(
    args: &BacktestArgs,
    logging: LoggerConfig,
    backtest: impl FnOnce(DataRequirements, &[InstrumentId]) -> Backtest,
) -> anyhow::Result<()> {
    let (start, end) = args.run.window()?;
    let config = load_config::<S::Params>(&args.run.config)?;
    let requirements = config.data_requirements();
    let warmup = requirements.warmup;
    let backtest = backtest(requirements, &config.trade.untraded_pairs());
    backtest.refuse_accounts(&config.trade)?;
    let (catalog, models) = (&args.run.catalog, &args.models);
    let run = DatasetRun {
        catalog: catalog.clone(),
        logging,
    };
    run.refuse_balance::<S>(&config)?;
    let walk = S::walk_forward(&config, catalog, models)?;
    if let Some(at) = walk.untrained(start, end)? {
        let train = format!(
            "helix-trader train {} --config {} --catalog {} --models {}",
            strategy_name(args.run.strategy),
            args.run.config.display(),
            catalog.display(),
            models.display()
        );
        let span = match config.model().retrain {
            Retrain::Every(_) => format!(", or over its span, `{train} --from {start} --to {end}`"),
            Retrain::Never => String::new(),
        };
        anyhow::bail!(
            "the store {} holds no model to trade on at the backtest's start {start}, and a \
             backtest trains none: train at its retrain time {at} first, `{train} --at {at}`{span}",
            models.display()
        );
    }
    let dataset = S::dataset(&config, catalog)?;
    let (first, last) = dataset::days(start, end);
    let built = dataset.build(first, last, |from, to| run.replay::<S>(&config, from, to))?;
    if let (Some(from), Some(to)) = (built.first(), built.last()) {
        println!("built {} days of the dataset, {from} to {to}", built.len());
    }
    let mode = Mode::Backtest {
        models: models.clone(),
        deciding_from: start,
    };
    let trained_at = config.model().dataset;
    let outcome = backtest.run_after_warmup(S::new(config, mode)?, warmup)?;
    print!("{}", backtest::report(&outcome));
    let (commission, balance) = (args.commission.commission(), args.balance);
    match args.latency {
        None => {
            println!(
                "Run at: commission {commission}, balance {balance} (--commission, --balance)"
            );
        }
        Some(latency) => println!(
            "Run at: commission {commission}, balance {balance}, latency {latency} (--commission, \
             --balance, --latency)"
        ),
    }
    println!("Models trained at: {trained_at} ([model] dataset)");
    write_trades(args, &outcome)?;
    print!("{}", walk.scores(start, end)?);
    Ok(())
}

/// Writes the positions of `outcome` to the trades file `args` names, if any, and says so.
fn write_trades(args: &BacktestArgs, outcome: &backtest::Outcome) -> anyhow::Result<()> {
    let Some(path) = &args.trades else {
        return Ok(());
    };
    outcome.trades.write(path)?;
    println!(
        "Trades: {} positions written to {}",
        outcome.trades.batch().num_rows(),
        path.display()
    );
    Ok(())
}

async fn run_live(args: LiveArgs) -> anyhow::Result<()> {
    let live = Live {
        trader_id: args.trader_id,
        venues: args.venues.clone(),
        logging: logger_config(std::env::var("NAUTILUS_LOG"))?,
        catalog: args.catalog.clone(),
        recording: args.recording(),
    };
    args.strategy
        .visit(Running {
            args: &args,
            live: &live,
        })
        .await
}

struct Running<'a> {
    args: &'a LiveArgs,
    live: &'a Live,
}

impl<'a> Visitor for Running<'a> {
    type Output = Pin<Box<dyn Future<Output = anyhow::Result<()>> + 'a>>;

    fn plain<S: PlainStrategy>(self) -> Self::Output {
        Box::pin(async move {
            let config = load_config::<S::Params>(&self.args.config)?;
            let requirements = config.data_requirements();
            let strategy = S::live(config)?;
            self.live
                .run(&requirements, &strategy.warmup(), strategy, None)
                .await
        })
    }

    fn model<S: ModelStrategy>(self) -> Self::Output {
        Box::pin(live_on_models::<S>(self.args, self.live))
    }
}

/// Runs the model strategy `S` of `args` on `live` beside its retrain actor (`RetrainActor`).
///
/// Each retrain is a child process (`LiveArgs::train_args`).
///
/// Before any node is built, it refuses:
/// - A catalog without the traded instruments or the pairs of `[trade] conversions`.
/// - A dataset balance that the pairs do not reach.
///
/// It warns when the store holds no model to trade on yet (`ModelStore::trades_by`).
async fn live_on_models<S: ModelStrategy>(args: &LiveArgs, live: &Live) -> anyhow::Result<()> {
    let config = load_config::<S::Params>(&args.config)?;
    let program = std::env::current_exe().context("finding this binary to retrain")?;
    let traded = catalog::instruments(&args.catalog, &config.trade.instrument_ids()).context(
        "a model strategy runs live only on a --catalog holding the instruments it trades, \
         which its models and retrains are built from",
    )?;
    let pairs = catalog::instruments(&args.catalog, config.trade.conversions.pairs()).context(
        "a model strategy runs live only on a --catalog holding the pairs of [trade] \
         conversions, which its retrains convert the dataset balance through",
    )?;
    backtest::refuse_balance(config.model().dataset.balance, &traded, &pairs)
        .context(DATASET_BALANCE)?;
    let models = S::blueprint(&config)?.model_store(&args.models)?;
    if !models.trades_by(Timestamp::from(get_atomic_clock_realtime().get_time_ns()))? {
        eprintln!(
            "warning: no model to trade on yet in {}: the strategy makes no trade until one is \
             published there, by `train` or by a retrain",
            models.directory().display()
        );
    }
    let requirements = config.data_requirements();
    let retraining = RetrainActor::new(
        config.strategy_id(),
        config.model().retrain,
        args.catalog.clone(),
        requirements.clone(),
        models,
        Launcher::process(program, args.train_args()),
    );
    let mode = Mode::Live {
        models: args.models.clone(),
        limits: venues::stream_limits(&requirements).await?,
    };
    let strategy = S::new(config, mode)?;
    live.run(&requirements, &strategy.warmup(), strategy, retraining)
        .await
}

const DATASET_BALANCE: &str = "the dataset balance ([model] dataset), which a model's targets and \
                               the decisions' payoff features are sized at";

/// The dataset runs of a process.
///
/// They run the strategy over the catalog in `Mode::Dataset`, on hedging venues
/// (`model::targets`), on the venue that its config declares (`[model] dataset`). The balance is
/// the equity that the reference stake of the targets is based on. The trades leave it whole and
/// margin nothing (`Backtest::run_dataset`).
struct DatasetRun {
    catalog: PathBuf,
    logging: LoggerConfig,
}

impl DatasetRun {
    /// Refuses the runs, before any starts, unless the strategy's `[trade] conversions` reach the
    /// P&L currency of each traded instrument from the balance currency
    /// (`backtest::refuse_balance`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The catalog cannot be read.
    /// - A traded instrument or a pair is not in the catalog.
    /// - The pairs do not reach the P&L currency of a traded instrument from the balance
    ///   currency.
    fn refuse_balance<S: ModelStrategy>(
        &self,
        config: &StandardConfig<S::Params>,
    ) -> anyhow::Result<()> {
        let traded = catalog::instruments(&self.catalog, &config.trade.instrument_ids())
            .context("reading the instruments traded")?;
        let pairs = catalog::instruments(&self.catalog, config.trade.conversions.pairs())
            .context("reading the pairs of [trade] conversions")?;
        backtest::refuse_balance(config.model().dataset.balance, &traded, &pairs)
            .context(DATASET_BALANCE)
    }

    /// Returns the rows that the model strategy `S` of `config` settles over `[start, end]`.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The strategy cannot be built.
    /// - The run fails.
    /// - A target's order was denied, or a side's reference size rounds to none
    ///   (`SettledRows::take`).
    fn replay<S: ModelStrategy>(
        &self,
        config: &StandardConfig<S::Params>,
        start: Timestamp,
        end: Timestamp,
    ) -> anyhow::Result<Vec<TargetRow>> {
        let requirements = config.data_requirements();
        let rows = SettledRows::default();
        let mode = Mode::Dataset { rows: rows.clone() };
        let venue = config.model().dataset;
        let backtest = Backtest {
            catalog: self.catalog.clone(),
            bar_types: requirements.bar_types,
            ticks: requirements.ticks,
            custom: requirements.custom,
            options: requirements.options,
            start,
            end,
            commission: venue.commission,
            latency: venue.latency,
            pairs: config.trade.untraded_pairs(),
            balance: venue.balance,
            logging: self.logging.clone(),
        };
        backtest.run_dataset(S::new(config.clone(), mode)?)?;
        rows.take()
    }
}

fn print_report(meter: &mut Meter, at: Timestamp, trained: &Trained) {
    let usage = meter.lap();
    print!("{}", Report { at, trained, usage });
}

/// Prints the report of the train at `at`.
///
/// # Errors
///
/// Returns an error if the train failed, so the live node that started it knows why.
fn reported(mut meter: Meter, at: Timestamp, trained: &Trained) -> anyhow::Result<()> {
    print_report(&mut meter, at, trained);
    anyhow::ensure!(trained.succeeded(), "{}", trained.outcome);
    Ok(())
}

/// Prints the report of each train `run` emits as it comes. A failed train does not stop the next.
///
/// # Errors
///
/// Returns an error if `run` fails or any train failed.
fn reported_over(
    mut meter: Meter,
    run: impl FnOnce(&mut dyn FnMut(Timestamp, Trained)) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let (mut count, mut failed) = (0, vec![]);
    run(&mut |at, trained| {
        count += 1;
        print_report(&mut meter, at, &trained);
        if !trained.succeeded() {
            failed.push(format!("  {at}: {}", trained.outcome));
        }
    })?;
    anyhow::ensure!(
        failed.is_empty(),
        "the trains at {} of the span's {count} retrain times failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
    Ok(())
}

fn run_train(args: &TrainArgs) -> anyhow::Result<()> {
    let meter = Meter::start();
    let trains = args.trains()?;
    let run = DatasetRun {
        catalog: args.catalog.clone(),
        logging: logger_config(std::env::var("NAUTILUS_LOG"))?,
    };
    args.strategy.visit(Training {
        args,
        trains,
        run: &run,
        meter,
    })
}

struct Training<'a> {
    args: &'a TrainArgs,
    trains: Trains,
    run: &'a DatasetRun,
    meter: Meter,
}

impl Visitor for Training<'_> {
    type Output = anyhow::Result<()>;

    fn plain<S: PlainStrategy>(self) -> Self::Output {
        let name = strategy_name(self.args.strategy);
        anyhow::bail!("the {name} strategy trades on no model")
    }

    fn model<S: ModelStrategy>(self) -> Self::Output {
        train::<S>(self.args, self.trains, self.run, self.meter)
    }
}

fn train<S: ModelStrategy>(
    args: &TrainArgs,
    trains: Trains,
    run: &DatasetRun,
    meter: Meter,
) -> anyhow::Result<()> {
    let config = load_config::<S::Params>(&args.config)?;
    run.refuse_balance::<S>(&config)?;
    let training = S::training(&config, &args.catalog, &args.models)?;
    let replay = |start, end| run.replay::<S>(&config, start, end);
    match trains {
        Trains::At(at) => reported(meter, at, &training.train_at(at, replay)),
        Trains::Over { from, to } => {
            training
                .retrain_times(from, to)
                .context("training over --from to --to; train it --at its one time")?;
            reported_over(meter, |on_trained| {
                training.train_over(from, to, replay, on_trained)
            })
        }
    }
}

fn strategy_name(strategy: StrategyName) -> String {
    strategy
        .to_possible_value()
        .expect("every strategy has a name")
        .get_name()
        .to_string()
}

#[cfg(test)]
mod tests {

    use helix_trader::model::train::{Failure, Outcome};
    use jiff::SignedDuration;
    use rstest::rstest;

    use super::*;

    fn parse_command(subcommand: &str, args: &[&str]) -> Result<Command, clap::Error> {
        let argv = ["helix-trader", subcommand]
            .into_iter()
            .chain(args.iter().copied());
        Cli::try_parse_from(argv).map(|cli| cli.command)
    }

    fn fill_catalog_args(command: Command) -> FillCatalogArgs {
        match command {
            Command::FillCatalog(args) => args,
            command => panic!("{command:?}"),
        }
    }

    fn parse(args: &[&str]) -> Result<FillCatalogArgs, clap::Error> {
        parse_command("fill-catalog", args).map(fill_catalog_args)
    }

    fn backtest_args(command: Command) -> BacktestArgs {
        match command {
            Command::Backtest(args) => *args,
            command => panic!("{command:?}"),
        }
    }

    fn parse_backtest(args: &[&str]) -> Result<BacktestArgs, clap::Error> {
        parse_command("backtest", args).map(backtest_args)
    }

    const REQUIRED: [&str; 7] = [
        "ema",
        "--config",
        "ema.toml",
        "--start",
        "2024-01-02",
        "--end",
        "2024-03-01T12:30:00Z",
    ];

    fn backtest_required() -> Vec<&'static str> {
        let mut argv = REQUIRED.to_vec();
        argv.extend(["--commission", "3 EUR", "--balance", "10000 EUR"]);
        argv
    }

    #[rstest]
    fn parses_fill_catalog_over_a_window_of_the_catalog() {
        let args = parse(&REQUIRED).unwrap();
        assert_eq!(args.run.strategy, StrategyName::Ema);
        assert_eq!(args.run.config, PathBuf::from("ema.toml"));
        assert_eq!(
            args.run.start,
            "2024-01-02T00:00:00Z".parse::<Timestamp>().unwrap()
        );
        assert_eq!(
            args.run.end,
            "2024-03-01T12:30:00Z".parse::<Timestamp>().unwrap()
        );
        assert_eq!(args.run.catalog, PathBuf::from("catalog"));
    }

    #[rstest]
    fn fill_catalog_takes_the_ib_client_id() {
        let mut argv = REQUIRED.to_vec();
        argv.extend(["--client-id", "12"]);
        assert!(parse(&argv).is_ok());
    }

    #[rstest]
    fn parses_a_backtest_with_its_costs() {
        let args = parse_backtest(&backtest_required()).unwrap();
        assert_eq!(args.run.strategy, StrategyName::Ema);
        assert_eq!(args.run.config, PathBuf::from("ema.toml"));
        assert_eq!(
            args.run.end,
            "2024-03-01T12:30:00Z".parse::<Timestamp>().unwrap()
        );
        assert_eq!(args.run.catalog, PathBuf::from("catalog"));
        assert_eq!(
            args.commission.commission(),
            Commission::PerOrder(Money::from("3 EUR"))
        );
        assert_eq!(args.balance, Money::from("10000 EUR"));
    }

    fn backtest_with<'a>(commission: &[&'a str]) -> Vec<&'a str> {
        let mut argv = REQUIRED.to_vec();
        argv.extend(["--balance", "10000 EUR"]);
        argv.extend(commission);
        argv
    }

    #[rstest]
    #[case::an_amount(["--commission", "3 EUR"])]
    #[case::a_rate(["--commission-rate", "0.0005"])]
    #[case::an_amount_per_quantity(["--commission-per-quantity", "0.035 EUR"])]
    fn a_backtest_takes_a_commission_of_any_of_the_three_kinds(#[case] one: [&str; 2]) {
        assert!(parse_backtest(&backtest_with(&one)).is_ok());
    }

    /// Pepperstone's gold: 3.5 USD per 100 oz, so 0.035 USD an ounce, not rounded to 0.04 USD.
    #[rstest]
    fn a_commission_per_quantity_is_its_exact_amount_per_unit() {
        let args =
            parse_backtest(&backtest_with(&["--commission-per-quantity", "0.035 USD"])).unwrap();
        let exact = Money::from_str_exact("0.035 USD").unwrap();
        assert_eq!(args.commission.commission(), Commission::PerQuantity(exact));
    }

    #[rstest]
    fn a_backtest_takes_the_latency_of_its_venues_as_a_duration() {
        let mut argv = backtest_required();
        argv.extend(["--latency", "150ms"]);
        let at_150ms = Latency::try_from(SignedDuration::from_millis(150)).unwrap();

        assert_eq!(parse_backtest(&argv).unwrap().latency, Some(at_150ms));
        let last = argv.len() - 1;
        argv[last] = "PT0.15S";
        assert_eq!(parse_backtest(&argv).unwrap().latency, Some(at_150ms));
    }

    #[rstest]
    fn a_backtest_without_a_latency_has_none() {
        assert_eq!(parse_backtest(&backtest_required()).unwrap().latency, None);
    }

    fn live_args(command: Command) -> LiveArgs {
        match command {
            Command::Live(args) => *args,
            command => panic!("{command:?}"),
        }
    }

    fn parse_live(args: &[&str]) -> Result<LiveArgs, clap::Error> {
        parse_command("live", args).map(live_args)
    }

    #[rstest]
    #[case::by_default(&[], "HELIX-001", "staging", "catalog")]
    #[case::as_another_trader(&["--trader-id", "HELIX-002"], "HELIX-002", "staging", "catalog")]
    #[case::staging_elsewhere(&["--staging", "/data/staging"], "HELIX-001", "/data/staging", "catalog")]
    #[case::on_another_catalog(&["--catalog", "/data/catalog"], "HELIX-001", "staging", "/data/catalog")]
    fn parses_live_with_its_strategy_config_and_catalog(
        #[case] given: &[&str],
        #[case] trader_id: &str,
        #[case] staging: &str,
        #[case] catalog: &str,
    ) {
        let argv = [&["ema", "--config", "ema.toml"][..], given].concat();
        let args = parse_live(&argv).unwrap();
        assert_eq!(args.strategy, StrategyName::Ema);
        assert_eq!(args.config, PathBuf::from("ema.toml"));
        assert_eq!(args.trader_id, TraderId::from(trader_id));
        assert_eq!(args.staging, PathBuf::from(staging));
        assert_eq!(args.catalog, PathBuf::from(catalog));
    }

    #[rstest]
    fn logger_config_defaults_when_unset_and_rejects_a_spec_not_unicode() {
        assert_eq!(
            logger_config(Err(std::env::VarError::NotPresent)).unwrap(),
            LoggerConfig::default()
        );
        let not_unicode = std::ffi::OsString::from("x");
        assert!(logger_config(Err(std::env::VarError::NotUnicode(not_unicode))).is_err());
    }

    fn train_args(command: Command) -> TrainArgs {
        match command {
            Command::Train(args) => *args,
            command => panic!("{command:?}"),
        }
    }

    fn parse_train(args: &[&str]) -> Result<TrainArgs, clap::Error> {
        parse_command("train", args).map(train_args)
    }

    const TRAIN: [&str; 5] = [
        "model_ema",
        "--config",
        "model_ema.toml",
        "--at",
        "2026-10-23",
    ];

    #[rstest]
    fn parses_a_train_at_a_time_into_the_models_store() {
        let args = parse_train(&TRAIN).unwrap();
        assert_eq!(args.strategy, StrategyName::ModelEma);
        assert_eq!(args.config, PathBuf::from("model_ema.toml"));
        assert_eq!(
            args.trains().unwrap(),
            Trains::At("2026-10-23T00:00:00Z".parse().unwrap())
        );
        assert_eq!(args.catalog, PathBuf::from("catalog"));
        assert_eq!(args.models, PathBuf::from("models"));
    }

    fn parse_train_over(from: &str, to: &str) -> Result<TrainArgs, clap::Error> {
        let argv = [&TRAIN[..3], &["--from", from, "--to", to]].concat();
        parse_train(&argv)
    }

    #[rstest]
    fn parses_a_train_over_a_span() {
        let args = parse_train_over("2026-10-21", "2026-10-23T12:00:00Z").unwrap();

        assert_eq!(
            args.trains().unwrap(),
            Trains::Over {
                from: "2026-10-21T00:00:00Z".parse().unwrap(),
                to: "2026-10-23T12:00:00Z".parse().unwrap(),
            }
        );
    }

    /// A span ending at or before its start trains at no time, so it is refused. The error names
    /// both ends.
    #[rstest]
    #[case::ending_before_it_starts("2026-10-23", "2026-10-21")]
    #[case::ending_where_it_starts("2026-10-23", "2026-10-23")]
    fn a_train_over_an_empty_span_is_refused(#[case] from: &str, #[case] to: &str) {
        let err = parse_train_over(from, to)
            .unwrap()
            .trains()
            .unwrap_err()
            .to_string();

        assert!(
            err.contains(&format!("{from}T00:00:00Z")) && err.contains(&format!("{to}T00:00:00Z")),
            "{err}"
        );
    }

    #[rstest]
    fn backtest_and_live_read_models_from_models_unless_told_otherwise() {
        assert_eq!(
            parse_backtest(&backtest_required()).unwrap().models,
            PathBuf::from("models")
        );
        let mut argv = backtest_required();
        argv.extend(["--models", "/data/models"]);
        assert_eq!(
            parse_backtest(&argv).unwrap().models,
            PathBuf::from("/data/models")
        );
        let args = parse_live(&["model_ema", "--config", "model_ema.toml"]).unwrap();
        assert_eq!(args.models, PathBuf::from("models"));
    }

    #[rstest]
    fn a_failed_train_fails_with_the_reason() {
        let t: Timestamp = "2026-10-23T00:00:00Z".parse().unwrap();
        let kept = Outcome::Failed(Failure::Error(
            "36 rows to fit fold 5 of 5 on, fewer than min_horizons 37".to_string(),
        ));
        let published = Outcome::Published {
            model_set: PathBuf::from("models/2026-10-23T00:00:00Z"),
        };
        let already = Outcome::AlreadyPublished;

        let err = reported(Meter::start(), t, &kept.into())
            .unwrap_err()
            .to_string();

        assert!(err.contains("36") && err.contains("37"), "{err}");
        assert!(reported(Meter::start(), t, &published.into()).is_ok());
        assert!(reported(Meter::start(), t, &already.into()).is_ok());
    }

    const LIVE: [&str; 3] = ["model_ema", "--config", "model_ema.toml"];

    fn started_train(live: &LiveArgs) -> TrainArgs {
        let argv: Vec<String> = live
            .train_args()
            .into_iter()
            .map(|arg| arg.into_string().unwrap())
            .collect();
        let (subcommand, args) = argv.split_first().unwrap();
        assert_eq!(subcommand, "train");
        let mut args: Vec<&str> = args.iter().map(String::as_str).collect();
        args.extend(["--at", "2026-10-23"]);
        parse_train(&args).unwrap()
    }

    #[rstest]
    fn a_live_nodes_retrain_parses_as_train_on_its_files_and_store() {
        let mut argv = LIVE.to_vec();
        argv.extend(["--catalog", "/data/catalog", "--models", "/data/models"]);

        let train = started_train(&parse_live(&argv).unwrap());

        assert_eq!(train.strategy, StrategyName::ModelEma);
        assert_eq!(train.config, PathBuf::from("model_ema.toml"));
        assert_eq!(train.catalog, PathBuf::from("/data/catalog"));
        assert_eq!(train.models, PathBuf::from("/data/models"));
    }

    #[rstest]
    fn every_subcommand_takes_the_strategy_by_name() {
        let backtest = backtest_required();
        let live = ["ema", "--config", "ema.toml"];

        for (subcommand, argv) in [
            ("fill-catalog", &REQUIRED[..]),
            ("backtest", &backtest[..]),
            ("live", &live[..]),
            ("train", &TRAIN[..]),
        ] {
            for name in ["ema", "model_ema"] {
                let named = [&[name][..], &argv[1..]].concat();
                assert!(
                    parse_command(subcommand, &named).is_ok(),
                    "{subcommand} {name}"
                );
            }
        }
    }
}

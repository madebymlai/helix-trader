//! The listings of CME contracts and options in LSE's catalogue.
//!
//! Queries ask LSE for a contract or an option by the listing's number, because its exchange name
//! repeats every ten years (see `CmeContract`, `CmeOption`). The contract streams under the
//! listing's symbol.
//!
//! A contract is looked up by its name. An option is found among the listings on the future it
//! sits on, which LSE gives in one search of thousands (`/v3/pairs?market=cme_options&underlying=
//! GCG7`): one lookup for every strike of every expiry on it, where one an option would hold the
//! hundreds of an expiry's strikes minutes at the key's calls a minute.

use std::sync::{Arc, Mutex};

use ahash::{AHashMap, AHashSet};
use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::collections::AtomicMap;
use nautilus_model::identifiers::InstrumentId;

use super::{client::LseHttpClient, models::LsePair, query::PairsQuery};
use crate::common::{
    consts::{CME_MARKET, CME_OPTIONS_MARKET},
    symbol::{CmeContract, CmeOption},
};

/// The listings looked up so far.
///
/// A listing never changes, so each contract and option is looked up once. The options on an
/// underlying are looked up once too, and again when an option is not among them, as one the
/// exchange listed since, a lookup at a time: an option missing while another lookup is under way
/// waits for its answer.
#[derive(Debug, Default)]
pub struct CmeListings {
    listed: AtomicMap<InstrumentId, LsePair>,
    /// The `cme_options` listings on each underlying looked up, by its exchange name.
    underlyings: Mutex<AHashMap<String, Arc<tokio::sync::Mutex<Option<Underlying>>>>>,
    /// The options LSE listed none of when their underlying's listings were asked again for them,
    /// which ask no more, and have been warned of.
    unlisted: Mutex<AHashSet<InstrumentId>>,
}

/// The listings on one underlying, as the lookup numbered `generation` gave them.
#[derive(Debug)]
struct Underlying {
    generation: u64,
    pairs: Arc<[LsePair]>,
}

impl CmeListings {
    /// Returns the listing of `contract`.
    ///
    /// Looks the contract up under each `CmeContract::exchange_names` name in order. The symbol is
    /// the name LSE's CME stream takes (LSE's WebSocket docs, "Contracts").
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - LSE lists the contract under neither name.
    /// - LSE lists the contract twice.
    /// - A lookup fails.
    pub async fn listing(
        &self,
        http: &LseHttpClient,
        contract: &CmeContract,
    ) -> anyhow::Result<LsePair> {
        let id = contract.instrument_id();
        if let Some(listing) = self.listed.get_cloned(&id) {
            return Ok(listing);
        }
        let names = contract.exchange_names();
        let mut listed = Vec::new();
        for name in &names {
            let query = PairsQuery::new(CME_MARKET, name);
            let pairs = http
                .pairs(&query)
                .await
                .with_context(|| format!("looking up {query}"))?;

            if let Some(listing) = contract.listing(&pairs)? {
                log::info!("{contract} is LSE's listing {listing}");
                self.listed.insert(id, listing.clone());
                return Ok(listing.clone());
            }
            listed.extend(pairs);
        }
        anyhow::bail!(
            "LSE lists no listing of {contract} in its {CME_MARKET} market: under {} it lists {}",
            names.join(" and "),
            if listed.is_empty() {
                "none".to_string()
            } else {
                listed
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        )
    }

    /// Returns the listing of `option`, which sits on `underlying` and expires at `expiry`, as its
    /// definition gives them, or `None` if LSE lists none.
    ///
    /// Looks the option up among LSE's `cme_options` listings on the underlying, under each
    /// `CmeContract::exchange_names` name of it in order (`CmeOption::listing`). Missing, it asks
    /// again for the listings under each name LSE lists options under, unless another lookup did
    /// since this one's, for an option listed since; an option missing then asks again no more,
    /// but is found in the listings another option's lookup asks for.
    ///
    /// LSE lists only some of the options the exchange does (none of OG1Z6's 236 strikes from
    /// 3305 to 4035 IB listed, nor of OG2F7's, on 28 November 2026), so an option it lists none
    /// of has no trades from LSE, the caller reading none: the first lookup missing it warns,
    /// naming it and the listings of its name, once a client.
    ///
    /// # Errors
    ///
    /// Returns an error if LSE lists the option twice, or a lookup fails.
    pub async fn option_listing(
        &self,
        http: &LseHttpClient,
        option: &CmeOption,
        underlying: &CmeContract,
        expiry: Timestamp,
    ) -> anyhow::Result<Option<LsePair>> {
        let id = option.instrument_id();
        if let Some(listing) = self.listed.get_cloned(&id) {
            return Ok(Some(listing));
        }
        let asked_again = self.unlisted.lock().expect("not poisoned").contains(&id);
        let names = underlying.exchange_names();
        let mut seen = Vec::new();

        for name in &names {
            let (generation, pairs) = self.on(http, name, None).await?;
            if let Some(listing) = self.found(option, &pairs, expiry)? {
                return Ok(Some(listing));
            }
            seen.push((name, generation, pairs));
        }

        if asked_again {
            return Ok(None);
        }
        let mut named = Vec::new();

        for (name, generation, pairs) in seen {
            let pairs = if pairs.is_empty() {
                pairs
            } else {
                self.on(http, name, Some(generation)).await?.1
            };

            if let Some(listing) = self.found(option, &pairs, expiry)? {
                return Ok(Some(listing));
            }
            let option_names = option.exchange_names();
            named.extend(
                pairs
                    .iter()
                    .filter(|pair| option_names.contains(&pair.symbol))
                    .map(ToString::to_string),
            );
        }
        // Warned of by the first lookup to miss it, of any at once
        if self.unlisted.lock().expect("not poisoned").insert(id) {
            log::warn!(
                "LSE lists no listing of {option} expiring at {expiry} on {} in its \
                 {CME_OPTIONS_MARKET}, so its trades are absent though it is defined: of its name it \
                 lists {}",
                names.join(" or "),
                if named.is_empty() {
                    "none".to_string()
                } else {
                    named.join(", ")
                }
            );
        }
        Ok(None)
    }

    /// Returns whether LSE listed no listing of the option `id` when asked again for it
    /// (`option_listing`), so that nothing streams it.
    #[must_use]
    pub fn is_unlisted(&self, id: &InstrumentId) -> bool {
        self.unlisted.lock().expect("not poisoned").contains(id)
    }

    /// Returns the listings on the underlying named `name`, and the number of the lookup that gave
    /// them: those held, unless `stale` numbers them, the lookup they missed in, when it looks
    /// them up again.
    async fn on(
        &self,
        http: &LseHttpClient,
        name: &str,
        stale: Option<u64>,
    ) -> anyhow::Result<(u64, Arc<[LsePair]>)> {
        let held = Arc::clone(
            self.underlyings
                .lock()
                .expect("not poisoned")
                .entry(name.to_owned())
                .or_default(),
        );
        let mut held = held.lock().await;
        if let Some(underlying) = held.as_ref()
            && Some(underlying.generation) != stale
        {
            return Ok((underlying.generation, Arc::clone(&underlying.pairs)));
        }
        let pairs: Arc<[LsePair]> = http
            .underlying_pairs(CME_OPTIONS_MARKET, name)
            .await?
            .into();
        let generation = held
            .as_ref()
            .map_or(0, |underlying| underlying.generation + 1);
        log::info!(
            "LSE lists {} options on {name} in its {CME_OPTIONS_MARKET}",
            pairs.len()
        );
        *held = Some(Underlying {
            generation,
            pairs: Arc::clone(&pairs),
        });
        Ok((generation, pairs))
    }

    /// Returns `option`'s listing among `pairs`, if any, keeping it: an option missed before is
    /// listed from then on.
    fn found(
        &self,
        option: &CmeOption,
        pairs: &[LsePair],
        expiry: Timestamp,
    ) -> anyhow::Result<Option<LsePair>> {
        let Some(listing) = option.listing(pairs, expiry)? else {
            return Ok(None);
        };
        log::info!("{option} is LSE's listing {listing}");
        let id = option.instrument_id();
        self.listed.insert(id, listing.clone());
        self.unlisted.lock().expect("not poisoned").remove(&id);
        Ok(Some(listing.clone()))
    }
}

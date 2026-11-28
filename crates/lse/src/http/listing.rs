//! The listings of CME contracts and options in LSE's catalogue.
//!
//! Queries ask LSE for a contract or an option by the listing's number, because its exchange name
//! repeats every ten years (see `CmeContract`, `CmeOption`). The contract streams under the
//! listing's symbol.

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
/// A listing never changes, so each contract and option is looked up once.
#[derive(Debug, Default)]
pub struct CmeListings(AtomicMap<InstrumentId, LsePair>);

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
        if let Some(listing) = self.0.get_cloned(&id) {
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
                self.0.insert(id, listing.clone());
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

    /// Returns the listing of `option`, which expires at `expiry`, the instant its definition
    /// gives.
    ///
    /// Looks the option up in LSE's `cme_options` under each `CmeOption::exchange_names` name in
    /// order, as a contract is looked up (`listing`).
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - LSE lists no option of its right expiring then under either name.
    /// - LSE lists the option twice.
    /// - A lookup fails.
    pub async fn option_listing(
        &self,
        http: &LseHttpClient,
        option: &CmeOption,
        expiry: Timestamp,
    ) -> anyhow::Result<LsePair> {
        let id = option.instrument_id();
        if let Some(listing) = self.0.get_cloned(&id) {
            return Ok(listing);
        }
        let names = option.exchange_names();
        let mut listed = Vec::new();
        for name in &names {
            let query = PairsQuery::new(CME_OPTIONS_MARKET, name);
            let pairs = http
                .pairs(&query)
                .await
                .with_context(|| format!("looking up {query}"))?;

            if let Some(listing) = option.listing(&pairs, expiry)? {
                log::info!("{option} is LSE's listing {listing}");
                self.0.insert(id, listing.clone());
                return Ok(listing.clone());
            }
            listed.extend(pairs);
        }
        anyhow::bail!(
            "LSE lists no listing of {option} expiring at {expiry} in its {CME_OPTIONS_MARKET}: \
             under {} it lists {}",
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
}

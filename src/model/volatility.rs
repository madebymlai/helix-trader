//! Reads a volatility primary's forecast as the statistics a decision weighs or sizes by.
//!
//! The level learns `y = log(max(realized_vol / base_vol, 0.1))` (`label`), calibrated into `ŷ`
//! by its `Line`. A decision's `VolatilityForecast` is `ŷ`, its `base_vol` in units of one R, and
//! Duan's smearing factors (`Smearing`), fitted on the residuals `eᵢ = yᵢ − ŷᵢ` of its calibrated
//! out-of-fold predictions over its window (`train`) so that
//! the statistics assume no Gaussian errors, which intraday jumps break. Nautilus has no forecast
//! of volatility.

use serde::{Deserialize, Serialize};

use super::{store::LoadedModel, targets::RealizedVolColumns};
use crate::strategy::risk::R;

/// The least ratio of `realized_vol` to `base_vol` a label holds.
///
/// It bounds `y` at `ln 0.1 ≈ −2.3` on every venue, whatever its tick, so a horizon into a closure,
/// which sees no movement, is labeled without dominating the fit, the `Line` or the smearing
/// factors. The dataset's columns hold raw values, so a change to it keys a new model store
/// (`store::VERSION`), not a new dataset.
const RATIO_FLOOR: f64 = 0.1;

/// Returns the label `y = ln(max(realized_vol / base_vol, 0.1))` of a row's `columns`.
#[must_use]
pub fn label(columns: RealizedVolColumns) -> f64 {
    (columns.realized_vol.as_f64() / columns.base_vol.as_f64())
        .max(RATIO_FLOOR)
        .ln()
}

/// Duan's smearing factors of a log-volatility forecast: `s₂ = mean(e^{2eᵢ})` and
/// `s₋₁ = mean(e^{−eᵢ})` over the residuals `eᵢ` of the calibrated out-of-fold predictions.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Smearing {
    square: f64,
    inverse: f64,
}

impl Smearing {
    /// Fits the factors to `rows`, each a calibrated forecast `ŷᵢ` and its label `yᵢ`.
    ///
    /// # Errors
    ///
    /// Returns an error if there is no row, or a factor is no finite number.
    pub fn fit(rows: &[(f64, f64)]) -> anyhow::Result<Self> {
        anyhow::ensure!(!rows.is_empty(), "no row to fit the smearing factors on");
        let count = rows.len() as f64;
        let (square, inverse) = rows
            .iter()
            .fold((0.0, 0.0), |(square, inverse), &(fit, y)| {
                let residual = y - fit;
                (square + (2.0 * residual).exp(), inverse + (-residual).exp())
            });
        let smearing = Self {
            square: square / count,
            inverse: inverse / count,
        };
        anyhow::ensure!(
            smearing.square.is_finite() && smearing.inverse.is_finite(),
            "the smearing factors {smearing:?} are not finite"
        );
        Ok(smearing)
    }
}

/// A volatility primary's loaded model (`store::LoadedModel`), which returns `ŷ`, with its
/// smearing factors.
#[derive(Debug)]
pub struct VolatilityModel {
    model: LoadedModel,
    smearing: Smearing,
}

impl VolatilityModel {
    #[must_use]
    pub const fn new(model: LoadedModel, smearing: Smearing) -> Self {
        Self { model, smearing }
    }

    /// Returns its baseline, the uniqueness-weighted mean label `y` of its window
    /// (`store::ModelManifest::baseline`).
    #[must_use]
    pub(super) const fn baseline(&self) -> f64 {
        self.model.baseline()
    }

    /// Returns the forecast of `row`, the level's features at a decision whose `σ_base` is
    /// `base_vol` in units of one R.
    ///
    /// # Errors
    ///
    /// Returns an error if the model fails to predict.
    pub fn forecast(&self, row: &[f64], base_vol: R) -> anyhow::Result<VolatilityForecast> {
        Ok(VolatilityForecast::new(
            self.model.predict(row)?,
            base_vol.as_f64(),
            self.smearing,
        ))
    }
}

/// The forecast volatility of a decision's horizon, in units of one R.
///
/// It exposes no volatility but its statistics, each named by what it estimates.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VolatilityForecast {
    calibrated: f64,
    base: f64,
    smearing: Smearing,
}

impl VolatilityForecast {
    /// Returns the forecast of `calibrated`, the calibrated `ŷ`, over `base`, the decision's
    /// `σ_base` in units of one R, positive.
    #[must_use]
    pub const fn new(calibrated: f64, base: f64, smearing: Smearing) -> Self {
        Self {
            calibrated,
            base,
            smearing,
        }
    }

    /// The calibrated `ŷ`, the forecast of the label `y`, as a walk forward scores it.
    #[must_use]
    pub(super) const fn calibrated(&self) -> f64 {
        self.calibrated
    }

    /// `base · e^ŷ`, the forecast's geometric mean: what the band thresholds.
    #[must_use]
    pub fn geometric_mean(&self) -> f64 {
        self.base * self.calibrated.exp()
    }

    /// `√E[σ² | x] = base · e^ŷ · √s₂`, for a volatility target.
    #[must_use]
    pub fn root_mean_square(&self) -> f64 {
        self.geometric_mean() * self.smearing.square.sqrt()
    }

    /// `E[1 / σ | x] = e^{−ŷ} · s₋₁ / base`, for sizing inversely to volatility.
    #[must_use]
    pub fn inverse_mean(&self) -> f64 {
        (-self.calibrated).exp() * self.smearing.inverse / self.base
    }
}

#[cfg(test)]
mod tests {
    use std::f64::consts::LN_2;

    use rstest::rstest;

    use super::*;

    fn near(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    }

    /// Out-of-fold predictions whose residuals are `ln 2`, nought and `−ln 2`, so `s₂ = (4 + 1 + 1/4)
    /// / 3 = 1.75` and `s₋₁ = (1/2 + 1 + 2) / 3 = 7/6`, and a forecast of `ŷ = ln 3` over a base
    /// of half an R.
    fn forecast() -> VolatilityForecast {
        let rows = [(0.1, 0.1 + LN_2), (-0.2, -0.2), (0.3, 0.3 - LN_2)];
        VolatilityForecast::new(3f64.ln(), 0.5, Smearing::fit(&rows).unwrap())
    }

    #[rstest]
    #[case::geometric_mean(VolatilityForecast::geometric_mean, 1.5)]
    #[case::root_mean_square(VolatilityForecast::root_mean_square, 1.5 * 1.75f64.sqrt())]
    #[case::inverse_mean(VolatilityForecast::inverse_mean, 7.0 / 9.0)]
    fn a_statistic_matches_its_formula_on_a_slice_of_known_residuals(
        #[case] statistic: fn(&VolatilityForecast) -> f64,
        #[case] expected: f64,
    ) {
        near(statistic(&forecast()), expected);
    }

    #[rstest]
    fn a_slice_without_residuals_smears_nothing() {
        let smearing = Smearing::fit(&[(0.4, 0.4), (-1.0, -1.0)]).unwrap();
        let forecast = VolatilityForecast::new(0.0, 2.0, smearing);

        near(forecast.root_mean_square(), 2.0);
        near(forecast.inverse_mean(), 0.5);
    }

    #[rstest]
    #[case::above_the_floor(3.0, 1.5f64.ln())]
    #[case::at_the_floor(0.2, 0.1f64.ln())]
    #[case::a_horizon_without_movement(0.0, 0.1f64.ln())]
    fn a_label_is_the_log_of_the_ratio_to_base_vol_floored_at_a_tenth(
        #[case] realized_vol: f64,
        #[case] y: f64,
    ) {
        let columns = RealizedVolColumns {
            realized_vol: R::new(realized_vol),
            base_vol: R::new(2.0),
        };

        near(label(columns), y);
    }

    /// `e^{2·400}` is past the largest float.
    #[rstest]
    fn a_residual_whose_factor_is_no_finite_number_fits_no_smearing() {
        let err = Smearing::fit(&[(0.0, 400.0), (0.0, 0.0)])
            .unwrap_err()
            .to_string();

        assert!(err.contains("not finite"), "{err}");
    }

    #[rstest]
    fn no_row_fits_no_smearing() {
        let err = Smearing::fit(&[]).unwrap_err().to_string();

        assert!(err.contains("no row"), "{err}");
    }
}

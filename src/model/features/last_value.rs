//! A feature holding the read of the latest point of its custom series (`LastValue`).

use std::marker::PhantomData;

use nautilus_indicators::indicator::Indicator;
use nautilus_model::data::CustomData;
use serde::{Deserialize, Serialize};

use super::{CustomHandler, Feature};
use crate::strategy::IndicatorArgs;

/// How a `LastValue` reads a point of its custom series.
///
/// The read is code, so it is a type, and the feature's table holds no arguments.
pub trait ReadCustom: 'static {
    /// The value of `data`.
    ///
    /// # Errors
    ///
    /// Returns an error if `data` is of a type it does not read. The set logs the error, and the
    /// feature keeps its value.
    fn read(data: &CustomData) -> anyhow::Result<f64>;
}

/// A feature whose value is the read (`R`) of the latest point of its custom series, in delivery
/// order across them.
///
/// It is cold until a point comes. A reset, such as at a roll of its root, makes it cold again,
/// until the first point after it. It reads custom series alone.
pub struct LastValue<R> {
    value: Option<f64>,
    read: PhantomData<fn() -> R>,
}

impl<R: ReadCustom> Indicator for LastValue<R> {
    fn name(&self) -> String {
        "LastValue".to_string()
    }

    fn has_inputs(&self) -> bool {
        self.value.is_some()
    }

    fn initialized(&self) -> bool {
        self.value.is_some()
    }

    fn reset(&mut self) {
        self.value = None;
    }
}

impl<R: ReadCustom> Feature for LastValue<R> {
    fn value(&self) -> f64 {
        self.value.expect("a point, once initialized")
    }

    fn custom_handler(&mut self) -> Option<&mut dyn CustomHandler> {
        Some(self)
    }
}

impl<R: ReadCustom> CustomHandler for LastValue<R> {
    fn handle_custom(&mut self, data: &CustomData) -> anyhow::Result<()> {
        self.value = Some(R::read(data)?);
        Ok(())
    }
}

/// The arguments of a `LastValue`: none, so its table is empty (`[indicators.us10y]`).
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, bound = "")]
pub struct LastValueArgs<R> {
    #[serde(skip)]
    read: PhantomData<fn() -> R>,
}

impl<R: ReadCustom> IndicatorArgs for LastValueArgs<R> {
    type Indicator = LastValue<R>;

    fn build(self) -> anyhow::Result<LastValue<R>> {
        Ok(LastValue {
            value: None,
            read: PhantomData,
        })
    }
}

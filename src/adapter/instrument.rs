use anyhow::{Context, Result, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    identifiers::{InstrumentId, Symbol},
    instruments::{CurrencyPair, InstrumentAny},
    types::{Currency, Price, Quantity},
};

use super::MATCHENGINE_VENUE;
use crate::venue::model::SymbolConfig;

pub fn instrument_from_config(
    config: &SymbolConfig,
    target: &str,
    ts_init: UnixNanos,
) -> Result<InstrumentAny> {
    let price_tick = config.price_tick.parse::<rust_decimal::Decimal>()?;
    let base_lot = config.base_lot.parse::<rust_decimal::Decimal>()?;
    ensure!(price_tick.is_sign_positive(), "price_tick must be positive");
    ensure!(base_lot.is_sign_positive(), "base_lot must be positive");
    ensure!(
        decimal_places(&config.price_tick) == config.price_decimals,
        "price_tick does not match price_decimals"
    );

    let size_precision = decimal_places(&config.base_lot);
    let symbol = format!("{}{}", config.base_asset.code, config.quote_asset.code);
    let instrument_id = InstrumentId::from(format!("{symbol}.{}", *MATCHENGINE_VENUE));
    let base_currency = Currency::from(config.base_asset.code.as_str());
    let quote_currency = Currency::from(config.quote_asset.code.as_str());

    let instrument = CurrencyPair::builder()
        .instrument_id(instrument_id)
        .raw_symbol(Symbol::from(target))
        .base_currency(base_currency)
        .quote_currency(quote_currency)
        .price_precision(config.price_decimals as u8)
        .size_precision(size_precision as u8)
        .price_increment(Price::from(config.price_tick.as_str()))
        .size_increment(Quantity::from(config.base_lot.as_str()))
        .multiplier(Quantity::from(1))
        .lot_size(Quantity::from(config.base_lot.as_str()))
        .min_quantity(Quantity::from(config.base_lot.as_str()))
        .ts_event(ts_init)
        .ts_init(ts_init)
        .build()
        .context("invalid matchengine instrument")?;

    Ok(InstrumentAny::CurrencyPair(instrument))
}

fn decimal_places(value: &str) -> u32 {
    value.split_once('.').map_or(0, |(_, decimals)| {
        decimals.trim_end_matches('0').len() as u32
    })
}

#[cfg(test)]
mod tests {
    use nautilus_model::instruments::Instrument;

    use super::*;
    use crate::venue::model::Asset;

    #[test]
    fn builds_gbpusd_spot_instrument() {
        let config = SymbolConfig {
            symbol_id: 1,
            base_asset: Asset {
                code: "GBP".into(),
                class: "fiat".into(),
                decimals: 2,
            },
            quote_asset: Asset {
                code: "USD".into(),
                class: "fiat".into(),
                decimals: 2,
            },
            price_decimals: 5,
            price_tick: "0.00001".into(),
            base_lot: "0.01".into(),
            fee_asset_policy: "received".into(),
            stp: Some("off".into()),
        };
        let instrument = instrument_from_config(&config, "gbpusd", UnixNanos::from(1)).unwrap();
        assert_eq!(instrument.id().to_string(), "GBPUSD.MATCHENGINE");
        assert_eq!(instrument.price_precision(), 5);
        assert_eq!(instrument.size_precision(), 2);
        assert_eq!(instrument.price_increment().to_string(), "0.00001");
        assert_eq!(instrument.size_increment().to_string(), "0.01");
    }
}

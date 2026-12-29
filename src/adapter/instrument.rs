use anyhow::{Context, Result, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::CurrencyType,
    identifiers::{InstrumentId, Symbol},
    instruments::{CryptoPerpetual, CurrencyPair, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;

use super::MATCHENGINE_VENUE;
use crate::venue::model::{Asset, SymbolConfig};

/// Resolve a venue asset to a Nautilus currency, registering venue-specific
/// assets (such as SPYI) that are not part of Nautilus' built-in currency map.
pub fn venue_currency(asset: &Asset) -> Result<Currency> {
    if let Some(currency) = Currency::try_from_str(&asset.code) {
        return Ok(currency);
    }
    let precision = u8::try_from(asset.decimals).context("asset precision exceeds u8")?;
    let currency_type = match asset.class.to_ascii_lowercase().as_str() {
        "fiat" => CurrencyType::Fiat,
        "commodity" => CurrencyType::CommodityBacked,
        _ => CurrencyType::Crypto,
    };
    let currency = Currency::new_checked(
        asset.code.as_str(),
        precision,
        0,
        asset.code.as_str(),
        currency_type,
    )
    .map_err(|error| anyhow::anyhow!("invalid currency {}: {error}", asset.code))?;
    if let Err(error) = Currency::register(currency, false) {
        log::warn!("failed to register currency {}: {error}", asset.code);
    }
    Ok(Currency::try_from_str(&asset.code).unwrap_or(currency))
}

/// Initial and maintenance margin for the demo perpetual (10x / 20x).
fn perp_margin_init() -> Decimal {
    Decimal::new(10, 2)
}

fn perp_margin_maint() -> Decimal {
    Decimal::new(5, 2)
}

pub fn instrument_from_config(
    config: &SymbolConfig,
    target: &str,
    product: &str,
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
    let base_currency = venue_currency(&config.base_asset)?;
    let quote_currency = venue_currency(&config.quote_asset)?;

    if is_perpetual(product) {
        let symbol = format!("{}{}-PERP", config.base_asset.code, config.quote_asset.code);
        let instrument = CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from(format!(
                "{symbol}.{}",
                *MATCHENGINE_VENUE
            )))
            .raw_symbol(Symbol::from(target))
            .base_currency(base_currency)
            .quote_currency(quote_currency)
            .settlement_currency(quote_currency)
            .is_inverse(false)
            .price_precision(config.price_decimals as u8)
            .size_precision(size_precision as u8)
            .price_increment(Price::from(config.price_tick.as_str()))
            .size_increment(Quantity::from(config.base_lot.as_str()))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(config.base_lot.as_str()))
            .min_quantity(Quantity::from(config.base_lot.as_str()))
            .margin_init(perp_margin_init())
            .margin_maint(perp_margin_maint())
            .ts_event(ts_init)
            .ts_init(ts_init)
            .build()
            .context("invalid matchengine perpetual instrument")?;
        return Ok(InstrumentAny::CryptoPerpetual(instrument));
    }

    let symbol = format!("{}{}", config.base_asset.code, config.quote_asset.code);
    let instrument_id = InstrumentId::from(format!("{symbol}.{}", *MATCHENGINE_VENUE));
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

pub fn is_perpetual(product: &str) -> bool {
    product.eq_ignore_ascii_case("perpetual")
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

    fn spot_config() -> SymbolConfig {
        SymbolConfig {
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
        }
    }

    fn perp_config() -> SymbolConfig {
        SymbolConfig {
            symbol_id: 2,
            base_asset: Asset {
                code: "BTC".into(),
                class: "crypto".into(),
                decimals: 8,
            },
            quote_asset: Asset {
                code: "USDT".into(),
                class: "stablecoin".into(),
                decimals: 6,
            },
            price_decimals: 2,
            price_tick: "0.01".into(),
            base_lot: "0.0001".into(),
            fee_asset_policy: "quote".into(),
            stp: Some("cancel_resting".into()),
        }
    }

    #[test]
    fn builds_gbpusd_spot_instrument() {
        let instrument =
            instrument_from_config(&spot_config(), "gbpusd", "spot", UnixNanos::from(1)).unwrap();
        assert_eq!(instrument.id().to_string(), "GBPUSD.MATCHENGINE");
        assert_eq!(instrument.price_precision(), 5);
        assert_eq!(instrument.size_precision(), 2);
        assert_eq!(instrument.price_increment().to_string(), "0.00001");
        assert_eq!(instrument.size_increment().to_string(), "0.01");
    }

    #[test]
    fn builds_spyi_spot_instrument_with_unregistered_currency() {
        let mut config = spot_config();
        config.base_asset = Asset {
            code: "SPYI".into(),
            class: "etf".into(),
            decimals: 2,
        };
        config.price_decimals = 2;
        config.price_tick = "0.01".into();
        config.base_lot = "1".into();
        let instrument =
            instrument_from_config(&config, "spyiusd", "spot", UnixNanos::from(1)).unwrap();
        assert_eq!(instrument.id().to_string(), "SPYIUSD.MATCHENGINE");
        assert_eq!(instrument.price_precision(), 2);
        assert_eq!(instrument.size_precision(), 0);
        assert_eq!(instrument.price_increment().to_string(), "0.01");
        assert_eq!(instrument.size_increment().to_string(), "1");
    }

    #[test]
    fn builds_btcusdt_perpetual_instrument() {
        let instrument = instrument_from_config(
            &perp_config(),
            "btcusdt-perp",
            "perpetual",
            UnixNanos::from(1),
        )
        .unwrap();
        assert!(matches!(instrument, InstrumentAny::CryptoPerpetual(_)));
        assert_eq!(instrument.id().to_string(), "BTCUSDT-PERP.MATCHENGINE");
        assert_eq!(instrument.price_precision(), 2);
        assert_eq!(instrument.size_precision(), 4);
        assert_eq!(instrument.price_increment().to_string(), "0.01");
        assert_eq!(instrument.size_increment().to_string(), "0.0001");
        assert_eq!(instrument.multiplier().to_string(), "1");
    }
}

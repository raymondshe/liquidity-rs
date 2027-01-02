use std::any::Any;

use nautilus_common::factories::ClientConfig;
use nautilus_model::identifiers::AccountId;

use crate::{config::VenueConfig, reference::ReferencePrice};

#[derive(Clone, Debug)]
pub struct DemoClientConfig {
    pub venue: VenueConfig,
    pub account_id: AccountId,
    pub trading_enabled: bool,
    pub perpetual: bool,
    /// Optional leverage forwarded with perpetual placements (None keeps the
    /// venue default). Spot orders never send leverage.
    pub leverage: Option<u32>,
    /// Nautilus strategy order-id tag owned by this client instance when
    /// multiple strategies share a venue account (for example the perpetual
    /// maker `001` and scalper `002` on account 2). Used to scope stale/orphan
    /// sweeps so one strategy never cancels the other's orders.
    pub maker_order_tag: Option<String>,
    pub reference_price: ReferencePrice,
}

impl DemoClientConfig {
    pub fn new(venue: VenueConfig, trading_enabled: bool, perpetual: bool) -> Self {
        Self {
            venue,
            account_id: AccountId::from("MATCHENGINE-001"),
            trading_enabled,
            perpetual,
            leverage: None,
            maker_order_tag: None,
            reference_price: ReferencePrice::new(std::time::Duration::from_secs(15)),
        }
    }
}

impl ClientConfig for DemoClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

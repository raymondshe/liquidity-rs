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
    pub reference_price: ReferencePrice,
}

impl DemoClientConfig {
    pub fn new(venue: VenueConfig, trading_enabled: bool, perpetual: bool) -> Self {
        Self {
            venue,
            account_id: AccountId::from("MATCHENGINE-001"),
            trading_enabled,
            perpetual,
            reference_price: ReferencePrice::new(std::time::Duration::from_secs(15)),
        }
    }
}

impl ClientConfig for DemoClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

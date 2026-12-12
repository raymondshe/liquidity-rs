use std::any::Any;

use nautilus_common::factories::ClientConfig;
use nautilus_model::identifiers::AccountId;

use crate::config::VenueConfig;

#[derive(Clone, Debug)]
pub struct DemoClientConfig {
    pub venue: VenueConfig,
    pub account_id: AccountId,
    pub trading_enabled: bool,
}

impl DemoClientConfig {
    pub fn new(venue: VenueConfig, trading_enabled: bool) -> Self {
        Self {
            venue,
            account_id: AccountId::from("MATCHENGINE-001"),
            trading_enabled,
        }
    }
}

impl ClientConfig for DemoClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

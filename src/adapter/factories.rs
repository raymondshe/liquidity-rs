use std::{cell::RefCell, rc::Rc};

use nautilus_common::{
    cache::CacheView,
    clients::{DataClient, ExecutionClient},
    clock::Clock,
    factories::{DataClientFactory, ExecutionClientFactory},
    live::runner::try_get_exec_event_sender,
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::{
    enums::{AccountType, OmsType},
    identifiers::{ClientId, TraderId},
};

use super::{
    MATCHENGINE, MATCHENGINE_VENUE, config::DemoClientConfig, data::DemoDataClient,
    execution::DemoExecutionClient,
};

#[derive(Clone, Debug, Default)]
pub struct DemoDataClientFactory;

impl DataClientFactory for DemoDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn nautilus_common::factories::ClientConfig,
        _cache: CacheView,
        clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<DemoClientConfig>()
            .ok_or_else(|| anyhow::anyhow!("expected DemoClientConfig"))?
            .clone();
        Ok(Box::new(DemoDataClient::new(
            ClientId::from(name),
            config,
            clock,
        )?))
    }

    fn name(&self) -> &'static str {
        MATCHENGINE
    }

    fn config_type(&self) -> &'static str {
        "DemoClientConfig"
    }
}

#[derive(Clone, Debug, Default)]
pub struct DemoExecutionClientFactory;

impl ExecutionClientFactory for DemoExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn nautilus_common::factories::ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<DemoClientConfig>()
            .ok_or_else(|| anyhow::anyhow!("expected DemoClientConfig"))?
            .clone();
        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            *MATCHENGINE_VENUE,
            OmsType::Netting,
            config.account_id,
            if config.perpetual {
                AccountType::Margin
            } else {
                AccountType::Cash
            },
            None,
            cache,
        );
        let mut client = DemoExecutionClient::new(core, config)?;
        if let Some(sender) = try_get_exec_event_sender() {
            client.set_event_sender(sender);
        }
        Ok(Box::new(client))
    }

    fn name(&self) -> &'static str {
        MATCHENGINE
    }

    fn config_type(&self) -> &'static str {
        "DemoClientConfig"
    }

    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}

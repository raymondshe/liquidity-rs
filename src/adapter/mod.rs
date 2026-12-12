pub mod config;
pub mod data;
pub mod execution;
pub mod factories;
pub mod instrument;

use std::sync::LazyLock;

use nautilus_model::identifiers::Venue;

pub static MATCHENGINE_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::from("MATCHENGINE"));
pub const MATCHENGINE: &str = "MATCHENGINE";

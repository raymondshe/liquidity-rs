use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use rust_decimal::Decimal;

/// Latest mark/reference price shared between the market-data client and the
/// strategy. Perpetual quoting follows the venue mark instead of the local
/// book, which would otherwise feed the strategy its own quotes.
#[derive(Clone, Debug, Default)]
pub struct ReferencePrice {
    observation: Arc<Mutex<Option<Observation>>>,
    max_age: Duration,
}

#[derive(Clone, Copy, Debug)]
struct Observation {
    price: Decimal,
    at: Instant,
}

impl ReferencePrice {
    pub fn new(max_age: Duration) -> Self {
        Self {
            observation: Arc::new(Mutex::new(None)),
            max_age,
        }
    }

    pub fn set(&self, price: Decimal) {
        if price <= Decimal::ZERO {
            return;
        }
        *self.observation.lock().expect("reference price poisoned") = Some(Observation {
            price,
            at: Instant::now(),
        });
    }

    pub fn get(&self) -> Option<Decimal> {
        let observation = (*self.observation.lock().expect("reference price poisoned"))?;
        (observation.at.elapsed() <= self.max_age).then_some(observation.price)
    }

    pub fn clear(&self) {
        *self.observation.lock().expect("reference price poisoned") = None;
    }
}

#[cfg(test)]
mod tests {
    use std::thread::sleep;

    use rust_decimal_macros::dec;

    use super::*;

    #[test]
    fn ignores_non_positive_prices() {
        let reference = ReferencePrice::new(Duration::from_secs(5));
        reference.set(dec!(0));
        assert_eq!(reference.get(), None);
    }

    #[test]
    fn expires_stale_observations() {
        let reference = ReferencePrice::new(Duration::from_millis(20));
        reference.set(dec!(48375.5));
        assert_eq!(reference.get(), Some(dec!(48375.5)));
        sleep(Duration::from_millis(40));
        assert_eq!(reference.get(), None);
    }

    #[test]
    fn venue_position_keeps_the_authoritative_entry_and_timestamp() {
        let venue = VenuePosition::new();
        assert!(venue.get().is_none());
        venue.set(dec!(0.0005), Some(dec!(48243.06)));
        let snapshot = venue.get().unwrap();
        assert_eq!(snapshot.position, dec!(0.0005));
        assert_eq!(snapshot.entry_price, Some(dec!(48243.06)));
        venue.set(dec!(0), None);
        let snapshot = venue.get().unwrap();
        assert_eq!(snapshot.position, dec!(0));
        assert_eq!(snapshot.entry_price, None);
    }

    #[test]
    fn clear_removes_the_observation() {
        let reference = ReferencePrice::new(Duration::from_secs(5));
        reference.set(dec!(48375.5));
        reference.clear();
        assert_eq!(reference.get(), None);
    }
}

/// Latest authoritative venue position snapshot shared between the periodic
/// position sync and a strategy. `observed_at` stamps each REST read so a
/// strategy can ignore stale observations from before its latest fill.
#[derive(Clone, Copy, Debug)]
pub struct VenuePositionSnapshot {
    pub position: Decimal,
    pub entry_price: Option<Decimal>,
    pub observed_at: Instant,
}

#[derive(Clone, Debug, Default)]
pub struct VenuePosition {
    observation: Arc<Mutex<Option<VenuePositionSnapshot>>>,
}

impl VenuePosition {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self, position: Decimal, entry_price: Option<Decimal>) {
        *self.observation.lock().expect("venue position poisoned") = Some(VenuePositionSnapshot {
            position,
            entry_price,
            observed_at: Instant::now(),
        });
    }

    pub fn get(&self) -> Option<VenuePositionSnapshot> {
        *self.observation.lock().expect("venue position poisoned")
    }
}

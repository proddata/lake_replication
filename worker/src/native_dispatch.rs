//! Private phase selection for a future managed native supervisor.

#[path = "native_activation.rs"]
mod native_activation;

use native_activation::classify;
pub(crate) use native_activation::{Phase, Receipt, Slot};

/// The caller reads these states under the subscription ownership lock.
pub(crate) enum Activation {
    Empty,
    Incomplete,
    Committed(Receipt),
}

/// Call after checking primary admission, the authenticated generation, and
/// the binding of the slot to the subscription and source. A missing slot
/// requires controller action even before bootstrap.
pub(crate) fn select_native_phase(
    activation: Activation,
    timeline: u32,
    slot: Option<Slot>,
) -> Result<Phase, &'static str> {
    let receipt = match activation {
        Activation::Empty => None,
        Activation::Incomplete => return Err("incomplete native activation state"),
        Activation::Committed(receipt) => Some(receipt),
    };
    let slot = slot.ok_or("native controller slot history is unavailable")?;
    if slot.restart_lsn > slot.confirmed_flush_lsn {
        return Err("invalid native controller slot history");
    }
    classify(receipt, timeline, Some(slot))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slot() -> Slot {
        Slot {
            restart_lsn: 8,
            confirmed_flush_lsn: 12,
        }
    }

    fn activation() -> Activation {
        Activation::Committed(Receipt {
            timeline: 2,
            snapshot_lsn: 10,
            replay_floor: 15,
            published_lsn: 20,
        })
    }

    #[test]
    fn only_empty_state_with_provisioned_history_can_bootstrap() {
        assert_eq!(
            select_native_phase(Activation::Empty, 2, Some(slot())),
            Ok(Phase::Bootstrap)
        );
        assert!(select_native_phase(Activation::Empty, 2, None).is_err());
        assert!(select_native_phase(Activation::Incomplete, 2, Some(slot())).is_err());
    }

    #[test]
    fn capture_uses_the_floor_and_refuses_discontinuous_history() {
        assert_eq!(
            select_native_phase(activation(), 2, Some(slot())),
            Ok(Phase::Capture { replay_floor: 15 })
        );
        assert!(select_native_phase(activation(), 3, Some(slot())).is_err());
        assert!(select_native_phase(activation(), 2, None).is_err());
        assert!(
            select_native_phase(
                activation(),
                2,
                Some(Slot {
                    confirmed_flush_lsn: 16,
                    ..slot()
                })
            )
            .is_err()
        );
    }
}

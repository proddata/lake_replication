//! Classify durable native activation after controller admission.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Bootstrap,
    Capture { replay_floor: u64 },
}

pub(crate) struct Receipt {
    pub timeline: u32,
    pub snapshot_lsn: u64,
    pub published_lsn: u64,
    pub replay_floor: u64,
}

pub(crate) struct Slot {
    pub restart_lsn: u64,
    pub confirmed_flush_lsn: u64,
}

/// Call under the subscription lock after validating the source and slot
/// bindings, primary admission and ownership. An absent receipt must mean
/// that there is no activated stream or partial bootstrap state.
pub(crate) fn classify(
    receipt: Option<Receipt>,
    timeline: u32,
    slot: Option<Slot>,
) -> Result<Phase, &'static str> {
    let Some(receipt) = receipt else {
        return Ok(Phase::Bootstrap);
    };
    if receipt.timeline != timeline {
        return Err("native activation timeline differs from source");
    }
    if !(receipt.snapshot_lsn..=receipt.published_lsn).contains(&receipt.replay_floor) {
        return Err("invalid native activation replay floor");
    }
    let slot = slot.ok_or("native activation slot history is unavailable")?;
    if slot.restart_lsn > slot.confirmed_flush_lsn
        || slot.confirmed_flush_lsn > receipt.replay_floor
    {
        return Err("native activation slot cannot replay from durable floor");
    }
    Ok(Phase::Capture {
        replay_floor: receipt.replay_floor,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> Receipt {
        Receipt {
            timeline: 2,
            snapshot_lsn: 10,
            published_lsn: 30,
            replay_floor: 20,
        }
    }

    #[test]
    fn capture_uses_the_floor_and_keeps_timeline_equality() {
        let slot = || Slot {
            restart_lsn: 9,
            confirmed_flush_lsn: 19,
        };
        assert_eq!(classify(None, 2, None), Ok(Phase::Bootstrap));
        assert_eq!(
            classify(Some(receipt()), 2, Some(slot())),
            Ok(Phase::Capture { replay_floor: 20 })
        );
        assert!(classify(Some(receipt()), 3, Some(slot())).is_err());
    }

    #[test]
    fn committed_activation_with_unusable_history_cannot_bootstrap_again() {
        assert!(classify(Some(receipt()), 2, None).is_err());
        let ahead = Slot {
            restart_lsn: 9,
            confirmed_flush_lsn: 21,
        };
        assert!(classify(Some(receipt()), 2, Some(ahead)).is_err());
        let invalid = Receipt {
            replay_floor: 31,
            ..receipt()
        };
        assert!(classify(Some(invalid), 2, None).is_err());
    }
}

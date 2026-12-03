//! How much the two queues may hold and for how long, and where an expired
//! message is reported.
//!
//! There is no `Default` here, on purpose, exactly as for `IlmOptions`: a cap
//! or a lifetime picked by this crate would be a silent decision about every
//! deployment. Each construction site states its values.

use crate::MessageMetadata;
use std::sync::Arc;
use std::time::Duration;

/// The bounds on both queues. Construct with [`QueueLimits::new`], which
/// refuses values that would make the queues unusable.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct QueueLimits {
    max_pending_per_peer: usize,
    max_pending_total: usize,
    outbound_ttl: Duration,
    inbound_ttl: Duration,
}

/// Why a [`QueueLimits`] was refused.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum QueueLimitsError {
    /// A cap of zero refuses every message.
    ZeroCap,
    /// The per-peer cap can never be reached past a smaller total.
    PerPeerAboveTotal,
    /// A zero lifetime expires every message the moment it is queued.
    ZeroTtl,
}

impl QueueLimits {
    /// * `max_pending_per_peer` -- unacknowledged outbound messages one peer may
    ///   have queued before sends to it are refused.
    /// * `max_pending_total` -- the same across ALL peers, applied to the
    ///   outbound queue on send and to the inbound queue on arrival.
    /// * `outbound_ttl` / `inbound_ttl` -- how long a row may wait in each queue.
    pub const fn new(
        max_pending_per_peer: usize,
        max_pending_total: usize,
        outbound_ttl: Duration,
        inbound_ttl: Duration,
    ) -> Result<Self, QueueLimitsError> {
        if max_pending_per_peer == 0 || max_pending_total == 0 {
            return Err(QueueLimitsError::ZeroCap);
        }
        if max_pending_per_peer > max_pending_total {
            return Err(QueueLimitsError::PerPeerAboveTotal);
        }
        if outbound_ttl.is_zero() || inbound_ttl.is_zero() {
            return Err(QueueLimitsError::ZeroTtl);
        }
        Ok(Self {
            max_pending_per_peer,
            max_pending_total,
            outbound_ttl,
            inbound_ttl,
        })
    }

    pub const fn max_pending_per_peer(&self) -> usize {
        self.max_pending_per_peer
    }

    pub const fn max_pending_total(&self) -> usize {
        self.max_pending_total
    }

    pub const fn outbound_ttl(&self) -> Duration {
        self.outbound_ttl
    }

    pub const fn inbound_ttl(&self) -> Duration {
        self.inbound_ttl
    }
}

/// Which cap refused a message.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum QueueLimitKind {
    PerPeer,
    Total,
}

/// An outbound message that was never acknowledged within `outbound_ttl` and
/// has been removed from the queue.
///
/// "Never acknowledged", not "never delivered": the peer may have delivered it
/// and lost the ACK. What is certain is that ILM will not send it again, and
/// that the peer has been told to move its delivery frontier past it.
#[derive(Debug)]
pub struct Expired<M: MessageMetadata> {
    pub message: M,
    pub queued_at_ms: u64,
}

/// Where expired messages are reported. Called once per message, in id order
/// per peer.
pub trait ExpiryReport<M: MessageMetadata>: Send + Sync {
    fn expired(&self, expired: Expired<M>);
}

impl<M: MessageMetadata> ExpiryReport<M>
    for citadel_io::tokio::sync::mpsc::UnboundedSender<Expired<M>>
{
    fn expired(&self, expired: Expired<M>) {
        if let Err(unreported) = self.send(expired) {
            // The receiver is gone, so nobody can be told; say so loudly
            // rather than drop the report in silence.
            log::error!(target: "ism", "[ILM-EXPIRED] nobody is listening for expiry reports; msg_id={} to peer {} expired unreported", unreported.0.message.message_id(), unreported.0.message.destination_id());
        }
    }
}

/// The queue bounds and the expiry sink, passed together to `ILM::new`.
#[derive(Clone)]
pub struct Queues<M: MessageMetadata> {
    pub limits: QueueLimits,
    pub on_expired: Arc<dyn ExpiryReport<M>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    #[test]
    fn sensible_limits_are_accepted() {
        let limits = QueueLimits::new(4, 16, HOUR, HOUR).expect("valid");
        assert_eq!(limits.max_pending_per_peer(), 4);
        assert_eq!(limits.max_pending_total(), 16);
    }

    #[test]
    fn unusable_limits_are_refused() {
        assert_eq!(
            QueueLimits::new(0, 16, HOUR, HOUR),
            Err(QueueLimitsError::ZeroCap)
        );
        assert_eq!(
            QueueLimits::new(32, 16, HOUR, HOUR),
            Err(QueueLimitsError::PerPeerAboveTotal)
        );
        assert_eq!(
            QueueLimits::new(4, 16, Duration::ZERO, HOUR),
            Err(QueueLimitsError::ZeroTtl)
        );
        assert_eq!(
            QueueLimits::new(4, 16, HOUR, Duration::ZERO),
            Err(QueueLimitsError::ZeroTtl)
        );
    }
}

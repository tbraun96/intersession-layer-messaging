//! Reporting acknowledged rows to the layer above, then letting them go.
//!
//! The ACK is the only evidence that a message reached the peer's application,
//! and the row is the only record of which message it was. So the report comes
//! first and the row leaves only once the report was taken: a report that
//! failed leaves the row at or below the acknowledged frontier, where the next
//! outbound cycle finds it covered and reports it again (`AckReport`).

use crate::local_delivery::LocalDelivery;
use crate::{Backend, MessageMetadata, UnderlyingSessionTransport, ILM};
use serde::{Deserialize, Serialize};

impl<M, B, L, N> ILM<M, B, L, N>
where
    M: MessageMetadata + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    B: Backend<M> + Send + Sync + 'static,
    L: LocalDelivery<M> + Send + Sync + 'static,
    N: UnderlyingSessionTransport<Message = M> + Send + Sync + 'static,
{
    pub(crate) async fn report_acknowledged(&self, peer: M::PeerId, rows: Vec<M>) {
        if rows.is_empty() {
            return;
        }
        if let Err(e) = self.on_acknowledged.acknowledged(peer, &rows).await {
            log::error!(target: "ism", "[ILM-ACKED] could not report {} acknowledged message(s) to peer {peer}; kept, reported again next cycle: {e}", rows.len());
            return;
        }
        let ids: Vec<M::MessageId> = rows.iter().map(|m| m.message_id()).collect();
        // One operation, not one per id: a cumulative ACK retires a whole window.
        if let Err(e) = self.backend.clear_messages_outbound(peer, &ids).await {
            log::error!(target: "ism", "Failed to clear ACKed messages {ids:?}: {e:?}");
        }
    }
}

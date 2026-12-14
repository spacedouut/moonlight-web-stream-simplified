use std::sync::Arc;

use tokio::{
    spawn,
    sync::{oneshot, watch},
};
use tracing::{Instrument, debug_span, warn};
use webrtc::{
    data_channel::{DataChannel, DataChannelEvent},
    peer_connection::PeerConnection,
};

use crate::{
    api::bindings::{StreamStatsClientboundMessage, WebSocketClientboundMessage},
    app::AppError,
};

/// Relay -> client data channel carrying `WebSocketClientboundMessage::Stats` as JSON text.
pub struct StatsChannel {
    on_send: watch::Sender<Option<String>>,
}

impl StatsChannel {
    pub async fn new(peer: &dyn PeerConnection) -> Result<Self, AppError> {
        let channel: Arc<dyn DataChannel> =
            peer.create_data_channel("moonlight.stats", None).await?;
        let (on_send, mut messages) = watch::channel::<Option<String>>(None);
        let (opened, ready) = oneshot::channel();

        // Drain events even after opening. One full channel event queue can
        // block incoming SCTP traffic for every data channel on the peer.
        spawn({
            let channel = channel.clone();
            async move {
                let mut opened = Some(opened);
                while let Some(event) = channel.poll().await {
                    match event {
                        DataChannelEvent::OnOpen => {
                            if let Some(opened) = opened.take() {
                                let _ = opened.send(());
                            }
                        }
                        DataChannelEvent::OnClose => break,
                        _ => {}
                    }
                }
            }
            .instrument(debug_span!("stats data channel event drain"))
        });

        spawn(
            async move {
                if ready.await.is_err() {
                    return;
                }
                while messages.changed().await.is_ok() {
                    let message = messages.borrow_and_update().clone();
                    if let Some(message) = message
                        && let Err(err) = channel.send_text(&message).await
                    {
                        warn!(error = %err, "failed to send stats over data channel");
                        break;
                    }
                }
            }
            .instrument(debug_span!("stats data channel sender")),
        );

        Ok(Self { on_send })
    }

    pub fn send(&self, message: StreamStatsClientboundMessage) {
        let message = WebSocketClientboundMessage::Stats(message);
        match serde_json::to_string(&message) {
            Ok(json) => {
                self.on_send.send_replace(Some(json));
            }
            Err(err) => warn!(error = %err, "failed to serialize stats message"),
        }
    }
}

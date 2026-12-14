use std::sync::Arc;

use actix_web::web::Bytes;
use bytes::BytesMut;
use futures::future::pending;
use moonlight_common::stream::proto::control::packet::{
    ControlPacket, ControlPacketConfig, PacketDirection,
};
use rtc::data_channel::RTCDataChannelState;
use tokio::sync::{mpsc, watch};
use tokio::{select, spawn};
use tracing::{Instrument, debug_span, info, trace, warn};
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::PeerConnection;

use crate::api::stream::create_control_packet_config;
use crate::app::AppError;

pub enum ControlChannelEvent {
    Packet(ControlPacket),
    Closed,
}

pub struct ControlChannel {
    state: watch::Receiver<RTCDataChannelState>,
    closed: bool,
    on_receive: mpsc::Receiver<Bytes>,
    on_receive_sender: mpsc::Sender<Bytes>,
    on_send: mpsc::Sender<BytesMut>,
    config: ControlPacketConfig,
}

impl ControlChannel {
    pub async fn new(peer: &dyn PeerConnection) -> Result<Self, AppError> {
        let channel = peer.create_data_channel("moonlight.control", None).await?;
        let (on_receive_sender, on_receive) = mpsc::channel(256);
        let (on_send, mut on_send_receiver) = mpsc::channel(256);
        let (state_tx, state) = watch::channel(RTCDataChannelState::Connecting);

        spawn({
            let channel = channel.clone();
            let mut state = state.clone();
            async move {
                let opened = state
                    .wait_for(|state| *state != RTCDataChannelState::Connecting)
                    .await
                    .is_ok_and(|state| *state == RTCDataChannelState::Open);
                if !opened {
                    return;
                }
                while let Some(message) = on_send_receiver.recv().await {
                    trace!(message = ?message, "sending control message to webrtc peer");
                    if let Err(err) = channel.send(message).await {
                        warn!(error = %err, "failed to send message over data channel");
                        break;
                    }
                }
            }
            .instrument(debug_span!("main data channel sender"))
        });
        spawn({
            let sender = on_receive_sender.clone();
            async move {
                loop {
                    let event = select! {
                        _ = sender.closed() => break,
                        event = channel.poll() => event,
                    };
                    match event {
                        Some(DataChannelEvent::OnOpen) => {
                            state_tx.send_replace(RTCDataChannelState::Open);
                        }
                        Some(DataChannelEvent::OnMessage(message)) => {
                            if message.is_string {
                                warn!("received text message on main data channel");
                            }
                            if sender.send(message.data.freeze()).await.is_err() {
                                break;
                            }
                        }
                        Some(DataChannelEvent::OnClosing | DataChannelEvent::OnClose) | None => {
                            break;
                        }
                        _ => {}
                    }
                }
                state_tx.send_replace(RTCDataChannelState::Closed);
            }
            .instrument(debug_span!("main data channel event receiver"))
        });

        Ok(Self {
            state,
            closed: false,
            on_receive,
            on_receive_sender,
            on_send,
            config: create_control_packet_config(),
        })
    }

    pub fn try_add_channel(&mut self, label: &str, channel: &Arc<dyn DataChannel>) -> bool {
        if !label.starts_with("moonlight.control.") {
            return false;
        }
        info!(label = %label, "adding control channel");

        let channel = channel.clone();
        let on_receive_sender = self.on_receive_sender.clone();
        spawn(
            async move {
                loop {
                    let event = select! {
                        _ = on_receive_sender.closed() => break,
                        event = channel.poll() => event,
                    };
                    let Some(event) = event else { break };
                    if let DataChannelEvent::OnMessage(message) = event {
                        if message.is_string {
                            warn!("received text message on data channel");
                        }

                        if on_receive_sender.send(message.data.freeze()).await.is_err() {
                            break;
                        }
                    }
                }
            }
            .instrument(debug_span!("data channel", label = %label)),
        );

        true
    }

    pub fn send(&mut self, packet: ControlPacket) -> bool {
        let mut buffer = [0; ControlPacket::MAX_SIZE];

        let len = match packet.serialize(&self.config, &mut buffer) {
            Ok(value) => value,
            Err(err) => {
                warn!(error = %err, "failed to relay control packet from server to client");
                return true;
            }
        };
        let buffer = &buffer[0..len];

        let mut bytes = BytesMut::with_capacity(buffer.len());
        bytes.extend_from_slice(buffer);

        match self.on_send.try_send(bytes) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                warn!("dropping host control packet because the webrtc send queue is full");
                true
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    pub fn is_alive(&self) -> bool {
        !self.closed
    }

    /// # Cancel Safety
    /// This function is cancel safe.
    /// If it is cancelled no state is lost.
    pub async fn drive(&mut self) -> Result<ControlChannelEvent, AppError> {
        loop {
            if !self.is_alive() {
                // There's nothing to do
                return pending().await;
            }

            select! {
                result = self.on_receive.recv() => {
                    let Some(packet) = result else {
                        self.closed = true;
                        return Ok(ControlChannelEvent::Closed);
                    };
                    let Some(packet) = ControlPacket::deserialize(PacketDirection::ServerBound, &self.config, &packet) else {
                        warn!(packet = ?packet, "failed to deserialize packet from webrtc client");
                        continue;
                    };
                    return Ok(ControlChannelEvent::Packet(packet));
                }
                _ = self.state.wait_for(|state| *state == RTCDataChannelState::Closed) => {
                    self.closed = true;
                    return Ok(ControlChannelEvent::Closed);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_queue_full_does_not_close_channel() {
        let (_state_tx, state) = watch::channel(RTCDataChannelState::Connecting);
        let (on_receive_sender, on_receive) = mpsc::channel(1);
        let (on_send, _on_send_receiver) = mpsc::channel(1);
        let mut control = ControlChannel {
            state,
            closed: false,
            on_receive,
            on_receive_sender,
            on_send,
            config: create_control_packet_config(),
        };

        assert!(control.send(ControlPacket::RequestIdr));
        // Queue is now full, but the receiver is still alive so send() must not
        // signal stream closure.
        assert!(control.send(ControlPacket::RequestIdr));
    }

    #[test]
    fn send_returns_false_when_receiver_closed() {
        let (_state_tx, state) = watch::channel(RTCDataChannelState::Closed);
        let (on_receive_sender, on_receive) = mpsc::channel(1);
        let (on_send, on_send_receiver) = mpsc::channel(1);
        drop(on_send_receiver);
        let mut control = ControlChannel {
            state,
            closed: false,
            on_receive,
            on_receive_sender,
            on_send,
            config: create_control_packet_config(),
        };

        assert!(!control.send(ControlPacket::RequestIdr));
    }
}

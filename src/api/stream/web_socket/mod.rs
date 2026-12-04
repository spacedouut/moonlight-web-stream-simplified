use std::{pin::pin, time::Duration};

use crate::api::bindings::{
    StreamStatsClientboundMessage, StreamStatsServerboundMessage, WebSocketChannel,
    WebSocketClientboundMessage, WebSocketServerboundMessage,
};
use actix_web::{Error, HttpRequest, HttpResponse, get, rt::spawn, web::Payload};
use actix_ws::{Message, MessageStream, Session};
use bytes::{Bytes, BytesMut};
use moonlight_common::stream::{
    proto::{
        audio::AudioStreamEvent,
        control::{
            ControlStreamEvent,
            packet::{ControlPacket, ControlPacketConfig, PacketDirection},
        },
        video::VideoStreamEvent,
    },
    tokio::{MoonlightStream, MoonlightStreamEvent},
};
use tokio::{
    select,
    sync::mpsc::{self, error::TrySendError},
    time::{Instant, interval, sleep},
};
use tracing::{Instrument, debug, debug_span, error, info, instrument, trace, warn};

use crate::{
    api::stream::{
        create_control_packet_config, start_moonlight_stream,
        telemetry::{RelayClock, RelayTelemetry, VIDEO_HEADER_LEN, write_video_header},
        web_socket::delay_controller::{DelayController, DelayState},
    },
    app::{App, AppError, auth::AuthUser},
};

/// Queue delay below which the client has caught up and video is sent again.
const RESUME_DELAY: Duration = Duration::from_millis(50);
/// Minimum time between idr requests while video is dropped.
const IDR_REQUEST_INTERVAL: Duration = Duration::from_millis(250);
/// If the delay is still high after dropping video for this long, nothing is queued anymore
/// and the latency of the link itself has changed.
const REBASE_AFTER: Duration = Duration::from_millis(500);
/// After resuming, the idr itself briefly raises the delay, so only severe delay drops video again.
const RESUME_GRACE: Duration = Duration::from_millis(300);
/// Media is real-time data; a longer queue only adds latency and memory use.
const WS_MEDIA_QUEUE_CAPACITY: usize = 16;
/// Telemetry is useful for adaptation, but must not crowd out control packets.
const WS_TELEMETRY_QUEUE_CAPACITY: usize = 4;
/// Small control-only queue slots. Control packets are tiny, so this adds little
/// memory while keeping state changes deliverable when media congests the queue.
const WS_CONTROL_QUEUE_CAPACITY: usize = 8;

mod delay_controller;

enum WsData {
    Ping(Bytes),
    Bytes(Bytes),
    Text(String),
}

struct WsQueues {
    media: mpsc::Sender<WsData>,
    telemetry: mpsc::Sender<WsData>,
    control: mpsc::Sender<WsData>,
}

#[get("/host/stream/web_socket")]
#[instrument(skip(app, req, body_stream))]
pub async fn web_socket_stream(
    app: actix_web::web::Data<App>,
    user: AuthUser,
    req: HttpRequest,
    body_stream: Payload,
) -> Result<HttpResponse, Error> {
    // upgrade connection to web socket connection
    let (res, ws_sender, ws_receiver) = actix_ws::handle(&req, body_stream)?;

    spawn(
        async move {
            match handle_ws(app, user, ws_sender, ws_receiver).await {
                Ok(_) => {}
                Err(err) => {
                    error!(error = %err, "stream failed");
                }
            }
        }
        .instrument(debug_span!("ws handler")),
    );

    Ok(res)
}

async fn handle_ws(
    app: actix_web::web::Data<App>,
    user: AuthUser,
    mut ws_sender: Session,
    mut ws_receiver: MessageStream,
) -> Result<(), AppError> {
    let control_config = create_control_packet_config();

    // Wait for stream request
    let stream_request = select! {
        _ = sleep(Duration::from_secs(10)) => {
            return Err(AppError::StreamClosed);
        }
        request = ws_receiver.recv() => request
    };

    // Deserialize message
    let stream_request = match stream_request.expect("stream request") {
        Ok(Message::Text(text)) => text,
        Ok(message) => {
            error!(message = ?message, "web socket received unexpected start message");
            return Err(AppError::StreamClosed);
        }
        Err(err) => {
            error!(error = %err, "web socket protocol error");
            return Err(AppError::StreamClosed);
        }
    };
    let stream_request = match serde_json::from_str::<WebSocketServerboundMessage>(&stream_request)
    {
        Ok(WebSocketServerboundMessage::Request(request)) => request,
        Ok(message) => {
            error!(message = ?message, "expected web socket stream request but got another message");
            return Err(AppError::StreamClosed);
        }
        Err(err) => {
            error!(error = %err, "failed to deserialize json");
            return Err(AppError::StreamClosed);
        }
    };

    let (stream, stream_response) = match start_moonlight_stream(&app, &user, &stream_request).await
    {
        Ok(value) => value,
        Err(err) => {
            // Tell the client why the stream couldn't be started before
            // closing: a silent close would leave it with no reason at all.
            let body = WebSocketClientboundMessage::Error(err.api_error_body());
            if let Ok(text) = serde_json::to_string(&body) {
                let _ = ws_sender.text(text).await;
            }
            let reason = actix_ws::CloseReason {
                code: actix_ws::CloseCode::Error,
                description: Some(err.describe().code.to_string()),
            };
            let _ = ws_sender.close(Some(reason)).await;
            return Err(err);
        }
    };
    let response = WebSocketClientboundMessage::Response(stream_response);
    info!(response = ?response, "sending response to client");

    let (media_sender, mut media_receiver) = mpsc::channel(WS_MEDIA_QUEUE_CAPACITY);
    let (telemetry_sender, mut telemetry_receiver) = mpsc::channel(WS_TELEMETRY_QUEUE_CAPACITY);
    let (control_sender, mut control_receiver) = mpsc::channel(WS_CONTROL_QUEUE_CAPACITY);
    spawn(
        async move {
            let mut media_open = true;
            let mut telemetry_open = true;
            let mut control_open = true;

            while media_open || telemetry_open || control_open {
                select! {
                    biased;
                    data = control_receiver.recv(), if control_open => {
                        match data {
                            Some(data) => {
                                if !write_ws_data(&mut ws_sender, data).await {
                                    break;
                                }
                            }
                            None => control_open = false,
                        }
                    }
                    data = telemetry_receiver.recv(), if telemetry_open => {
                        match data {
                            Some(data) => {
                                if !write_ws_data(&mut ws_sender, data).await {
                                    break;
                                }
                            }
                            None => telemetry_open = false,
                        }
                    }
                    data = media_receiver.recv(), if media_open => {
                        match data {
                            Some(data) => {
                                if !write_ws_data(&mut ws_sender, data).await {
                                    break;
                                }
                            }
                            None => media_open = false,
                        }
                    }
                }
            }

            debug!("stopped web socket sending task");
        }
        .instrument(debug_span!("ws_sender")),
    );

    let ws_queues = WsQueues {
        media: media_sender,
        telemetry: telemetry_sender,
        control: control_sender,
    };

    // send response
    send_ws_message(&ws_queues, response);

    // main loop
    if let Err(err) = ws_loop(ws_queues, ws_receiver, stream, control_config).await {
        error!(error = %err, "web socket main loop errored, closing stream");
    }

    Ok(())
}

async fn ws_loop(
    ws_queues: WsQueues,
    mut ws_receiver: MessageStream,
    mut stream: MoonlightStream,
    control_config: ControlPacketConfig,
) -> Result<(), AppError> {
    let mut relay_stats_ticker = pin!(interval(Duration::from_secs(1)));
    let clock = RelayClock::new();
    let mut telemetry = RelayTelemetry::new();

    let mut ping_ticker = pin!(interval(Duration::from_millis(100)));
    let mut delay_controller = DelayController::default();

    let mut dropping_video_since: Option<Instant> = None;
    let mut last_idr_request = Instant::now();
    let mut resumed_at = Instant::now();
    let mut ws_stopped = false;

    loop {
        if !stream.is_alive() {
            break;
        }

        delay_controller.update(Instant::now());

        select! {
            // drive the moonlight stream forward
            result = stream.drive() => {
                let event = result?;

                match event {
                    MoonlightStreamEvent::Audio(AudioStreamEvent::OnFrame(frame)) => {
                        if ws_stopped {
                            continue;
                        }

                        if matches!(delay_controller.delay_state(Instant::now()), DelayState::Severe) {
                            trace!("dropping audio packet because of congestion");
                            continue;
                        }

                        let mut buffer = BytesMut::with_capacity(1 + frame.buffer.len());
                        buffer.extend_from_slice(&[WebSocketChannel::AUDIO]);
                        buffer.extend_from_slice(&frame.buffer);

                        match ws_queues.media.try_send(WsData::Bytes(buffer.freeze())) {
                            Ok(()) => {}
                            Err(TrySendError::Full(_)) => {
                                trace!("dropping audio packet because the web socket queue is full");
                            }
                            Err(TrySendError::Closed(_)) => break,
                        }
                    }
                    MoonlightStreamEvent::Video(VideoStreamEvent::SignalIdr) => {
                        telemetry.on_host_idr_request();
                        if let Err(err)=  stream.send_raw(ControlPacket::RequestIdr) {
                            warn!(error = %err, "failed to request idr after the moonlight video stream requested an idr");
                        }
                    }
                    MoonlightStreamEvent::Video(VideoStreamEvent::OnFrame(frame)) => {
                        if ws_stopped {
                            continue;
                        }

                        // TODO: make frame type from video packet public, 2==Idr
                        let is_idr = frame.metadata().frame_type.serialize() == 2;

                        let now = Instant::now();

                        if let Some(since) = dropping_video_since {
                            // A stalled client is behind, not on a slower link, so only answered pings may move the base.
                            if now.duration_since(since) >= REBASE_AFTER
                                && delay_controller.queue_delay(now) > RESUME_DELAY
                                && !delay_controller.is_stalled(now)
                            {
                                debug!(queue_delay = ?delay_controller.queue_delay(now), "delay stays high without video, taking it as the new base latency");
                                delay_controller.rebase();
                            }

                            let caught_up = delay_controller.queue_delay(now) <= RESUME_DELAY;

                            if is_idr && caught_up {
                                info!(dropped_for = ?now.duration_since(since), "web socket client caught up, resuming video");

                                dropping_video_since = None;
                                resumed_at = now;
                            } else {
                                // Only request an idr once the queue has drained, an earlier one would be dropped too.
                                if caught_up && now.duration_since(last_idr_request) >= IDR_REQUEST_INTERVAL {
                                    last_idr_request = now;

                                    if let Err(err) = stream.send_raw(ControlPacket::RequestIdr) {
                                        warn!(error = %err, "failed to request idr");
                                    }
                                }
                                continue;
                            }
                        } else if match delay_controller.delay_state(now) {
                            DelayState::Normal => false,
                            DelayState::Congested => now.duration_since(resumed_at) >= RESUME_GRACE,
                            DelayState::Severe => true,
                        } {
                            warn!(queue_delay = ?delay_controller.queue_delay(now), "web socket client is behind, dropping video until it caught up");

                            dropping_video_since = Some(now);
                            continue;
                        }

                        // TODO: avoid using payloading and depayloading the frame like this
                        let raw = frame.raw();
                        let metadata = frame.metadata();
                        telemetry.on_frame(&metadata, raw.len());

                        let mut buffer = BytesMut::with_capacity(1 + VIDEO_HEADER_LEN + raw.len());
                        buffer.resize(1 + VIDEO_HEADER_LEN, 0);
                        buffer[0] = WebSocketChannel::VIDEO;
                        write_video_header(&mut buffer[1..], &metadata, clock.now_us());
                        buffer.extend_from_slice(raw);

                        match ws_queues.media.try_send(WsData::Bytes(buffer.freeze())) {
                            Ok(()) => {}
                            Err(TrySendError::Full(_)) => {
                                telemetry.on_backlog_drop();
                                dropping_video_since.get_or_insert(now);
                                continue;
                            }
                            Err(TrySendError::Closed(_)) => break,
                        }
                    }
                    MoonlightStreamEvent::Control(ControlStreamEvent::Packet(packet)) => {
                        let mut buffer = vec![0; ControlPacket::MAX_SIZE + 1];

                        buffer[0] = WebSocketChannel::CONTROL;

                        #[allow(clippy::unwrap_used)]
                        let packet_len = packet
                            .serialize(&control_config, buffer[1..].as_mut_array().unwrap())
                            .unwrap();

                        buffer.truncate(1 + packet_len);
                        match ws_queues.control.try_send(WsData::Bytes(buffer.into())) {
                            Ok(()) => {}
                            Err(TrySendError::Full(_)) => {
                                // Control packets are stateful and ordered. If even their dedicated
                                // queue is full, closing is safer than silently losing one.
                                warn!("web socket control queue is full");
                                break;
                            }
                            Err(TrySendError::Closed(_)) => break,
                        }
                    }
                    _ => {}
                }
            }
            // delay controller
            _ = ping_ticker.tick(), if !ws_stopped => {
                let now = Instant::now();
                let (ping_id, bytes) = delay_controller.next_ping();

                match ws_queues.telemetry.try_send(WsData::Ping(bytes)) {
                    Ok(()) => delay_controller.on_ping_sent(ping_id, now),
                    Err(TrySendError::Full(_)) => {}
                    Err(TrySendError::Closed(_)) => {
                        warn!("failed to send ping");
                        break;
                    }
                }
            }
            // relay stats
            _ = relay_stats_ticker.tick() => {
                let rtt = match stream.estimated_rtt() {
                    Ok(value) => value,
                    Err(err) => {
                        warn!(error = %err, "failed to send rtt to client");
                        break;
                    }
                };

                let stats = telemetry.take(clock.now_us(), Some((rtt.rtt, rtt.rtt_variance)), None);
                send_ws_message(
                    &ws_queues,
                    WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::RelayStats(stats)),
                );
            }
            // Handle incoming ws requests
            result = ws_receiver.recv(), if !ws_stopped => {
                let Some(Ok(message)) = result else {
                    ws_stopped = true;
                    let _ = stream.disconnect();
                    continue;
                };

                match message {
                    Message::Binary(message) => {
                        if message.is_empty() {
                            continue;
                        }

                        if message[0] == WebSocketChannel::CONTROL {
                            let Some(packet) = ControlPacket::deserialize(
                                PacketDirection::ServerBound,
                                &control_config,
                                &message[1..],
                            ) else {
                                warn!(message = ?message, "received unknown control packet");
                                continue;
                            };

                            if let Err(err) = stream.send_raw(packet) {
                                warn!(error = %err, "failed to send control packet");
                            }
                        }
                    }
                    Message::Text(text) => {
                        let message = match serde_json::from_str::<WebSocketServerboundMessage>(&text) {
                            Ok(value) => value,
                            Err(err) => {
                                warn!(error = %err, "failed to deserialize serverbound web socket message");
                                continue;
                            }
                        };

                        if let WebSocketServerboundMessage::Stats(StreamStatsServerboundMessage::Ping(id)) =
                            message
                            && !send_ws_message(&ws_queues, WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::Pong {
                                id,
                                relay_time_us: clock.now_us() as f64,
                            }))
                        {
                            break;
                        }
                    }
                    Message::Pong(bytes) => {
                        delay_controller.on_pong_receive(&bytes, Instant::now());
                    }
                    Message::Close(_) => {
                        // Stop the host stream but keep driving it so the host gets a graceful
                        // disconnect, and stop relaying video and audio to the closed connection.
                        info!("client closed the web socket, stopping the host stream");
                        ws_stopped = true;
                        let _ = stream.disconnect();
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

async fn write_ws_data(ws_sender: &mut Session, data: WsData) -> bool {
    match data {
        WsData::Bytes(bytes) => ws_sender.binary(bytes).await.is_ok(),
        WsData::Text(text) => ws_sender.text(text).await.is_ok(),
        WsData::Ping(bytes) => ws_sender.ping(&bytes).await.is_ok(),
    }
}

fn send_ws_message(queues: &WsQueues, message: WebSocketClientboundMessage) -> bool {
    trace!(message = ?message, "sending text message to client");

    let droppable = matches!(
        message,
        WebSocketClientboundMessage::Stats(StreamStatsClientboundMessage::RelayStats(_))
    );
    let sender = if droppable {
        &queues.telemetry
    } else {
        &queues.control
    };

    let text = match serde_json::to_string(&message) {
        Ok(value) => value,
        Err(err) => {
            warn!(error = %err, "failed to send web socket message");
            return false;
        }
    };

    match sender.try_send(WsData::Text(text)) {
        Ok(()) => true,
        Err(err) => {
            warn!(error = %err, "failed to send web socket message");
            false
        }
    }
}

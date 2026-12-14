use std::{sync::Arc, time::Duration};

use serde::Serialize;
use tokio::{
    spawn,
    sync::{mpsc::Sender, watch},
    time::{sleep, timeout},
};
use tracing::{debug, warn};

use crate::app::{App, AppError, auth::AuthUser};

pub enum ExternalStreamEvent {
    WebRTCAddIceCandidate { ice_sdp_frag: String },
    Stop,
}

#[derive(Default)]
pub(crate) struct IceGathering {
    pub candidates: Vec<String>,
    pub complete: bool,
}

#[derive(Serialize)]
pub(crate) struct IceCandidateBatch {
    pub candidates: Vec<String>,
    pub next: usize,
    pub complete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId(pub u32);

#[derive(Clone)]
pub struct Stream {
    inner: Arc<StreamInner>,
}

impl Stream {
    pub async fn new(
        app: &App,
        owner: AuthUser,
        event_sender: Sender<ExternalStreamEvent>,
        ice_gathering: watch::Receiver<IceGathering>,
    ) -> Result<Self, AppError> {
        app.insert_stream(|id| {
            let app_ref = app.new_ref();
            spawn({
                let event_sender = event_sender.clone();
                async move {
                    loop {
                        sleep(Duration::from_secs(30)).await;
                        let app = match app_ref.access() {
                            Ok(value) => value,
                            Err(err) => {
                                warn!(stream_id = ?id, error = %err, "failed to acquire app in alive check for stream");
                                return;
                            }
                        };
                        if event_sender.is_closed() {
                            debug!("identified stream as closed, waiting before removing it");
                            sleep(Duration::from_secs(10)).await;
                            app.streams.write().await.remove(&id);
                            return;
                        }
                    }
                }
            });
            Self { inner: Arc::new(StreamInner { id, owner, event_sender, ice_gathering }) }
        }).await
    }

    pub fn id(&self) -> StreamId {
        self.inner.id
    }

    pub fn owner(&self) -> &AuthUser {
        &self.inner.owner
    }

    pub(crate) async fn ice_candidates(&self, offset: usize) -> IceCandidateBatch {
        let mut gathering = self.inner.ice_gathering.clone();
        let _ = timeout(
            Duration::from_secs(2),
            gathering.wait_for(|state| state.complete || state.candidates.len() > offset),
        )
        .await;
        let state = gathering.borrow();
        IceCandidateBatch {
            candidates: state.candidates.get(offset..).unwrap_or_default().to_vec(),
            next: state.candidates.len(),
            complete: state.complete,
        }
    }

    pub async fn send_event(&self, event: ExternalStreamEvent) -> Result<(), AppError> {
        self.inner
            .event_sender
            .send(event)
            .await
            .map_err(|_| AppError::StreamClosed)
    }

    #[allow(unused)]
    pub fn is_alive(&self) -> Result<bool, AppError> {
        Ok(!self.inner.event_sender.is_closed())
    }
}

pub(crate) struct StreamInner {
    pub(crate) id: StreamId,
    pub(crate) owner: AuthUser,
    pub(crate) event_sender: Sender<ExternalStreamEvent>,
    ice_gathering: watch::Receiver<IceGathering>,
}

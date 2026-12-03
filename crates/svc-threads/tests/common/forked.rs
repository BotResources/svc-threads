//! `thread.forked` (0.14.0) — the event Threads publishes once per confirmed
//! fork, so that a service holding rows about the origin's messages copies
//! them for the fork. Read on the contract's event coordinates, as any
//! consumer reads it; a capture replays the event stream from its start, so
//! it may be bound at any point of a scenario and still holds every event.

use br_core_integration::IntegrationEvent;
use br_test_harness::{EventCapture, FabricTestNats};
use contract_threads::{ThreadForked, ThreadsEvent};
use serde_json::Value;
use uuid::Uuid;

/// One `thread.forked` event as the bus carried it.
#[derive(Debug, Clone, PartialEq)]
pub struct Forked {
    pub event_id: Uuid,
    /// The envelope's `event_type` and `version`.
    pub event_type: String,
    pub version: u8,
    pub causation_id: Option<Uuid>,
    pub payload: ThreadForked,
    /// The payload as published: an absent optional key is read here.
    pub raw_payload: Value,
}

pub struct ForkedEvents {
    capture: EventCapture,
}

impl ForkedEvents {
    pub async fn bind(nats: &FabricTestNats) -> Self {
        Self {
            capture: nats.capture_events(&[&ThreadForked::coords()]).await,
        }
    }

    /// Every `thread.forked` event published so far.
    pub fn all(&self) -> Vec<Forked> {
        let mut correlations: Vec<Uuid> = Vec::new();
        for correlation in self.capture.correlation_ids() {
            if !correlations.contains(&correlation) {
                correlations.push(correlation);
            }
        }
        correlations
            .into_iter()
            .flat_map(|correlation| self.capture.for_correlation(correlation))
            .map(|captured| decode(&captured.payload))
            .collect()
    }

    /// The events the fork command `command_id` caused.
    pub fn caused_by(&self, command_id: Uuid) -> Vec<Forked> {
        self.all()
            .into_iter()
            .filter(|event| event.causation_id == Some(command_id))
            .collect()
    }

    /// The events naming `fork` as the fork.
    pub fn naming(&self, fork: Uuid) -> Vec<Forked> {
        self.all()
            .into_iter()
            .filter(|event| event.payload.thread_id == fork)
            .collect()
    }

    pub async fn stop(self) {
        self.capture.stop().await;
    }
}

fn decode(bytes: &[u8]) -> Forked {
    let envelope: IntegrationEvent<Value> =
        serde_json::from_slice(bytes).expect("a thread.forked event in the integration envelope");
    let payload: ThreadForked = serde_json::from_value(envelope.payload.clone())
        .unwrap_or_else(|e| panic!("a thread.forked payload ({e}): {}", envelope.payload));
    Forked {
        event_id: envelope.event_id,
        event_type: envelope.event_type.clone(),
        version: envelope.version,
        causation_id: envelope.metadata.causation_id,
        payload,
        raw_payload: envelope.payload,
    }
}

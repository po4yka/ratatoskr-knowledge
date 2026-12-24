//! Intake of the cancel commands of Platform.
//!
//! A command does not say which service runs the operation, so every cancel is recorded, and only
//! an operation that a capture handed to Knowledge is answered (`CaptureOperations`).

use std::time::Duration;

use ratatoskr_event_envelope::{CommandEnvelope, CommandPayload as _};
use ratatoskr_knowledge::{CaptureOperation, CaptureOperations, Database, ReportCause};
use ratatoskr_operation_contracts::PlatformOperationCancelRequested;
use ratatoskr_service_runtime::{ConsumerSpec, Disposition, Incoming, Processor};

use crate::workers::REDELIVERY;

const STREAM: &str = "ratatoskr_commands";
const DURABLE: &str = "ratatoskr_knowledge_operation_cancels";
const SUBJECT: &str = "cmd.platform.operation.cancel_requested.v1";
const ACK_WAIT: Duration = Duration::from_secs(30);
const PRODUCER: &str = "ratatoskr-platform";

/// The durable of the cancels as Edge provisions it.
pub(crate) fn cancel_consumer() -> ConsumerSpec {
    ConsumerSpec::new(STREAM, DURABLE, [SUBJECT], ACK_WAIT).redelivery(REDELIVERY)
}

/// Records each cancel and confirms the ones that stop an analysis.
#[derive(Debug)]
pub(crate) struct CancelProcessor {
    database: Database,
}

impl CancelProcessor {
    pub(crate) const fn new(database: Database) -> Self {
        Self { database }
    }
}

impl Processor for CancelProcessor {
    async fn process(&self, message: &Incoming) -> Disposition {
        let Ok(envelope) = CommandEnvelope::from_json(&message.payload) else {
            return Disposition::Reject("undecodable");
        };
        if envelope.command_type.to_wire() != PlatformOperationCancelRequested::COMMAND_TYPE
            || envelope.producer.as_str() != PRODUCER
        {
            return Disposition::Reject("producer");
        }
        let Some(tenant) = envelope.tenant_id else {
            return Disposition::Reject("tenant");
        };
        let Ok(command) = envelope.payload_as::<PlatformOperationCancelRequested>() else {
            return Disposition::Reject("payload");
        };
        let Ok(cause) = ReportCause::of_command(&envelope) else {
            return Disposition::Reject("cause");
        };
        let operation = CaptureOperation {
            operation_id: command.operation_id,
            tenant,
        };
        let operations = CaptureOperations::new(&self.database);
        match operations.cancel(&operation, &cause).await {
            Ok(()) => Disposition::Done,
            Err(error) if error.is_permanent() => Disposition::Reject("unprocessable"),
            Err(_) => Disposition::Retry,
        }
    }
}

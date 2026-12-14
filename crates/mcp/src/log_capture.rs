//! Deterministic capture of `tracing` diagnostics for tests.
//!
//! Test-only: a minimal [`tracing::Subscriber`] with no extra dependencies.
//! Tests install it as the thread-local default, exercise one failure path,
//! then assert on the captured events. Every new diagnostic callsite below
//! is first hit under its test's capturing subscriber on the test thread
//! (all capture tests use the current-thread runtime), so the process-wide
//! interest cache cannot poison the capture; keep one failure path per test
//! and never rely on events from another thread.
use std::sync::{Arc, Mutex};
use tracing::{
    Event, Level, Metadata,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

/// One captured `tracing` event: its structured fields plus the message.
#[derive(Clone, Debug)]
pub struct CapturedEvent {
    pub fields: Vec<(String, String)>,
    pub message: String,
}

impl CapturedEvent {
    pub fn code(&self) -> Option<&str> {
        self.fields
            .iter()
            .find(|(name, _)| name == "diagnostic_code")
            .map(|(_, value)| value.as_str())
    }

    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.as_str())
    }
}

/// Thread-safe sink installed as the thread-local default subscriber.
#[derive(Clone, Default, Debug)]
pub struct CapturedLogs {
    events: Arc<Mutex<Vec<CapturedEvent>>>,
}

impl CapturedLogs {
    /// Install this sink for the current thread; the returned guard must be
    /// held across every `.await` of the exercised path.
    pub fn install(&self) -> tracing::dispatcher::DefaultGuard {
        tracing::dispatcher::set_default(&tracing::dispatcher::Dispatch::new(CaptureSubscriber {
            logs: self.clone(),
        }))
    }

    pub fn events(&self) -> Vec<CapturedEvent> {
        self.events.lock().unwrap().clone()
    }

    /// Events carrying exactly this `diagnostic_code`.
    pub fn with_code(&self, code: &str) -> Vec<CapturedEvent> {
        self.events()
            .into_iter()
            .filter(|event| event.code() == Some(code))
            .collect()
    }

    /// Every captured field value and message joined; for leak assertions.
    pub fn joined(&self) -> String {
        self.events()
            .iter()
            .map(|event| {
                let mut parts: Vec<&str> = event
                    .fields
                    .iter()
                    .map(|(_, value)| value.as_str())
                    .collect();
                parts.push(event.message.as_str());
                parts.join("\n")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

struct CaptureSubscriber {
    logs: CapturedLogs,
}

struct FieldCapture {
    fields: Vec<(String, String)>,
    message: String,
}

impl Visit for FieldCapture {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_owned();
        } else {
            self.fields
                .push((field.name().to_owned(), value.to_owned()));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let rendered = format!("{value:?}");
        if field.name() == "message" {
            self.message = rendered;
        } else {
            self.fields.push((field.name().to_owned(), rendered));
        }
    }
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut capture = FieldCapture {
            fields: Vec::new(),
            message: String::new(),
        };
        event.record(&mut capture);
        self.logs.events.lock().unwrap().push(CapturedEvent {
            fields: capture.fields,
            message: capture.message,
        });
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

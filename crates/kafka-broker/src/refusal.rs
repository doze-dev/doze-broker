//! Why a request, or a part of one, is refused: Kafka's code and, when Kafka's answer carries one, its message.

use kafka_wire::ResponseError;

/// A refusal as an answer gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refusal {
    pub(crate) code: ResponseError,
    /// `None` where Kafka answers with no message.
    pub(crate) message: Option<String>,
}

impl Refusal {
    /// A refusal with Kafka's message.
    pub(crate) fn new(code: ResponseError, message: impl Into<String>) -> Self {
        Self {
            code,
            message: Some(message.into()),
        }
    }

    /// A refusal Kafka answers with its code alone.
    pub(crate) const fn bare(code: ResponseError) -> Self {
        Self {
            code,
            message: None,
        }
    }

    /// The message, or nothing.
    #[cfg(test)]
    pub(crate) fn words(&self) -> &str {
        self.message.as_deref().unwrap_or_default()
    }
}

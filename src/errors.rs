use std::fmt;

/// Why a request failed.
///
/// Holds only fixed reasons, an HTTP status, a stable server code, or the name
/// of a refused field. It never holds the token, URL, request, response body or
/// an underlying HTTP-library error, and [`std::error::Error::source`] is `None`.
///
/// Dropping an operation's future cancels it locally and yields no `Error`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// Log iteration received an invalid control envelope. No response data is retained.
    LogStreamResponseInvalid,
    /// A pending log advancement was dropped; this iterator cannot dispatch again.
    LogStreamInterrupted,
    /// Refused before dispatch. This is the only variant that proves that a
    /// mutation was not applied. The message names the field, never its value.
    NotSent(String),
    /// The server answered with a status that is neither success nor a redirect.
    Http {
        /// HTTP status.
        status: u16,
        /// The server's stable error code, or `request_failed` if it gave no usable one.
        code: String,
    },
    /// No complete answer arrived. A mutation may have been applied.
    Transport(TransportFailure),
    /// The deadline passed. A mutation may have been applied.
    Timeout,
    /// A success status arrived with an unusable body. A mutation was probably applied.
    Response {
        /// HTTP status.
        status: u16,
        /// What was wrong with the body.
        reason: ResponseFailure,
    },
}

/// Fixed reasons for [`Error::Transport`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransportFailure {
    /// The connection could not be made.
    Connect,
    /// The connection failed while sending the request or reading the answer.
    Exchange,
    /// The server answered with a redirect, which is never followed.
    Redirect,
}

/// Fixed reasons for [`Error::Response`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResponseFailure {
    /// The body is longer than [`crate::MAX_RESPONSE_BODY_BYTES`].
    TooLarge,
    /// The body is not one valid JSON object.
    InvalidJson,
}

impl Error {
    /// Whether the request was refused locally, so it cannot have been applied.
    pub fn is_not_sent(&self) -> bool {
        matches!(self, Self::NotSent(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LogStreamResponseInvalid => f.write_str("invalid log stream response"),
            Self::LogStreamInterrupted => f.write_str("log stream advancement interrupted"),
            Self::NotSent(message) => write!(f, "request not sent: {message}"),
            Self::Http { status, code } => write!(f, "({status}) {code}"),
            Self::Transport(TransportFailure::Connect) => f.write_str("could not connect"),
            Self::Transport(TransportFailure::Exchange) => {
                f.write_str("connection failed before a complete answer")
            }
            Self::Transport(TransportFailure::Redirect) => f.write_str("redirect refused"),
            Self::Timeout => f.write_str("request deadline passed"),
            Self::Response { status, reason } => match reason {
                ResponseFailure::TooLarge => write!(f, "({status}) response body is too large"),
                ResponseFailure::InvalidJson => {
                    write!(f, "({status}) response body is not a valid JSON object")
                }
            },
        }
    }
}

impl std::error::Error for Error {}

pub(crate) fn refuse<T>(message: impl Into<String>) -> Result<T, Error> {
    Err(Error::NotSent(message.into()))
}

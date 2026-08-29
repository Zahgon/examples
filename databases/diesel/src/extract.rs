//! Extractors and the error response type.
//!
//! Axum's built-in rejections do not match the responses this application has always returned for
//! a malformed path segment or an unacceptable request body, so both extractors are spelled out
//! here and reject with [`AppError`], which renders a plain-text body the way the application's
//! error responses have always been rendered.

use axum::{
    async_trait,
    body::Bytes,
    extract::{FromRequest, FromRequestParts, Path, Request, rejection::BytesRejection},
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use serde::{
    Deserialize,
    de::{DeserializeOwned, value::StrDeserializer},
};
use uuid::Uuid;

/// Maximum accepted request body size, in bytes.
const PAYLOAD_LIMIT: usize = 2_097_152; // 2 mb

/// An error response: a status code and a plain-text body carrying the message.
#[derive(Debug)]
pub struct AppError {
    status: StatusCode,
    message: String,
    close: bool,
}

impl AppError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            close: false,
        }
    }

    /// Marks the response as ending the connection.
    ///
    /// A rejection issued without reading the request body leaves that body unread on the wire,
    /// so the connection cannot be reused for another request.
    pub fn close_connection(mut self) -> Self {
        self.close = true;
        self
    }

    /// Maps any error to a 500 response carrying its `Display` output.
    pub fn internal_server_error(err: impl std::fmt::Display) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let mut res = (self.status, self.message).into_response();

        if self.close {
            res.headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
        }

        res
    }
}

/// Extracts a [`Uuid`] from the single dynamic path segment.
///
/// A segment that is not a UUID is not a client error the router can recover from: the resource
/// simply does not exist, so the rejection carries the deserializer's own message and the same
/// status an unknown user gets.
#[derive(Debug, Clone, Copy)]
pub struct PathUuid(Uuid);

impl PathUuid {
    pub fn into_inner(self) -> Uuid {
        self.0
    }
}

#[async_trait]
impl<S: Send + Sync> FromRequestParts<S> for PathUuid {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Path(segment) = Path::<String>::from_request_parts(parts, state)
            .await
            .map_err(|err| AppError::new(StatusCode::NOT_FOUND, err.body_text()))?;

        // deserialize rather than parse, so the message is the one the UUID crate's `Deserialize`
        // impl produces, exactly as it was when the path was deserialized by the framework
        Uuid::deserialize(StrDeserializer::<serde::de::value::Error>::new(&segment))
            .map(PathUuid)
            .map_err(|err| AppError::new(StatusCode::NOT_FOUND, err.to_string()))
    }
}

/// Extracts a JSON request body.
///
/// Content-type validation, the payload limit and the wording of every rejection follow what this
/// application returned before the migration.
#[derive(Debug, Clone)]
pub struct Json<T>(pub T);

#[async_trait]
impl<T, S> FromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        if !accepts_json(req.headers()) {
            let mut rejection = AppError::new(StatusCode::BAD_REQUEST, "Content type error");

            // when a body with an announced length is refused unread, the unread remainder ends
            // the connection; a request without one leaves the connection as it was found
            if carries_body(req.headers()) {
                rejection = rejection.close_connection();
            }

            return Err(rejection);
        }

        let content_length = content_length(req.headers());

        let bytes = Bytes::from_request(req, state)
            .await
            .map_err(|err| payload_rejection(err, content_length))?;

        serde_json::from_slice(&bytes).map(Json).map_err(|err| {
            AppError::new(
                StatusCode::BAD_REQUEST,
                format!("Json deserialize error: {err}"),
            )
        })
    }
}

/// A body is only parsed as JSON when the `Content-Type` header is present, parses as a MIME type,
/// and is either a JSON subtype or carries the `+json` suffix.
fn accepts_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok())
        .is_some_and(|mime| mime.subtype() == mime::JSON || mime.suffix() == Some(mime::JSON))
}

fn content_length(headers: &HeaderMap) -> Option<usize> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn payload_rejection(err: BytesRejection, content_length: Option<usize>) -> AppError {
    if err.status() == StatusCode::PAYLOAD_TOO_LARGE {
        match content_length {
            // the length was announced, so the body is refused before a byte of it is read and
            // the unread remainder ends the connection
            Some(length) => AppError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!(
                    "JSON payload ({length} bytes) is larger than allowed (limit: {PAYLOAD_LIMIT} bytes)."
                ),
            )
            .close_connection(),

            // no length was announced, so the body was read up to the limit before being
            // refused, and the connection is left as it was found
            None => AppError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("JSON payload has exceeded limit ({PAYLOAD_LIMIT} bytes)."),
            ),
        }
    } else {
        // short of the size limit, the only way a body fails to buffer is the client going away
        // before it finished sending one, which is the payload error reported here
        AppError::new(
            StatusCode::BAD_REQUEST,
            "Error that occur during reading payload: payload reached EOF before completing: None",
        )
    }
}

/// Whether the request announces a body that a rejection or a miss will leave unread on the wire.
///
/// Only a non-empty `Content-Length` body forces the connection closed: a chunked body can be
/// drained without knowing its length, so it does not prevent the connection from being reused.
pub fn carries_body(headers: &HeaderMap) -> bool {
    content_length(headers).is_some_and(|n| n > 0)
}

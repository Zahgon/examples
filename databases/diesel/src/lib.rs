//! Axum Diesel integration example
//!
//! Diesel v2 is not an async library, so we have to execute queries in `spawn_blocking` tasks
//! which offload blocking code (like Diesel's) to a thread-pool in order to not block the server.

#[macro_use]
extern crate diesel;

use axum::{
    Json, Router,
    body::Body,
    extract::{Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    routing::any,
};
use diesel::{prelude::*, r2d2};

pub mod actions;
pub mod extract;
pub mod models;
pub mod schema;

use crate::extract::{AppError, Json as JsonBody, PathUuid};

/// Short-hand for the database pool type to use throughout the app.
pub type DbPool = r2d2::Pool<r2d2::ConnectionManager<SqliteConnection>>;

/// Finds user by UID.
///
/// Extracts:
/// - the database pool handle from application state
/// - a user UID from the request path
async fn get_user(State(pool): State<DbPool>, user_uid: PathUuid) -> Result<Response, AppError> {
    let user_uid = user_uid.into_inner();

    // use `spawn_blocking` to offload blocking Diesel queries without blocking server thread
    let user = blocking(move || {
        // note that obtaining a connection from the pool is also potentially blocking
        let mut conn = pool.get()?;

        actions::find_user_by_uid(&mut conn, user_uid)
    })
    .await?
    // map diesel query errors to a 500 error response
    .map_err(AppError::internal_server_error)?;

    Ok(match user {
        // user was found; return 200 response with JSON formatted user object
        Some(user) => (StatusCode::OK, Json(user)).into_response(),

        // user was not found; return 404 response with error message
        None => (
            StatusCode::NOT_FOUND,
            Body::from(format!("No user found with UID: {user_uid}")),
        )
            .into_response(),
    })
}

/// Creates new user.
///
/// Extracts:
/// - the database pool handle from application state
/// - a JSON body containing new user info from the request body
async fn add_user(
    State(pool): State<DbPool>,
    JsonBody(form): JsonBody<models::NewUser>,
) -> Result<Response, AppError> {
    // use `spawn_blocking` to offload blocking Diesel queries without blocking server thread
    let user = blocking(move || {
        // note that obtaining a connection from the pool is also potentially blocking
        let mut conn = pool.get()?;

        actions::insert_new_user(&mut conn, &form.name)
    })
    .await?
    // map diesel query errors to a 500 error response
    .map_err(AppError::internal_server_error)?;

    // user was added successfully; return 201 response with new user info
    Ok((StatusCode::CREATED, Json(user)).into_response())
}

/// Builds the router with the DB pool handle attached as state; enables use of the
/// `State<DbPool>` extractor.
///
/// Each route carries the router's own fallback, so a known path reached with an unsupported
/// method is answered the same way an unknown path is.
pub fn app(pool: DbPool) -> Router {
    Router::new()
        // add route handlers
        // add route handlers
        //
        // each is built from `any(...)`, so an unsupported method — HEAD on the GET route
        // included — is answered with the same bare 404 an unknown path gets, with no `Allow`
        // header negotiated on the way out
        .route(
            "/user/:user_id",
            any(not_found).head(not_found).get(get_user),
        )
        .route("/user", any(not_found).post(add_user))
        .fallback(not_found)
        // add request logger middleware
        .layer(axum::middleware::from_fn(log_request))
        .with_state(pool)
}

/// Initialize database connection pool based on `DATABASE_URL` environment variable.
///
/// See more: <https://docs.rs/diesel/latest/diesel/r2d2/index.html>.
pub fn initialize_db_pool() -> DbPool {
    let conn_spec = std::env::var("DATABASE_URL").expect("DATABASE_URL should be set");
    let manager = r2d2::ConnectionManager::<SqliteConnection>::new(conn_spec);
    r2d2::Pool::builder()
        .build(manager)
        .expect("database URL should be valid path to SQLite DB file")
}

/// Runs a blocking closure on the blocking thread-pool, mapping a cancelled task to a 500.
async fn blocking<F, T>(f: F) -> Result<T, AppError>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f).await.map_err(|_| {
        AppError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Blocking operation was canceled",
        )
    })
}

/// Empty 404, used for unknown paths and for known paths reached with an unsupported method.
///
/// A request that announced a body is answered without that body being read, so the connection
/// ends with the response.
async fn not_found(headers: axum::http::HeaderMap) -> Response {
    let mut res = StatusCode::NOT_FOUND.into_response();

    if extract::carries_body(&headers) {
        res.headers_mut().insert(
            axum::http::header::CONNECTION,
            axum::http::HeaderValue::from_static("close"),
        );
    }

    res
}

/// Request logger, standing in for the framework-provided logging middleware.
async fn log_request(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let version = req.version();
    let res = next.run(req).await;
    log::info!("\"{method} {uri} {version:?}\" {}", res.status().as_u16());
    res
}

//! Axum Diesel integration example
//!
//! The application itself lives in the library target; this binary only starts the server.

use db_diesel::{app, initialize_db_pool};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    unsafe { dotenvor::dotenv() }.ok();
    env_logger::init_from_env(env_logger::Env::new().default_filter_or("info"));

    // initialize DB pool outside of the router so that it is shared across all requests
    let pool = initialize_db_pool();

    log::info!("starting HTTP server at http://localhost:8080");

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 8080)).await?;
    axum::serve(listener, app(pool)).await
}

//! Behavioral tests for the user routes, driven over a real HTTP connection.

use std::sync::LazyLock;

use db_diesel::{app, initialize_db_pool, models};
use diesel::{
    SqliteConnection,
    prelude::*,
    r2d2::{ConnectionManager, Pool},
};
use reqwest::{
    StatusCode,
    header::{CONNECTION, CONTENT_TYPE},
};

/// Serializes the tests that write, since they all share the one SQLite file named by
/// `DATABASE_URL` and the test harness runs them on separate threads.
static DB_WRITES: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

const TEXT_PLAIN: &str = "text/plain; charset=utf-8";
const APPLICATION_JSON: &str = "application/json";

/// Starts the application on an ephemeral port and returns its base URL.
async fn spawn_app() -> String {
    unsafe { dotenvor::dotenv() }.ok();
    env_logger::try_init_from_env(env_logger::Env::new().default_filter_or("info")).ok();

    let pool = initialize_db_pool();

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("should bind an ephemeral port");
    let addr = listener.local_addr().expect("should have a local address");

    tokio::spawn(async move {
        axum::serve(listener, app(pool)).await.unwrap();
    });

    format!("http://{addr}")
}

fn content_type(res: &reqwest::Response) -> &str {
    res.headers()
        .get(CONTENT_TYPE)
        .map(|value| value.to_str().expect("content type should be text"))
        .unwrap_or_default()
}

#[tokio::test]
async fn user_routes() {
    let _writing = DB_WRITES.lock().await;
    let base = spawn_app().await;
    let client = reqwest::Client::new();

    // send something that isn't a UUID to `get_user`
    let res = client.get(format!("{base}/user/123")).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    assert_eq!(content_type(&res), TEXT_PLAIN);
    let body = res.text().await.unwrap();
    assert!(
        body.starts_with("UUID parsing failed"),
        "unexpected body: {body:?}",
    );

    // try to find a non-existent user
    let res = client
        .get(format!("{base}/user/{}", uuid::Uuid::nil()))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    // the not-found body is sent without a content type, as it always has been
    assert_eq!(content_type(&res), "");
    let body = res.text().await.unwrap();
    assert!(
        body.starts_with("No user found"),
        "unexpected body: {body:?}"
    );

    // create new user
    let res = client
        .post(format!("{base}/user"))
        .json(&models::NewUser::new("Test user"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    assert_eq!(content_type(&res), APPLICATION_JSON);
    let created: models::User = res.json().await.unwrap();
    assert_eq!(created.name, "Test user");

    // get a user
    let res = client
        .get(format!("{base}/user/{}", created.id))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(content_type(&res), APPLICATION_JSON);
    let fetched: models::User = res.json().await.unwrap();
    assert_eq!(fetched.name, "Test user");
    assert_eq!(fetched.id, created.id);

    // delete new user from table
    use db_diesel::schema::users::dsl::*;
    let pool = initialize_db_pool();
    diesel::delete(users.filter(id.eq(created.id)))
        .execute(&mut pool.get().expect("couldn't get db connection from pool"))
        .expect("couldn't delete test user from table");
}

#[tokio::test]
async fn add_user_rejections() {
    let base = spawn_app().await;
    let client = reqwest::Client::new();

    // a JSON body that is missing a required field
    let res = client
        .post(format!("{base}/user"))
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(content_type(&res), TEXT_PLAIN);
    assert_eq!(
        res.text().await.unwrap(),
        "Json deserialize error: missing field `name` at line 1 column 2"
    );

    // a body with no content type at all
    let res = client
        .post(format!("{base}/user"))
        .body(r#"{"name":"Test user"}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(content_type(&res), TEXT_PLAIN);
    // the body was refused unread, so the connection ends with the response
    assert_eq!(res.headers().get(CONNECTION).unwrap(), "close");
    assert_eq!(res.text().await.unwrap(), "Content type error");

    // a body announced as JSON that is not parseable
    let res = client
        .post(format!("{base}/user"))
        .header(CONTENT_TYPE, APPLICATION_JSON)
        .body("{")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(content_type(&res), TEXT_PLAIN);
    assert_eq!(
        res.text().await.unwrap(),
        "Json deserialize error: EOF while parsing an object at line 1 column 1"
    );
}

#[tokio::test]
async fn unrouted_requests_are_empty_404s() {
    let base = spawn_app().await;
    let client = reqwest::Client::new();

    // an unrouted request that does carry a body ends the connection, like a rejection does
    let res = client
        .put(format!("{base}/user"))
        .json(&models::NewUser::new("Test user"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    assert_eq!(res.headers().get(CONNECTION).unwrap(), "close");
    assert_eq!(res.text().await.unwrap(), "");

    for req in [
        client.get(format!("{base}/user")),
        client.delete(format!("{base}/user/123")),
        client.post(format!("{base}/user/123")),
        client.get(format!("{base}/unknown")),
    ] {
        let res = req.send().await.unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(content_type(&res), "");
        // none of these requests carries a body, so the connection stays usable
        assert!(res.headers().get(CONNECTION).is_none());
        assert_eq!(res.text().await.unwrap(), "");
    }
}

#[tokio::test]
async fn oversized_bodies_are_rejected() {
    let _writing = DB_WRITES.lock().await;
    let base = spawn_app().await;
    let client = reqwest::Client::new();

    let body = format!(r#"{{"name":"{}"}}"#, "a".repeat(3_000_000));

    // a body whose announced length is over the limit is refused on the strength of the header
    let res = client
        .post(format!("{base}/user"))
        .header(CONTENT_TYPE, APPLICATION_JSON)
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(content_type(&res), TEXT_PLAIN);
    assert_eq!(res.headers().get(CONNECTION).unwrap(), "close");
    assert_eq!(
        res.text().await.unwrap(),
        format!(
            "JSON payload ({} bytes) is larger than allowed (limit: 2097152 bytes).",
            body.len()
        )
    );

    // a streamed body announces no length, so the limit is only hit while reading it, and the
    // refusal is worded differently
    let chunks = body
        .as_bytes()
        .chunks(64 * 1024)
        .map(|chunk| Ok::<_, std::io::Error>(chunk.to_vec()))
        .collect::<Vec<_>>();
    let res = client
        .post(format!("{base}/user"))
        .header(CONTENT_TYPE, APPLICATION_JSON)
        .body(reqwest::Body::wrap_stream(futures_util::stream::iter(
            chunks,
        )))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(content_type(&res), TEXT_PLAIN);
    assert_eq!(
        res.text().await.unwrap(),
        "JSON payload has exceeded limit (2097152 bytes)."
    );

    // a body comfortably under the limit is still accepted
    // (the local is not called `name`, to avoid colliding with the column imported below)
    let long_name = "a".repeat(1000);
    let res = client
        .post(format!("{base}/user"))
        .json(&models::NewUser::new(long_name.clone()))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let created: models::User = res.json().await.unwrap();
    assert_eq!(created.name, long_name);

    use db_diesel::schema::users::dsl::*;
    let pool = initialize_db_pool();
    diesel::delete(users.filter(id.eq(created.id)))
        .execute(&mut pool.get().expect("couldn't get db connection from pool"))
        .expect("couldn't delete test user from table");
}

#[tokio::test]
async fn database_errors_surface_as_server_errors() {
    // an empty file is a valid, empty SQLite database: connections succeed and every query
    // against the application's table fails
    let path = std::env::temp_dir().join("db-diesel-empty.sqlite");
    std::fs::File::create(&path).expect("should create an empty database file");

    let manager = ConnectionManager::<SqliteConnection>::new(path.to_string_lossy());
    let pool = Pool::builder()
        .build(manager)
        .expect("should build a pool over the empty database");

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("should bind an ephemeral port");
    let addr = listener.local_addr().expect("should have a local address");
    tokio::spawn(async move {
        axum::serve(listener, app(pool)).await.unwrap();
    });
    let base = format!("http://{addr}");
    let client = reqwest::Client::new();

    for res in [
        client
            .get(format!("{base}/user/{}", uuid::Uuid::nil()))
            .send()
            .await
            .unwrap(),
        client
            .post(format!("{base}/user"))
            .json(&models::NewUser::new("Test user"))
            .send()
            .await
            .unwrap(),
    ] {
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(content_type(&res), TEXT_PLAIN);
        assert_eq!(res.text().await.unwrap(), "no such table: users");
    }
}

#[tokio::test]
async fn truncated_bodies_are_rejected() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let base = spawn_app().await;
    let addr = base.trim_start_matches("http://").to_owned();

    // announce a body, send part of it, then close the sending half of the connection
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("should connect to the app");
    stream
        .write_all(
            b"POST /user HTTP/1.1\r\n\
              Host: localhost\r\n\
              Content-Type: application/json\r\n\
              Content-Length: 100\r\n\r\n\
              {\"na",
        )
        .await
        .expect("should write the partial request");
    stream.shutdown().await.expect("should half-close");

    let mut res = String::new();
    stream
        .read_to_string(&mut res)
        .await
        .expect("should read the response");

    assert!(
        res.starts_with("HTTP/1.1 400 Bad Request"),
        "unexpected response: {res:?}"
    );
    assert!(
        res.contains("content-type: text/plain; charset=utf-8"),
        "unexpected response: {res:?}"
    );
    assert!(
        res.ends_with(
            "Error that occur during reading payload: payload reached EOF before completing: None"
        ),
        "unexpected response: {res:?}"
    );
}

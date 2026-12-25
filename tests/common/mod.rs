//! A database for each test, so tests never touch rows they did not create.
#![allow(dead_code)] // Each test file compiles its own copy and uses a part of it.

use liner::config::Config;
use sqlx::{postgres::PgPoolOptions, ConnectOptions, Connection, PgConnection, PgPool};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use uuid::Uuid;

/// The server to test against: `REDIS_URL`, or the one `docker compose up -d` starts. Every
/// test uses keys of its own there and clears nothing.
pub fn redis_url() -> String {
    Config::from_env().redis_url
}

/// Checks that Redis holds `key`, written just now, for `days`.
pub async fn assert_redis_keeps(key: &str, days: i64) {
    let client = redis::Client::open(redis_url()).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let ttl: i64 = redis::cmd("TTL")
        .arg(key)
        .query_async(&mut conn)
        .await
        .unwrap();
    let expected = days * 24 * 60 * 60;
    assert!(
        (expected - 100..=expected).contains(&ttl),
        "{key}: {ttl} seconds"
    );
}

/// A new database on the server in `DATABASE_URL`, dropped at the end of the test.
pub struct Database {
    pub pool: PgPool,
    name: String,
}

impl Database {
    /// With every migration applied.
    pub async fn new() -> Self {
        let db = Self::empty().await;
        sqlx::migrate!().run(&db.pool).await.unwrap();
        db
    }

    /// Without tables.
    pub async fn empty() -> Self {
        let name = format!("liner_test_{}", Uuid::new_v4().simple());
        run_on_server(format!("CREATE DATABASE {name} TEMPLATE template0")).await;
        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect_with(server().database(&name))
            .await
            .unwrap();
        Self { pool, name }
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let drop_database = format!("DROP DATABASE {} WITH (FORCE)", self.name);
        // The test's runtime is busy running this, so wait on another one. Runs after a failed
        // test too.
        let dropped = std::thread::spawn(move || {
            tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(run_on_server(drop_database))
        });
        if dropped.join().is_err() {
            eprintln!("could not drop test database {}", self.name);
        }
    }
}

fn server() -> sqlx::postgres::PgConnectOptions {
    Config::from_env().database_url.parse().unwrap()
}

async fn run_on_server(sql: String) {
    let mut conn: PgConnection = server().connect().await.unwrap();
    sqlx::raw_sql(&sql).execute(&mut conn).await.unwrap();
    conn.close().await.unwrap();
}

/// Forwards connections to Redis until [`RedisProxy::stop`], to stand in for an outage.
pub struct RedisProxy {
    pub url: String,
    task: JoinHandle<()>,
}

impl RedisProxy {
    pub async fn start() -> Self {
        let target = redis_url().trim_start_matches("redis://").to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            // Dropping the set with the task closes the open connections.
            let mut open = tokio::task::JoinSet::new();
            while let Ok((mut client, _)) = listener.accept().await {
                let mut redis = TcpStream::connect(&target).await.unwrap();
                open.spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut redis).await;
                });
            }
        });
        Self { url, task }
    }

    pub async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

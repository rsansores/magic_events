//! `testkit`: what a host's tests read of the outbox, so that none of them
//! reads the crate's tables itself — whose columns are the crate's, and
//! change with its schema.
//!
//! - [`emitted`] — the events [`emit`](crate::emit) wrote and the relay has
//!   not published yet, each its stream, subject, type and JSON body, in the
//!   order they were emitted; [`take`] deletes them as it reads them, for a
//!   test that holds no relay and reads what each step emits.
//! - [`pending`], and [`drained`], which waits until nothing is: what waits
//!   to be published, parked rows not counted.
//! - [`failures`]: the passes of a stream the broker failed in a row, to
//!   wait for a relay that tries a broker taken away.
//! - [`declare`]: a stream as the leading relay declares it, without one
//!   running, so that `emit` takes its events in a test that starts no relay.
//!
//! ```no_run
//! use magic_events::testkit;
//! use std::time::Duration;
//!
//! # async fn test(pool: sqlx::PgPool) -> Result<(), magic_events::Error> {
//! // … a write that emits `order.shipped` …
//! let emitted = testkit::emitted(&pool).await?;
//! assert_eq!(emitted[0].ty, "order.shipped.v1");
//! assert_eq!(emitted[0].body["store"], 7);
//!
//! // With a relay running: everything committed was published.
//! assert!(testkit::drained(&pool, Duration::from_secs(30)).await?);
//! # Ok(())
//! # }
//! ```
//!
//! Each function takes any executor — the pool, a connection, a
//! transaction — and runs as its role, which reads (and, for [`take`] and
//! [`declare`], writes) the crate's tables.

use crate::settings::{is_key, StreamSettings};
use crate::Error;
use sqlx::{PgExecutor, PgPool};
use std::collections::BTreeMap;
use std::time::Duration;
use time::OffsetDateTime;
use uuid::Uuid;

/// How often [`drained`] reads the outbox again.
const EVERY: Duration = Duration::from_millis(50);

/// One event in the outbox, as [`emit`](crate::emit) wrote it.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Emitted {
    /// Its place in the outbox: the order it was emitted in.
    pub id: i64,
    /// The event's id, its `ce-id`.
    pub event_id: Uuid,
    /// The key of the stream it goes to: empty for the main one.
    pub stream: String,
    /// Its subject after the stream's prefix, as the event rendered it.
    pub subject: String,
    /// Its `ce-type`, with its version: `order.shipped.v1`.
    pub ty: String,
    /// The headers it is published with beside the relay's own: `ce-type`,
    /// and `ce-subject` when it has one.
    pub headers: BTreeMap<String, String>,
    /// Its body: the event's fields, as JSON.
    pub body: serde_json::Value,
    /// When it was emitted, its `ce-time`.
    pub occurred_at: OffsetDateTime,
    /// Times the broker refused it.
    pub attempts: u32,
    /// Whether the broker refused it for good, and it is set aside.
    pub parked: bool,
}

#[derive(sqlx::FromRow)]
struct Row {
    id: i64,
    event_id: Uuid,
    stream: String,
    subject: String,
    #[sqlx(rename = "type")]
    ty: String,
    headers: sqlx::types::Json<BTreeMap<String, String>>,
    body: Vec<u8>,
    occurred_at: OffsetDateTime,
    attempts: i32,
    parked: bool,
}

impl TryFrom<Row> for Emitted {
    type Error = Error;

    fn try_from(row: Row) -> Result<Self, Error> {
        let body = serde_json::from_slice(&row.body).map_err(|e| {
            Error::Misuse(format!(
                "the outbox's row {} holds a body that is no JSON — no `emit` wrote it: {e}",
                row.id
            ))
        })?;
        Ok(Emitted {
            id: row.id,
            event_id: row.event_id,
            stream: row.stream,
            subject: row.subject,
            ty: row.ty,
            headers: row.headers.0,
            body,
            occurred_at: row.occurred_at,
            attempts: u32::try_from(row.attempts).unwrap_or(0),
            parked: row.parked,
        })
    }
}

const COLUMNS: &str = "id, event_id, stream, subject, type, headers, body, occurred_at, attempts, \
                       parked_at IS NOT NULL AS parked";

/// Every event in the outbox — of every stream, parked or not — in the
/// order it was emitted: what committed and was not published yet, or what
/// a test with no relay emitted.
///
/// # Errors
///
/// [`Error::Database`] when the database fails; [`Error::Misuse`] for a row
/// whose body is no JSON, which no `emit` writes.
pub async fn emitted(conn: impl PgExecutor<'_>) -> Result<Vec<Emitted>, Error> {
    let rows: Vec<Row> = sqlx::query_as(&format!(
        "SELECT {COLUMNS} FROM magic_events.outbox ORDER BY id"
    ))
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(Emitted::try_from).collect()
}

/// [`emitted`], and deletes what it read: the next call answers only what
/// was emitted after it. For a test that runs no relay and reads, step by
/// step, what each step emitted.
///
/// # Errors
///
/// As [`emitted`]; nothing is deleted when it fails.
pub async fn take(conn: impl PgExecutor<'_>) -> Result<Vec<Emitted>, Error> {
    let rows: Vec<Row> = sqlx::query_as(&format!(
        "WITH taken AS (DELETE FROM magic_events.outbox RETURNING *) \
         SELECT {COLUMNS} FROM taken ORDER BY id"
    ))
    .fetch_all(conn)
    .await?;
    rows.into_iter().map(Emitted::try_from).collect()
}

/// The events waiting to be published, of every stream, parked ones not
/// counted: none once the relay published everything that committed.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn pending(conn: impl PgExecutor<'_>) -> Result<u64, Error> {
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM magic_events.outbox WHERE parked_at IS NULL")
            .fetch_one(conn)
            .await?;
    Ok(u64::try_from(pending).unwrap_or(0))
}

/// Waits until no event waits to be published ([`pending`] is 0), for at
/// most `within`: answers whether none does. A relay publishing what a test
/// committed takes a pass, and after a broker that came back, its backoff.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn drained(pool: &PgPool, within: Duration) -> Result<bool, Error> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        if pending(pool).await? == 0 {
            return Ok(true);
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(EVERY).await;
    }
}

/// The passes of the stream `key` (empty for the main one) the broker failed
/// in a row: 0 once one goes through, and for a stream no relay ever
/// declared.
///
/// # Errors
///
/// [`Error::Database`] when the database fails.
pub async fn failures(conn: impl PgExecutor<'_>, key: &str) -> Result<u32, Error> {
    let failures: Option<i32> =
        sqlx::query_scalar("SELECT failures FROM magic_events.relay WHERE stream = $1")
            .bind(key)
            .fetch_optional(conn)
            .await?;
    Ok(failures.map_or(0, |f| u32::try_from(f).unwrap_or(0)))
}

/// Declares the stream `key` as `stream`, as the leading relay does when it
/// takes the lock — its JetStream name, its prefix and its largest body —
/// with no relay running: [`emit`](crate::emit) takes its events from then
/// on, and they wait in the outbox, for [`emitted`] to read, until a relay
/// that declares it publishes them. A relay that starts declares its own
/// streams anew.
///
/// # Errors
///
/// [`Error::Misuse`] for a key that is no stream key (lowercase ASCII
/// letters, digits and `_`, starting with a letter, 32 bytes at most; empty
/// for the main stream); [`Error::Database`] when the database fails.
pub async fn declare(
    conn: impl PgExecutor<'_>,
    key: &str,
    stream: &StreamSettings,
) -> Result<(), Error> {
    if !key.is_empty() && !is_key(key) {
        return Err(Error::Misuse(format!(
            "`{key}` is no stream key: lowercase ASCII letters, digits and `_`, starting with a \
             letter, 32 bytes at most"
        )));
    }
    sqlx::query(
        "INSERT INTO magic_events.relay (stream, name, subject_prefix, max_body, declared) \
         VALUES ($1, $2, $3, $4, true) \
         ON CONFLICT (stream) DO UPDATE SET name = excluded.name, \
                subject_prefix = excluded.subject_prefix, \
                max_body = excluded.max_body, declared = true",
    )
    .bind(key)
    .bind(&stream.name)
    .bind(&stream.subject_prefix)
    .bind(i32::try_from(stream.max_body).unwrap_or(i32::MAX))
    .execute(conn)
    .await?;
    Ok(())
}

#[cfg(test)]
#[path = "testkit_tests.rs"]
mod tests;

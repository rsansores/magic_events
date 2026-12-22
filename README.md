# magic_events

Events that leave PostgreSQL only if the transaction that raised them
committed — and always leave if it did.

```rust
use magic_events::{emit, Event, Events, Settings};

// An event is a serde type that derives Event: its type, its version, and
// the subject it goes to, each {field} checked at compile time.
#[derive(serde::Serialize, Event)]
#[event(
    type = "order.shipped",
    version = 1,
    subject = "orders.{store}.shipped"
)]
pub struct OrderShipped {
    pub store: StoreId,
    pub ids: Vec<OrderId>,
}

// Once, in main: checks the schema and the stream, and runs the relay.
let settings = Settings::new("SHOP_EVENTS", "//shop.example.com");
let events = Events::start(pool.clone(), jetstream, settings).await?;

// Wherever you write: one more statement of the transaction.
let mut tx = pool.begin().await?;
sqlx::query("UPDATE orders SET shipped_at = now() WHERE id = ANY($1)")
    .bind(&ids)
    .execute(&mut *tx)
    .await?;
emit(&mut tx, &OrderShipped { store, ids }).await?;
tx.commit().await?; // Committed: it is published. Rolled back: it never was.

// At shutdown.
events.stop().await;
```

The message lands on `shop_events.orders.<store>.shipped` in the JetStream
stream `SHOP_EVENTS`, as a CloudEvent: `ce-type: order.shipped.v1`, a
`ce-id` of its own, and `{"store":7,"ids":[41,42]}` as its body. Any system
that cares reads it with a durable consumer of its own.

You write `emit`. You do not write the outbox table, the relay, its lock,
its retries or its deduplication.

![The shop example's events page: the outbox waits while the broker is away](https://raw.githubusercontent.com/rsansores/magic_events/main/dashboard/images/broker-away.png)

*[The shop example](examples/shop) with its broker stopped: orders keep
committing, their events wait in the outbox, and the relay says why. Start
the broker again and everything goes out, once.*

## Requirements

- **Rust** 1.88 or later, and a Tokio runtime.
- **PostgreSQL** 14 or later: the outbox is a table in your database, in a
  schema of its own (`magic_events`).
- **A NATS server with JetStream enabled** (`nats-server -js`, or a cluster
  with JetStream on): the relay publishes to a JetStream stream, which it
  creates unless you say it is yours. Tested with NATS 2.15.
- For the dashboard, Vue 3.5 or later.

## Why

Your data is in PostgreSQL, and other systems need to know when it changes.
There are three ways to tell them:

| | What goes wrong |
|---|---|
| Publish inside the transaction | The transaction holds its locks while the broker answers, and a transaction that rolls back afterwards has published what never happened. |
| Publish after commit | A crash, a deploy or a broker away between the commit and the publish loses the event, and nothing says so. |
| **A transactional outbox** (this crate) | The event is a row written in the same transaction as the data: it exists if and only if the data does. A relay publishes what committed, and deletes it once the stream acknowledged it. |

The outbox is the one that cannot lie, and it is the most work to build
well: a table, a relay that runs in one process at a time and takes over
when that process dies, fencing so a relay that lost its lock cannot write,
ordered and pipelined publishing, deduplication of what is sent twice,
backoff, and a way to set aside what the broker refuses. This crate is
that, behind one function.

## What it guarantees, exactly

Each stream — the main one, and [any other](#several-streams) — is
guaranteed this on its own:

- **No event from a rolled-back transaction.** `emit` is an `INSERT` in
  your transaction; a rollback takes it away with your data.
- **Every committed event reaches its stream, at least once.** A row leaves
  the outbox only after the stream acknowledged its message. Each message
  carries its event's id as `Nats-Msg-Id`, and the stream drops a message
  it already holds within its duplicate window (2 minutes by default). A
  duplicate is possible only past that window: the stream took a message,
  and the row was not deleted — the relay died, or the acknowledgement was
  lost with the broker going away — and the message was sent again only
  after longer than the window.
- **The events of one transaction go out in the order they were emitted**,
  within each stream. Events of *concurrent* transactions go out in the
  order of their rows' ids, which is not commit order: a transaction that commits later with a
  lower id is published late — but never lost, since rows are deleted, not
  passed by a cursor. Two things can put an event of a transaction after
  the ones emitted after it: a message the broker refuses for good, which
  is set aside while the rest go on (below); and, with more than one
  message in flight (`in_flight`, 64 by default), a message the broker
  loses in the middle of a pipeline while one after it is stored, which
  lands after it when it is sent again. `in_flight(1)` rules out the second
  at a quarter of the throughput.
- **When the broker is down, nothing is dropped.** The outbox grows, the
  relay backs off (500 ms doubling to a minute), and everything goes out
  once the broker is back. `status()` shows the outbox's depth and age, so
  you can alert on it.
- **A message the broker refuses for good holds back nothing.** Refused
  three times (too large for the stream, say), it is set aside — parked —
  with the broker's reason, and the rows behind it go on. `unpark` sends it
  again after a fix.
- **A stream the broker fails holds back no other.** Each stream has passes,
  a backoff and failures of its own: one deleted, full, or slow to answer
  waits alone, and the others publish as they would without it.

What it does **not** guarantee:

- **Exactly-once delivery** to a consumer. A consumer acknowledges what it
  handled; one that crashes before acknowledging gets the event again, with
  the same `ce-id`. Deduplicate by `ce-id` where acting twice would hurt.
- **Order across streams.** The events of one transaction that go to two
  streams are two sets of messages, each in order in its own stream.
- **Order across transactions.** Do not build a consumer on it. Thin events
  and a re-read make that safe: a consumer reads the current state, not the
  event's.
- **Delivery to a consumer that does not exist yet.** The stream keeps
  messages for its retention (7 days by default); a durable consumer created
  later starts where you tell it to.

## Where it fits, and where it does not

It fits a service that writes PostgreSQL and must tell other systems — in
any language — that something happened: an order shipped, a price changed,
a device went offline. You say what happened, in your own words; the events
are a contract of their own, not a copy of your tables.

- **Change data capture** (Debezium, logical replication) streams rows:
  every change of every column, in the database's words, with a connector to
  run beside it. This crate streams meaning — "these 40 orders shipped" — and
  runs inside your process.
- **Publishing directly** from your code is the dual write above.
- **A job queue** hands work to one worker. A stream is read by every system
  that subscribes, each at its own pace, and replayed within its retention.

It is not a stream processor and not an event store: the events are
notifications, and your tables stay the truth.

## Events

A struct with named fields is one event. An enum is one event per variant,
each with its own type, version and subject:

```rust
#[derive(serde::Serialize, serde::Deserialize, magic_events::Event)]
pub enum Catalog {
    #[event(
        type = "product.updated",
        version = 1,
        subject = "catalog.{store}.updated"
    )]
    ProductUpdated { store: StoreId, ids: Vec<i64> },
    #[event(
        type = "product.archived",
        version = 1,
        subject = "catalog.{store}.archived"
    )]
    ProductArchived { store: StoreId, ids: Vec<i64> },
    // A body that changes for its readers is a new version, a variant
    // of its own: `ce-type` says which, `product.archived.v2`.
    #[event(
        type = "product.archived",
        version = 2,
        subject = "catalog.{store}.archived"
    )]
    ProductArchivedV2 {
        store: StoreId,
        ids: Vec<i64>,
        reason: String,
    },
}
```

- **The subject** is your prefix (the stream's name in lowercase,
  `shop_events`), then the event's: tokens joined by dots, each text,
  `{field}`s or both. A field is any `Display` value. A `{field}` that is no
  field, a field that is not `Display`, a token with whitespace, `*` or `>`
  — each is a compile error; a value that renders as one is refused by
  `emit`, before anything is written.
- **Keep the body thin**: ids, not the rows' fields. A consumer reads the
  rest through your API, with its own credentials, so your API stays the one
  contract for data, and an event never carries what its reader may not see.
  One write of many rows is one event with many ids.
- **The body** is the event's JSON, as serde writes it — for an enum, the
  variant's own fields, since the variant is in `ce-type`. 64 KiB at most by
  default (`StreamSettings::max_body`).
- **A new version** is a new variant, on the same subject or another, and
  goes out while consumers may still run the build before it. A consumer
  that meets a type it does not declare yet must not drop it: `consume`
  leaves it for a later build — it comes again every minute, the events
  behind it going on — and a consumer in another language should do the
  same (leave it unacknowledged, or `nak` it with a delay). So either side
  may be upgraded first.
- `#[event(ce_subject = "{id}")]` sets the CloudEvents `subject` attribute.
- `#[event(stream = "live")]` sends it to [another stream](#several-streams)
  than the main one.

`emit` does no broker I/O: it is one `INSERT`, about 17 µs over the write
it goes with (below). Call it where you write, in the same transaction —
there is no other way to emit.

## Several streams

One outbox can feed several JetStream streams: an integration contract
other systems read, say, and the events of your own screens, which no one
else should, kept for minutes. Each stream has its own name, subject
prefix, retention, `max_body` and permissions; an event says which it goes
to, and every guarantee above holds for each one.

```rust
use magic_events::{Settings, StreamSettings};
use std::time::Duration;

// A screen's own event: kept for ten minutes, read by no one else.
#[derive(serde::Serialize, magic_events::Event)]
#[event(
    type = "order.seen",
    version = 1,
    subject = "orders.{store}.seen",
    stream = "live"
)]
pub struct OrderSeen {
    pub store: StoreId,
    pub ids: Vec<OrderId>,
}

// Once, in main: the main stream, and `live` beside it.
let settings = Settings::new("SHOP_EVENTS", "//shop.example.com").stream(
    "live",
    StreamSettings::new("SHOP_LIVE").retention(Duration::from_secs(10 * 60)),
);
```

`OrderSeen` lands on `shop_live.orders.<store>.seen` in `SHOP_LIVE`. An event
that says no `stream` goes to the main one. One relay publishes them all, in
one process at a time; each stream has its own passes, backoff and parked
rows, so a stream whose broker fails holds back no other.

The relay that leads declares its streams as it takes the lock: each one's
JetStream name, prefix and `max_body`, recorded in the database. The
streams it publishes are its own settings' — give every process the same.
`emit` takes an event of any stream a process declared as it started, and
refuses one of a stream none ever did: it would wait with nothing to
publish it. So a stream added in a deploy takes events as soon as a process
of the new settings starts; they wait until one of them leads, and the
status shows them waiting meanwhile.

`Events::start` refuses a key declared twice, two keys of one JetStream
stream, and subject prefixes one of which takes the other's subjects — and
settings that declare a stream otherwise than the leading relay does, as
another JetStream stream or under another prefix: two relays would publish
its events to two places. A stream's name and prefix change with every
relay stopped; the first to start declares them anew. A process that
started while no relay led is held to no other: should it take over with
another name or prefix for a stream, it says so in a warning, and the
stream's events go where it says from then on.

A stream the leading relay does not declare keeps its waiting events, and
takes more — nothing publishes them, nothing drops them — and the status
lists it, stuck. Declare it again to publish them, or retire it once no
process declares it: `emit` refuses its events from then on.

```rust
// The stream `live` is in no relay's settings any more: forget it,
// and drop what still waits for it.
let dropped = events.retire("live", true).await?;
```

## Setting up

The crate keeps its tables in a schema of its own, `magic_events`, in your
database:

```rust
// A host with no migrations of its own: once, at start, before anything emits.
magic_events::Events::install(&pool).await?;
```

```rust
// A host with migrations of its own: one migration per step, each written once.
for step in 1..=magic_events::SCHEMA_VERSION {
    let sql = magic_events::migration(step).expect("a step of this build");
    std::fs::write(format!("migrations/magic_events_{step}.sql"), sql).unwrap();
}
```

`Events::start` refuses a schema of another version. A release that changes
the tables adds a step, says so in the changelog, and never edits one.

Grants are yours: a role that emits needs `USAGE` on the schema, `INSERT`
on `magic_events.outbox`, `USAGE` on `magic_events.outbox_id_seq` and
`SELECT` on `magic_events.relay`; the relay's role needs `SELECT`, `UPDATE`
and `DELETE` on the outbox, `SELECT`, `INSERT` and `UPDATE` on
`magic_events.relay` and on `magic_events.published`, and `SELECT` on
`magic_events.version` — and, to retire a stream, `DELETE` on
`magic_events.relay` and `magic_events.published`.

The relay's role is the one your pool logs in as, unless
`Settings::role` names another: then the relay's session and the crate's
own transactions — start, status, unpark, retire — run as that role
(`SET ROLE`), which the login role must be allowed to set. A host whose
transactions each take a role of their own, under row security say, gives
the relay's grants to a role of the relay's, and no other role reads the
outbox. `emit` runs as your transaction does; `Events::install` as the login
role, which owns what it creates.

Every setting has a default and a setter. Those of a stream —
`subject_prefix` to `max_body` below — are on its `StreamSettings`, the
main stream's given to `Settings::new` (or only its name); the rest are the
relay's, on `Settings`:

```rust
Settings::new(
    StreamSettings::new("SHOP_EVENTS")
        .subject_prefix("shop.events") // the lowercase stream name by default
        .retention(Duration::from_secs(30 * 24 * 60 * 60)) // 7 days by default
        .replicas(3) // 1 by default
        .storage(Storage::File), // the default
    "//shop.example.com",
)
.standby(Duration::from_secs(10)) // 30 s by default
```

| Setting | Default | |
|---|---|---|
| `subject_prefix` | the stream's name, lowercase | the first tokens of every subject |
| `retention` | 7 days | the stream's `max_age` |
| `duplicate_window` | 2 min | how long the stream drops a message it holds |
| `storage`, `replicas` | file, 1 | the stream's, set when it is created |
| `manage_stream` | `true` | `false`: the stream is the operator's; it must exist and take `<prefix>.>` |
| `max_body` | 64 KiB | the largest body `emit` takes for the stream; held to the broker's `max_payload` at start |
| `idle` | 200 ms | how long a stream's passes wait when it has nothing waiting |
| `batch` | 256 | rows read per pass |
| `in_flight` | 64 | messages of a stream sent and not acknowledged yet |
| `send_timeout` | 10 s | how long a message may wait for its acknowledgement |
| `backoff` | 500 ms to 60 s | how long a stream's passes wait after one failed, doubling |
| `standby` | 30 s | how often a process that is not the relay asks for its lock; with `send_timeout` and 30 s, within every stream's `duplicate_window` |
| `role` | the login role | the role the relay and the crate's own transactions run as |

The relay runs inside your process, in a task of its own: no service to
deploy. Every process that calls `Events::start` competes for one advisory
lock; one publishes, the others stand by, and one of them takes over within
`standby` when it stops or dies. When the leader's network dies instead —
a partition, a frozen machine — PostgreSQL ends its session, and lets the
lock go, within about 30 seconds; a leader whose database stops answering
gives up within 30 seconds too, and stands by.

The relay that leads records each stream's `max_body` as it takes the
lock, and `emit` holds bodies to it: give every process the same settings.

## The messages

Each message is a CloudEvent in the [NATS protocol binding]'s *binary
content mode*: every attribute a header, the body the event's JSON.

| Header | |
|---|---|
| `ce-specversion` | `1.0` |
| `ce-id` | the event's id, a UUIDv7, made by `emit` |
| `ce-source` | `Settings::new`'s second argument |
| `ce-type` | the type and its version: `order.shipped.v1` |
| `ce-time` | when it was emitted, RFC 3339: `2027-01-15T08:00:00.123456Z` |
| `ce-datacontenttype` | `application/json` |
| `ce-subject` | with `#[event(ce_subject = …)]` |
| `Nats-Msg-Id` | the `ce-id` again: what JetStream deduplicates by |

Values are percent-encoded as the binding says (a space is `%20`). The
binding's last release, 1.0.2, predates NATS headers and knows only the
structured mode; binary mode — and `ce-datacontenttype` as a header of its
own rather than `Content-Type` — is the binding as it stands since, and what
this follows. A structured-mode reader (a body with the attributes in it)
is not served.

[NATS protocol binding]: https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/nats-protocol-binding.md

## Consuming

Each consuming system has a durable consumer of its own, filtered to what
it needs; the stream tracks how far each has read.

With the `nats` CLI:

```sh
nats consumer add SHOP_EVENTS billing --pull --deliver all --ack explicit \
  --filter 'shop_events.orders.*.placed' --defaults
nats consumer next SHOP_EVENTS billing --count 10
```

In Rust, with the `consume` feature, the events arrive decoded into your
own type, one at a time, acknowledged when your handler answers `Ok` and
delivered again after a backoff when it fails; a broker that goes away is
waited for:

```rust
consume(
    &jetstream,
    "SHOP_EVENTS",
    "billing",
    "shop_events.catalog.>",
    |delivery: Delivery<Catalog>| async move {
        // delivery.id is the ce-id: the same however often it comes.
        if let Catalog::ProductUpdated { store, ids } = delivery.event {
            println!("invoice the products {ids:?} of store {store}");
        }
        Ok(())
    },
)
.await?;
```

A durable is made the first time it is read, from the stream's first
message, and lasts until it is deleted. `consume_with` makes it otherwise
— from what is published next (`DeliverPolicy::New`), gone once nothing
has read it for a while (`inactive_threshold`) — and `prepare` makes it
before the task that reads it runs, so nothing published in between is
missed:

```rust
// Screens that hear what happens while they run, each instance a
// consumer of its own: what came before, they read as they open.
let settings = ConsumerSettings::new()
    .deliver(DeliverPolicy::New)
    .inactive_threshold(Duration::from_secs(120));
let filter = "shop_events.catalog.>";
prepare(&jetstream, "SHOP_EVENTS", &instance, filter, &settings).await?;
tokio::spawn(async move {
    consume_with(
        &jetstream,
        "SHOP_EVENTS",
        &instance,
        filter,
        &settings,
        |d: Delivery<Catalog>| async move {
            println!("refresh the screens showing event {}", d.id);
            Ok(())
        },
    )
    .await
});
```

In TypeScript, with [`@nats-io/jetstream`](https://www.npmjs.com/package/@nats-io/jetstream):

```ts
import { connect } from '@nats-io/transport-node'
import { AckPolicy, jetstream, jetstreamManager } from '@nats-io/jetstream'

const nc = await connect({ servers: 'localhost:4222' })
await (await jetstreamManager(nc)).consumers.add('SHOP_EVENTS', {
  durable_name: 'billing',
  filter_subject: 'shop_events.orders.*.placed',
  ack_policy: AckPolicy.Explicit,
})
const consumer = await jetstream(nc).consumers.get('SHOP_EVENTS', 'billing')
for await (const m of await consumer.consume()) {
  const id = m.headers?.get('ce-id') // deduplicate by it
  const type = m.headers?.get('ce-type') // 'order.placed.v1'
  const event = m.json<{ store: number; ids: number[] }>()
  // … read what you need through the API, act, then:
  m.ack()
}
```

Any language with a JetStream client does the same: read `ce-type` to know
the event, `ce-id` to deduplicate, and the body as JSON.

## Monitoring

`Events::status` answers, for one stream, what waits in the outbox and since
when, what was set aside and why, whether a relay runs, what the stream
holds per subject, how far behind each consumer is, and what was published
per day and type — and what waits for every other stream.
`Events::recent` answers the last messages, headers and bodies:

```rust
// Behind your own authorization: the operator's view, or the subjects
// this caller may see.
let status = events.status(&Filter::main()).await?;
let one_store = events
    .status(&Filter::subject("shop_events.orders.7.>"))
    .await?;
let live = events.status(&Filter::stream("live")).await?;
let last_ten = events.recent(&Filter::main(), 10).await?;
```

![The shop example's events page, with events flowing](https://raw.githubusercontent.com/rsansores/magic_events/main/dashboard/images/flowing.png)

Every read is of one stream — `Filter::main()` the main one's every subject,
`Filter::stream(key)` another's, `Filter::subject` the stream whose prefix
it is under — and takes a subject filter, so a view can be narrowed to what
one caller may see. A consumer's lag is the whole stream's, the published
counts are kept per type, and every stream's outbox is every subject's:
these are answered only for a stream's every subject — show them on an
operator's view. A broker that does not answer leaves its part
out and says why; the status is what you look at when things fail.

The answers are `serde::Serialize`, and with the `utoipa` feature each is
a `utoipa::ToSchema` too — `EventsStatus`, `EventsRecent` and the types
they hold, all named `Events…` and described — so an HTTP API serves them
as they are, in its OpenAPI document. Shown to someone who is to see that
the broker fails and not its words for why, an answer is `redacted`:

```rust
// A tenant's own view: its subjects, the failures without their words.
let theirs = events
    .status(&Filter::subject("shop_events.acme.>"))
    .await?
    .redacted();
```

The answers serialize as JSON for
[`magic_events_dashboard`](dashboard/README.md), a Vue 3 package: a
ready-made `<EventsDashboard>`, or a headless core for your own design
system. It says in one line whether events are flowing, lagging, stuck or
down, and why.

```rust
// After fixing what the broker refused: send it again with the next pass.
events.unpark(id).await?;
events.unpark_all(&Filter::main()).await?;
```

## Recipes

**Multi-tenant subjects.** Put the tenant first in the subject, and every
filter can scope by it — a consumer of one tenant, a status of one tenant:

```rust
#[derive(serde::Serialize, magic_events::Event)]
#[event(
    type = "order.placed",
    version = 1,
    subject = "{tenant}.orders.{store}.placed"
)]
pub struct OrderPlaced {
    pub tenant: TenantId,
    pub store: StoreId,
    pub ids: Vec<OrderId>,
}
```

A consumer of every tenant filters `shop_events.*.orders.>`; one tenant's
view is `Filter::subject("shop_events.acme.>")`; NATS permissions can give
each consuming system only the subjects it may read.

**An event with no write.** Record the fact first. "A store went offline"
is not a moment anyone writes; make it one — a periodic update — and emit
in its transaction:

```rust
// Every minute: the fact first, then its event, in one transaction.
let mut tx = pool.begin().await?;
let ids: Vec<i64> = sqlx::query_scalar(
    "UPDATE stores SET offline_at = now() \
      WHERE offline_at IS NULL AND last_seen_at < now() - interval '5 minutes' \
      RETURNING id",
)
.fetch_all(&mut *tx)
.await?;
if !ids.is_empty() {
    magic_events::emit(&mut tx, &StoresOffline { ids }).await?;
}
tx.commit().await?;
```

**In your tests.** With the `testkit` feature, a test reads what it
emitted, waits for the relay to publish it, or sees the relay fail, through
the crate rather than its tables — whose columns are the crate's to change:

```rust
// What the write emitted, in order, each body as JSON.
let emitted = testkit::emitted(&pool).await?;
assert_eq!(emitted[0].ty, "order.placed.v1");
assert_eq!(emitted[0].body["store"], 7);

// With a relay running: everything committed was published.
assert!(testkit::drained(&pool, Duration::from_secs(30)).await?);
```

`testkit::take` reads and deletes, for a test that reads step by step what
each step emitted; `testkit::failures` counts a stream's failed passes;
`testkit::declare` declares a stream as a leading relay does, so that a test
that starts no relay can emit its events.

**Under a pooler.** `emit` is a statement of your transaction: any pooler
mode serves it. The relay holds a session-level advisory lock on one
connection for as long as it runs, so the pool you give `Events::start`
must reach the database directly, or through a pooler in session mode.
`Events::start` refuses a pooler in transaction mode, naming it: there the
relay's transactions would run where its lock is not. (The lock it took to
find out may stay on the pooler's server connection until the pooler
recycles it — one more reason to give the relay a direct connection.) The
relay's connection is its own, opened with the pool's options: one more than
the pool's `max_connections`, without its `after_connect` — what a session
needs set, set it with the connect options, or the role with
`Settings::role`.

## Performance

On a 13th-gen Intel i9-13900 (32 threads), PostgreSQL 18 and NATS 2.15 on
the same machine, 2026-10-21:

- `emit` costs about **17 µs** over the write it goes with (a one-row
  `INSERT` alone: about 10 µs), apart from the commit, whose wait for the
  disk is the same either way and much longer.
- The relay publishes about **6,000 events a second** with one message in
  flight, **16,000** with 16, and **26,000** with 64 (the default), to a
  stream on file, in batches of 256.

`cargo test -p magic_events --release bench_ -- --ignored --nocapture --test-threads 1`
measures them on yours.

## Learn more

- **[How it works](HOW_IT_WORKS.md)** — the schema, the relay's loop, the
  lock and its fencing, and every failure and what happens.
- **[The shop example](examples/shop)** — a shop that writes, a relay, and
  two consumers, with `docker compose`.
- **[The dashboard](dashboard/README.md)** — `magic_events_dashboard`.

## FAQ

**Why poll the outbox rather than `LISTEN`/`NOTIFY`?** An indexed read of an
empty table every 200 ms costs next to nothing, and `NOTIFY` takes a
database-wide lock at commit, which serializes the commits of every
transaction that notifies — every writer that emits. A wake-up on `NOTIFY`
may become a setting if latency under 200 ms is ever needed.

**Can I emit outside a transaction?** `emit` takes a connection: on one
outside a transaction, its `INSERT` commits on its own. That is an event
with no fact behind it — record the fact, and emit with it.

## Status

`0.2`. The API may change before `1.0`. PostgreSQL 14 or later,
[sqlx] 0.8, [async-nats] 0.50, [time] 0.3, Rust 1.88 or later.

[sqlx]: https://crates.io/crates/sqlx
[async-nats]: https://crates.io/crates/async-nats
[time]: https://crates.io/crates/time

## License

Licensed under either of [Apache License, Version 2.0](https://github.com/rsansores/magic_events/blob/main/LICENSE-APACHE) or
[MIT license](https://github.com/rsansores/magic_events/blob/main/LICENSE-MIT) at your option.

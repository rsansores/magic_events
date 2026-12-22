//! The test kit as a host's tests use it: the events emitted, read and
//! taken; what waits, and waiting for none to; the relay's failures; and a
//! stream declared with no relay.

use super::*;
use crate::tests::{emit_each, idle, seen, shipped, Broker, Faulty, Mode};
use crate::{emit, Events};
use serde_json::json;
use std::sync::Arc;

#[sqlx::test(migrations = false)]
async fn every_event_emitted_is_read_in_its_order_and_taken_once(pool: PgPool) {
    Events::install(&pool).await.unwrap();
    declare(&pool, "live", &StreamSettings::new("SHOP_LIVE"))
        .await
        .unwrap();
    assert!(emitted(&pool).await.unwrap().is_empty());
    emit_each(&pool, &[shipped("north", 1)]).await;
    emit_each(&pool, &[seen("south", 2)]).await;

    let read = emitted(&pool).await.unwrap();
    assert_eq!(
        read.iter()
            .map(|e| (
                e.stream.as_str(),
                e.subject.as_str(),
                e.ty.as_str(),
                &e.body
            ))
            .collect::<Vec<_>>(),
        [
            (
                "",
                "orders.north.shipped",
                "order.shipped.v1",
                &json!({ "store": "north", "n": 1 })
            ),
            (
                "live",
                "orders.south.seen",
                "order.seen.v1",
                &json!({ "store": "south", "n": 2 })
            ),
        ]
    );
    assert!(read[0].id < read[1].id, "in the order emitted");
    assert_eq!(read[0].headers["ce-type"], "order.shipped.v1");
    assert_eq!((read[0].attempts, read[0].parked), (0, false));
    assert_ne!(read[0].event_id, read[1].event_id);
    assert_eq!(emitted(&pool).await.unwrap(), read, "reading takes nothing");
    assert_eq!(pending(&pool).await.unwrap(), 2);

    let mut tx = pool.begin().await.unwrap();
    assert_eq!(take(&mut *tx).await.unwrap(), read);
    emit(&mut tx, &shipped("east", 3)).await.unwrap();
    tx.commit().await.unwrap();
    let after = take(&pool).await.unwrap();
    assert_eq!(after.len(), 1, "only what was emitted after: {after:?}");
    assert_eq!(after[0].body, json!({ "store": "east", "n": 3 }));
    assert!(take(&pool).await.unwrap().is_empty());
    assert_eq!(pending(&pool).await.unwrap(), 0);
}

#[sqlx::test(migrations = false)]
async fn a_stream_declared_with_no_relay_takes_its_events(pool: PgPool) {
    Events::install(&pool).await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    match emit(&mut conn, &seen("north", 1)).await {
        Err(Error::Misuse(why)) => assert!(why.contains("no relay declares"), "{why}"),
        other => panic!("{other:?}"),
    }
    let live = StreamSettings::new("SHOP_LIVE")
        .subject_prefix("shop.live")
        .max_body(64);
    declare(&mut *conn, "live", &live).await.unwrap();
    declare(&mut *conn, "live", &live).await.unwrap();
    emit(&mut conn, &seen("north", 1)).await.unwrap();
    match emit(&mut conn, &seen(&"x".repeat(64), 2)).await {
        Err(Error::Invalid(why)) => assert!(why.contains("64 at most"), "{why}"),
        other => panic!("its largest body is the one declared: {other:?}"),
    }
    let row: (String, String, bool) = sqlx::query_as(
        "SELECT name, subject_prefix, declared FROM magic_events.relay WHERE stream = 'live'",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(row, ("SHOP_LIVE".to_owned(), "shop.live".to_owned(), true));
    assert_eq!(emitted(&mut *conn).await.unwrap().len(), 1);

    for key in ["Live", "1live", "a-b", &"x".repeat(33)] {
        match declare(&mut *conn, key, &live).await {
            Err(Error::Misuse(why)) => assert!(why.contains("is no stream key"), "{why}"),
            other => panic!("{key:?}: {other:?}"),
        }
    }
    for (bad, why) in [
        (StreamSettings::new("BAD.NAME"), "is no stream name"),
        (
            StreamSettings::new("SHOP_LIVE").subject_prefix("a.*"),
            "is no subject prefix",
        ),
        (
            StreamSettings::new("SHOP_LIVE").max_body(0),
            "`max_body` is zero",
        ),
    ] {
        match declare(&mut *conn, "live", &bad).await {
            Err(Error::Misuse(e)) => assert!(e.contains(why) && e.contains("`live`"), "{e}"),
            other => panic!("{why}: {other:?}"),
        }
    }
    // The main stream's refusal leads as `Settings::check`'s does: with nothing.
    match declare(&mut *conn, "", &StreamSettings::new("BAD.NAME")).await {
        Err(Error::Misuse(e)) => assert!(e.starts_with("`BAD.NAME` is no stream name"), "{e}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        emitted(&mut *conn).await.unwrap().len(),
        1,
        "nothing refused was written"
    );
    declare(&mut *conn, "", &StreamSettings::new("SHOP_EVENTS"))
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
async fn drained_waits_for_the_relay_and_answers_whether_it_published(pool: PgPool) {
    let broker = Broker::new().await;
    let faulty = Faulty::new(broker.jetstream.clone());
    let events = idle(&pool, &broker, Arc::new(faulty.clone())).await;
    assert!(
        drained(&pool, Duration::ZERO).await.unwrap(),
        "nothing waits"
    );
    emit_each(&pool, &[shipped("north", 1), shipped("poison", 2)]).await;
    assert!(
        !drained(&pool, Duration::from_millis(120)).await.unwrap(),
        "no pass ran"
    );

    // The poisoned one is refused three times and set aside: it waits no
    // more, and is still in the outbox.
    let passes = async {
        for _ in 0..3 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            events.pass_now().await.unwrap();
        }
    };
    let (published, ()) = tokio::join!(drained(&pool, Duration::from_secs(10)), passes);
    assert!(published.unwrap());
    let left = emitted(&pool).await.unwrap();
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(
        (left[0].subject.as_str(), left[0].attempts, left[0].parked),
        ("orders.poison.shipped", 3, true)
    );
    assert_eq!(pending(&pool).await.unwrap(), 0);

    assert_eq!(
        failures(&pool, "").await.unwrap(),
        0,
        "a refusal is the row's"
    );
    faulty.set(Mode::Down);
    emit_each(&pool, &[shipped("north", 3)]).await;
    assert!(events.pass_now().await.is_err());
    assert!(events.pass_now().await.is_err());
    assert_eq!(failures(&pool, "").await.unwrap(), 2);
    assert_eq!(
        failures(&pool, "never").await.unwrap(),
        0,
        "a stream with no row"
    );
    faulty.set(Mode::Up);
    events.pass_now().await.unwrap();
    assert_eq!(failures(&pool, "").await.unwrap(), 0);
    assert!(drained(&pool, Duration::ZERO).await.unwrap());
    broker.done().await;
}

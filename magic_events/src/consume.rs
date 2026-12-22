//! `consume`: a Rust consumer of the stream, for a system that reads the
//! events, and for a host's tests. A consumer in any other language reads
//! the stream as plain JetStream: the README shows how.

use crate::{Error, Event};
use async_nats::jetstream::consumer::{pull, AckPolicy, DeliverPolicy, PullConsumer};
use async_nats::jetstream::{AckKind, Context};
use futures_util::StreamExt;
use serde::de::{self, DeserializeOwned, IntoDeserializer};
use std::future::Future;
use std::time::Duration;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// One event as the stream delivered it.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Delivery<E> {
    /// The event's id, its `ce-id`: the same however often it is delivered,
    /// so a handler that must not act twice records it.
    pub id: String,
    /// The event.
    pub event: E,
    /// The subject it was published on.
    pub subject: String,
    /// When it was emitted, its `ce-time`.
    pub time: Option<OffsetDateTime>,
    /// How many times it was delivered before this one.
    pub redelivered: u64,
}

/// What a handler answers: `Ok` acknowledges the event, an error has it
/// delivered again after a backoff.
pub type Handled = Result<(), Box<dyn std::error::Error + Send + Sync>>;

/// The first wait before an event a handler failed on is delivered again;
/// it doubles with each delivery, up to [`LONGEST_WAIT`].
const FIRST_WAIT: Duration = Duration::from_secs(1);

/// The longest wait before an event a handler failed on is delivered again.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// How long an event of a type this build does not declare waits before it
/// comes again (a second in the crate's own tests).
const UNKNOWN_WAIT: Duration = if cfg!(test) {
    Duration::from_secs(1)
} else {
    LONGEST_WAIT
};

/// How long the broker waits for an acknowledgement before it delivers an
/// event again: a handler still at work says so every [`PROGRESS_EVERY`].
const ACK_WAIT: Duration = Duration::from_secs(30);

/// How often a handler still at work tells the broker it is.
const PROGRESS_EVERY: Duration = Duration::from_secs(10);

/// How [`consume_with`] and [`prepare`] make the durable consumer when it is
/// not there: where in the stream it starts, and how long it outlives its
/// readers. A durable there already is taken as it is — where it stopped,
/// and for as long as it was made to last.
///
/// ```
/// use magic_events::consume::ConsumerSettings;
/// use async_nats::jetstream::consumer::DeliverPolicy;
/// use std::time::Duration;
///
/// // What is published from now on, by a consumer that goes away once
/// // nothing has read it for two minutes.
/// let settings = ConsumerSettings::new()
///     .deliver(DeliverPolicy::New)
///     .inactive_threshold(Duration::from_secs(120));
/// ```
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ConsumerSettings {
    deliver: DeliverPolicy,
    inactive_threshold: Duration,
}

impl ConsumerSettings {
    /// A consumer that starts with the first message the stream holds
    /// ([`DeliverPolicy::All`]) and lasts until it is deleted: what
    /// [`consume`] makes.
    #[must_use]
    pub fn new() -> Self {
        ConsumerSettings::default()
    }

    /// Where in the stream a consumer made now starts: [`DeliverPolicy::All`]
    /// by default, every message the stream holds; [`DeliverPolicy::New`]
    /// for what is published from the moment it is made, say, by a reader
    /// that already holds what came before.
    #[must_use]
    pub fn deliver(mut self, deliver: DeliverPolicy) -> Self {
        self.deliver = deliver;
        self
    }

    /// How long the broker keeps a consumer nothing reads before it deletes
    /// it: zero, the default, keeps it until it is deleted. For a reader of
    /// its own name each time it starts — a test, a process that hears what
    /// happens while it runs — that would leave one behind for good.
    #[must_use]
    pub fn inactive_threshold(mut self, threshold: Duration) -> Self {
        self.inactive_threshold = threshold;
        self
    }
}

/// Reads the events of `stream` under `filter` through the durable consumer
/// `durable` — created if it is not there, resumed where it stopped if it is
/// — and hands each to `handler`, one at a time, in the stream's order:
/// acknowledged once the handler answers `Ok`, delivered again after a
/// backoff when it fails (1 s, doubling, up to a minute). While a handler
/// works, the broker is told so every 10 seconds, so a slow handler is not
/// taken for a dead one. A broker that goes away is waited for. Runs until
/// the broker ends the consumer (deleted, say); spawn it, and abort
/// it to stop: an event its handler had not answered is delivered again.
///
/// Delivery is at least once: an event can come twice — a handler that
/// failed, a consumer stopped before its acknowledgement — and always with
/// the same `id`, which a handler that must not act twice records. An event
/// a handler failed on is delivered again after the backoff, so the events
/// behind it go first: order holds only while handlers succeed.
///
/// An event of a type `E` does not declare is logged and delivered again
/// every minute, the events behind it going on, until a build that declares
/// it reads it: a producer may emit a new type, or a new version, before
/// its consumers are upgraded, and nothing is lost meanwhile. Its filter
/// should take only what `E` declares, or will declare. An event of a type
/// `E` declares, whose body does not decode as that type, is logged and
/// terminated: it is never delivered to this consumer again.
///
/// ```no_run
/// use magic_events::consume::{consume, Delivery};
///
/// #[derive(serde::Serialize, serde::Deserialize, magic_events::Event)]
/// enum Orders {
///     #[event(type = "order.placed", version = 1, subject = "orders.{store}.placed")]
///     Placed { store: u32, ids: Vec<u64> },
/// }
///
/// # async fn billing(jetstream: async_nats::jetstream::Context) -> Result<(), magic_events::Error> {
/// consume(&jetstream, "SHOP_EVENTS", "billing", "shop_events.orders.>", |d: Delivery<Orders>| async move {
///     let Orders::Placed { store, ids } = d.event;
///     println!("invoice {ids:?} of store {store}, once: event {}", d.id);
///     Ok(())
/// })
/// .await
/// # }
/// ```
///
/// # Errors
///
/// [`Error::Misuse`] when a durable of that name exists and reads another
/// filter, or acknowledges otherwise: it is someone else's, or this one's
/// filter changed — delete it, or take another name, rather than read what
/// `E` does not declare and set it aside for good. [`Error::Broker`] when
/// the stream cannot be read or the consumer cannot be made as it starts,
/// or the broker ends the consumer while it runs.
pub async fn consume<E, H, F>(
    jetstream: &Context,
    stream: &str,
    durable: &str,
    filter: &str,
    handler: H,
) -> Result<(), Error>
where
    E: Event + DeserializeOwned,
    H: FnMut(Delivery<E>) -> F,
    F: Future<Output = Handled>,
{
    consume_with(
        jetstream,
        stream,
        durable,
        filter,
        &ConsumerSettings::new(),
        handler,
    )
    .await
}

/// [`consume`], with the durable consumer — when it is not there — made as
/// `settings` say: where in the stream it starts, and how long it outlives
/// its readers.
///
/// ```no_run
/// use magic_events::consume::{consume_with, ConsumerSettings, Delivery};
/// use async_nats::jetstream::consumer::DeliverPolicy;
///
/// #[derive(serde::Serialize, serde::Deserialize, magic_events::Event)]
/// #[event(type = "order.placed", version = 1, subject = "orders.{store}.placed")]
/// struct Placed { store: u32, ids: Vec<u64> }
///
/// # async fn screens(jetstream: async_nats::jetstream::Context) -> Result<(), magic_events::Error> {
/// // The screens hear what is placed from now on: what came before, they
/// // read as they open.
/// let settings = ConsumerSettings::new().deliver(DeliverPolicy::New);
/// consume_with(&jetstream, "SHOP_EVENTS", "screens", "shop_events.orders.>", &settings, |d: Delivery<Placed>| async move {
///     println!("store {} placed {:?}", d.event.store, d.event.ids);
///     Ok(())
/// })
/// .await
/// # }
/// ```
///
/// # Errors
///
/// As [`consume`].
pub async fn consume_with<E, H, F>(
    jetstream: &Context,
    stream: &str,
    durable: &str,
    filter: &str,
    settings: &ConsumerSettings,
    mut handler: H,
) -> Result<(), Error>
where
    E: Event + DeserializeOwned,
    H: FnMut(Delivery<E>) -> F,
    F: Future<Output = Handled>,
{
    let broker = |what: &str, e: &dyn std::fmt::Display| broker(stream, durable, what, e);
    let consumer = durable_consumer(jetstream, stream, durable, filter, settings).await?;
    // One at a time: a message waiting in a batch would count against its
    // acknowledgement's wait while the ones before it are handled.
    let mut messages = consumer
        .stream()
        .max_messages_per_batch(1)
        .messages()
        .await
        .map_err(|e| broker("its messages could not be read", &e))?;
    while let Some(message) = messages.next().await {
        let message = match message {
            Ok(message) => message,
            // The broker away, or slow: the client reconnects and the
            // stream goes on, so the consumer waits with it.
            Err(e) => {
                tracing::warn!(%durable, "events: the consumer's broker failed, and is waited for: {e}");
                continue;
            }
        };
        let redelivered = message
            .info()
            .map(|i| u64::try_from(i.delivered.saturating_sub(1)).unwrap_or(0))
            .unwrap_or(0);
        let header = |name: &str| {
            message
                .headers
                .as_ref()
                .and_then(|h| h.get(name))
                .map(|v| decoded(v.as_str()))
        };
        let (id, ty) = (header("ce-id").unwrap_or_default(), header("ce-type"));
        let event = match ty.as_deref().map(|ty| decode::<E>(ty, &message.payload)) {
            Some(Ok(event)) => event,
            // A type this build does not declare — one a producer started
            // emitting before this consumer was upgraded, say — waits for a
            // build that does: it comes again every minute, and the events
            // behind it go on.
            Some(Err(Unread::Unknown(why))) => {
                tracing::error!(%id, subject = %message.subject, "events: an event of a type this consumer does not declare — it comes again until a build that declares it reads it: {why}");
                answer(&message, AckKind::Nak(Some(UNKNOWN_WAIT)), durable).await;
                continue;
            }
            // A type it declares, with a body that does not decode as that
            // type: no build of this consumer reads it, ever.
            Some(Err(Unread::Malformed(why))) => {
                tracing::error!(%id, subject = %message.subject, "events: an event whose body does not decode as its type — terminated: {why}");
                answer(&message, AckKind::Term, durable).await;
                continue;
            }
            None => {
                tracing::error!(subject = %message.subject, "events: a message with no `ce-type` — terminated");
                answer(&message, AckKind::Term, durable).await;
                continue;
            }
        };
        let delivery = Delivery {
            id,
            event,
            subject: message.subject.to_string(),
            time: header("ce-time").and_then(|t| OffsetDateTime::parse(&t, &Rfc3339).ok()),
            redelivered,
        };
        let handled = handler(delivery);
        tokio::pin!(handled);
        let mut progress =
            tokio::time::interval_at(tokio::time::Instant::now() + PROGRESS_EVERY, PROGRESS_EVERY);
        let handled = loop {
            tokio::select! {
                handled = &mut handled => break handled,
                _ = progress.tick() => {
                    // Still at work: the broker waits another `ACK_WAIT`.
                    let _ = message.ack_with(AckKind::Progress).await;
                }
            }
        };
        match handled {
            Ok(()) => answer(&message, AckKind::Ack, durable).await,
            Err(e) => {
                let wait = FIRST_WAIT
                    .saturating_mul(1 << redelivered.min(16))
                    .min(LONGEST_WAIT);
                tracing::warn!(subject = %message.subject, redelivered, "events: a handler failed — delivered again in {wait:?}: {e}");
                answer(&message, AckKind::Nak(Some(wait)), durable).await;
            }
        }
    }
    Err(broker("the broker ended its messages", &"no more"))
}

/// Makes the durable consumer `durable` of `stream` under `filter` now, as
/// `settings` say, if it is not there — and checks it reads `filter`, as
/// [`consume`] does, if it is — so that what is published from here on is
/// kept for it, before a task that runs [`consume_with`] has started. That
/// task, given the same name, reads it where it stands.
///
/// ```no_run
/// use magic_events::consume::{prepare, ConsumerSettings};
/// use async_nats::jetstream::consumer::DeliverPolicy;
/// use std::time::Duration;
///
/// # async fn test(jetstream: async_nats::jetstream::Context) -> Result<(), magic_events::Error> {
/// // A test's own consumer, gone two minutes after the test is.
/// let settings = ConsumerSettings::new()
///     .deliver(DeliverPolicy::New)
///     .inactive_threshold(Duration::from_secs(120));
/// prepare(&jetstream, "SHOP_EVENTS", "test-41", "shop_events.orders.>", &settings).await?;
/// // … the writes whose events the test waits for, then `consume_with` …
/// # Ok(())
/// # }
/// ```
///
/// # Errors
///
/// As [`consume`] as it starts: [`Error::Misuse`] for a durable of that
/// name that reads another filter, or acknowledges otherwise;
/// [`Error::Broker`] when the stream cannot be read or the consumer cannot
/// be made.
pub async fn prepare(
    jetstream: &Context,
    stream: &str,
    durable: &str,
    filter: &str,
    settings: &ConsumerSettings,
) -> Result<(), Error> {
    durable_consumer(jetstream, stream, durable, filter, settings).await?;
    Ok(())
}

/// The broker's failure `e` at `what`, of the consumer `durable` of `stream`.
fn broker(stream: &str, durable: &str, what: &str, e: &dyn std::fmt::Display) -> Error {
    Error::Broker {
        reason: format!("the consumer `{durable}` of `{stream}`: {what}: {e}"),
        transient: true,
    }
}

/// The durable consumer `durable` of `stream`, made as `settings` say if it
/// is not there, and refused if it is and reads something else.
async fn durable_consumer(
    jetstream: &Context,
    stream: &str,
    durable: &str,
    filter: &str,
    settings: &ConsumerSettings,
) -> Result<PullConsumer, Error> {
    let broker = |what: &str, e: &dyn std::fmt::Display| broker(stream, durable, what, e);
    let mut consumer = jetstream
        .get_stream(stream)
        .await
        .map_err(|e| broker("the stream could not be read", &e))?
        .get_or_create_consumer(
            durable,
            pull::Config {
                durable_name: Some(durable.to_owned()),
                filter_subject: filter.to_owned(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: ACK_WAIT,
                deliver_policy: settings.deliver,
                inactive_threshold: settings.inactive_threshold,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| broker("it could not be made", &e))?;
    // A durable that was there already is taken as it is: one that reads
    // something else would have every event it holds terminated as one `E`
    // cannot read.
    let found = &consumer
        .info()
        .await
        .map_err(|e| broker("it could not be read", &e))?
        .config;
    let filters: Vec<&str> = std::iter::once(found.filter_subject.as_str())
        .filter(|f| !f.is_empty())
        .chain(found.filter_subjects.iter().map(String::as_str))
        .collect();
    if filters != [filter] || found.ack_policy != AckPolicy::Explicit {
        return Err(Error::Misuse(format!(
            "the consumer `{durable}` of `{stream}` reads {filters:?} acknowledging {:?}, not \
             `{filter}` acknowledging each: it is another's, or its filter changed — delete it \
             (`nats consumer rm {stream} {durable}`) or take another name",
            found.ack_policy
        )));
    }
    Ok(consumer)
}

/// Tells the broker what became of `message`. An answer lost on its way —
/// the broker away — is no error: the broker delivers the message again,
/// and the handler meets its id again.
async fn answer(message: &async_nats::jetstream::Message, kind: AckKind, durable: &str) {
    if let Err(e) = message.ack_with(kind).await {
        tracing::warn!(%durable, "events: an answer to the broker was lost — the event comes again: {e}");
    }
}

/// A header value as the binding writes it, percent-decoded: as it was, when
/// it does not decode.
fn decoded(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push(u8::try_from(h * 16 + l).unwrap_or(b'?'));
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| value.to_owned())
}

/// Why an event was not read.
#[derive(Debug)]
pub(crate) enum Unread {
    /// Its type is none `E` declares.
    Unknown(String),
    /// Its type is `E`'s, and its body does not decode as that type.
    Malformed(String),
}

/// The event of type `ce_type` (as `order.shipped.v1`) whose body is `body`.
pub(crate) fn decode<E: Event + DeserializeOwned>(ce_type: &str, body: &[u8]) -> Result<E, Unread> {
    let index = E::__TYPES
        .iter()
        .position(|(ty, version)| ce_type == format!("{ty}.v{version}"))
        .ok_or_else(|| Unread::Unknown(format!("`{ce_type}` is no type this consumer declares")))?;
    let decoded = if E::__ENUM {
        E::deserialize(Variant {
            index: u32::try_from(index).unwrap_or(u32::MAX),
            body,
        })
    } else {
        serde_json::from_slice(body)
    };
    decoded.map_err(|e| Unread::Malformed(format!("its body does not decode as `{ce_type}`: {e}")))
}

/// One variant of an event enum, by its index, and its body: what serde's
/// derived `Deserialize` reads as that variant, whatever its name is
/// renamed to.
struct Variant<'a> {
    index: u32,
    body: &'a [u8],
}

impl<'de> de::Deserializer<'de> for Variant<'de> {
    type Error = serde_json::Error;

    fn deserialize_any<V: de::Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
        Err(de::Error::custom(
            "an event enum is read as serde's default, externally tagged",
        ))
    }

    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_enum(self)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct identifier ignored_any
    }
}

impl<'de> de::EnumAccess<'de> for Variant<'de> {
    type Error = serde_json::Error;
    type Variant = Body<'de>;

    fn variant_seed<V: de::DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Body<'de>), Self::Error> {
        let index: de::value::U32Deserializer<serde_json::Error> = self.index.into_deserializer();
        Ok((seed.deserialize(index)?, Body(self.body)))
    }
}

/// A variant's body: its fields, or the value it wraps.
struct Body<'a>(&'a [u8]);

impl<'de> de::VariantAccess<'de> for Body<'de> {
    type Error = serde_json::Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Err(de::Error::custom("an event is never a unit variant"))
    }

    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, Self::Error> {
        let mut json = serde_json::Deserializer::from_slice(self.0);
        let value = seed.deserialize(&mut json)?;
        json.end()?;
        Ok(value)
    }

    fn tuple_variant<V: de::Visitor<'de>>(self, _: usize, _: V) -> Result<V::Value, Self::Error> {
        Err(de::Error::custom("an event is never a tuple variant"))
    }

    fn struct_variant<V: de::Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        let mut json = serde_json::Deserializer::from_slice(self.0);
        let value = de::Deserializer::deserialize_struct(&mut json, "", fields, visitor)?;
        json.end()?;
        Ok(value)
    }
}

#[cfg(test)]
#[path = "consume_tests.rs"]
mod tests;

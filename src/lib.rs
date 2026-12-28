#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        reason = "a Party's bytes are read checked; a test indexes what it built"
    )
)]

//! Streams that arrive as AMQP messages. One basic.publish or basic.deliver
//! is one Stream, the exchange and routing key kept beside it.
//!
//! AMQP 0-9-1 is the enterprise broker's protocol — `RabbitMQ` and its kin,
//! on port 5672: exchanges route by key to queues, consumers acknowledge. A
//! Receive Location connects, declares its queue and consumes it,
//! acknowledging each delivery after the runtime's receive cycle —
//! `basic.ack` when accepted, `basic.reject` without requeue when refused,
//! with requeue when the cycle failed ([`acknowledging`]); a Send Location
//! connects and publishes to an exchange under a routing key. [`Session`]
//! is one client's worth of broker on one channel, the far end a test
//! stands up (ADR-0051); no Location accepts clients through it.
//!
//! What is here is the handshake with PLAIN, one channel, durable queues,
//! publish with a content header, consume and acknowledge — the one AMQP
//! 0-9-1 in the estate: `wire` is the frame and its value encodings,
//! `method` the methods, `content` the header and body frames, `client`
//! and `session` the two ends, [`publisher`] the connection a send
//! publishes on, and [`presenting`] who a Location logs in as, the
//! password the secret it names holds, read as it connects. Publisher
//! confirms are `confirm`'s. The connection is in TLS where the Location asks
//! (`transport::connected`). Transactions and AMQP 1.0 — a different protocol
//! under the same name — are the next layers.
//!
//! The `rabbitmq` technology is an [`AmqpTransport`] in its own idiom, not
//! a second transport (since 2026-12-10): its queue published to through
//! the default exchange under the queue's own name, declared durable
//! before a connection's first publish to it ([`publisher::Declaring`]),
//! its own target,
//! origin URIs and words around [`AmqpTransport::publish_to`],
//! [`AmqpTransport::received`] and [`AmqpTransport::taken`].
//!
//! The origin URI carries what the frame knew:
//! `amqp://broker/exchange/routing.key?delivery-tag=1`.
//!
//! The event capability rides this transport (ADR-0065 clause 3):
//! [`event_wire`] publishes a `WireEvent` confirmed — the content
//! type in the basic properties, the `cloudEvents_` attributes in the
//! headers field table, 0-9-1's equivalent of the 1.0 binding's
//! application-properties — and reads one back off a delivery.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`] and [`presenting`]'s `user` and `virtual_host`, which
//! `rabbitmq` declares too.

#[cfg(feature = "default")]
pub mod acknowledging;
#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "default")]
mod configured;
#[cfg(feature = "default")]
pub mod confirm;
#[cfg(feature = "default")]
pub mod content;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod event_wire;
#[cfg(feature = "default")]
mod loopback;
#[cfg(feature = "default")]
pub mod method;
#[cfg(feature = "default")]
mod opening;
#[cfg(feature = "declaration")]
pub mod presenting;
#[cfg(feature = "default")]
pub mod publisher;
#[cfg(feature = "default")]
pub mod session;
#[cfg(feature = "default")]
pub mod wire;

#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use acknowledging::acknowledging;
#[cfg(feature = "default")]
pub use client::{Client, Credentials, Delivery};
#[cfg(feature = "default")]
use content::DeliveryMode;
#[cfg(feature = "default")]
use context::property::AMQP_USER_ID;
#[cfg(feature = "default")]
pub use method::Method;
#[cfg(feature = "default")]
use net::Target;
#[cfg(feature = "default")]
pub use presenting::Presenting;
#[cfg(feature = "default")]
use publisher::{Declaring, Publisher};
#[cfg(feature = "default")]
pub use session::{Event, Publish, Queues, Session};
#[cfg(feature = "default")]
use transport::configured::client_tls;
#[cfg(feature = "default")]
use transport::connected::ClientSettings;
#[cfg(feature = "default")]
use transport::destination;
#[cfg(feature = "default")]
use transport::error::Result;
#[cfg(feature = "default")]
use transport::{Arrived, Configured, Directions, Headers, Login, Pool, Transport};
#[cfg(feature = "default")]
pub use wire::Frame;
#[cfg(feature = "default")]
use xcore::settings::Read;

#[cfg(feature = "default")]
#[derive(Clone, Debug)]
pub struct AmqpTransport {
    broker: String,
    exchange: String,
    routing_key: String,
    queue: String,
    /// The technology speaking through it, as what its login presents
    /// names it: `amqp`, or one in its own idiom over this transport.
    technology: &'static str,
    /// How each message a send publishes is marked: persistent unless told.
    marking: DeliveryMode,
    /// What a connection declares before its first publish: nothing
    /// unless told.
    declaring: Declaring,
    /// Who it logs in as, and the secret its Location names, whose
    /// password its login presents, read at each connection.
    presenting: Presenting,
    timeout: Option<Duration>,
    /// Xmip's TLS to the server, where the Location asks for it.
    guard: Option<ClientSettings>,
    /// The connections a send publishes on, each with its channel open and
    /// in confirm mode and what was declared on it: connected once per
    /// broker and kept.
    publishers: Pool<Publisher>,
    /// The connection a receive takes from, its queue declared and
    /// consumed on the first receive and kept consuming.
    consumers: Pool<Client>,
}

#[cfg(feature = "default")]
impl AmqpTransport {
    /// Speak to the broker at `broker`: consume `queue`, publish to
    /// `exchange` under `routing_key`, each message transient and nothing
    /// declared first.
    #[must_use]
    pub fn new(
        broker: impl Into<String>,
        exchange: impl Into<String>,
        routing_key: impl Into<String>,
        queue: impl Into<String>,
    ) -> Self {
        Self {
            broker: broker.into(),
            exchange: exchange.into(),
            routing_key: routing_key.into(),
            queue: queue.into(),
            technology: "amqp",
            marking: DeliveryMode::Persistent,
            declaring: Declaring::Nothing,
            presenting: Presenting::default(),
            timeout: None,
            guard: None,
            publishers: Pool::new(),
            consumers: Pool::new(),
        }
    }

    /// Log in as `login` when connecting, and expect it when accepting.
    #[must_use]
    pub fn logging_in(mut self, login: Login) -> Self {
        self.presenting = self.presenting.logging_in(login);
        self
    }

    /// Log in as a Location's `settings` say: its `user` with no password,
    /// or the broker's default guest, on its `virtual_host` or the default
    /// one (`Presenting::configured`).
    #[must_use]
    pub fn logging_in_as(mut self, settings: &Read) -> Self {
        self.presenting = Presenting::configured(settings);
        self.guard = client_tls(settings);
        self
    }

    /// Speak for `technology`, in its own idiom over this transport: what
    /// its login presents names it.
    #[must_use]
    pub const fn speaking_for(mut self, technology: &'static str) -> Self {
        self.technology = technology;
        self
    }

    /// Each message marked as the Location's [`transport::PERSISTENT`] says.
    #[must_use]
    pub fn marked_by(mut self, settings: &Read) -> Self {
        self.marking = if transport::configured::persistent(settings) {
            DeliveryMode::Persistent
        } else {
            DeliveryMode::Transient
        };
        self
    }

    /// Declare what `declaring` says on each connection before its first
    /// publish there.
    #[must_use]
    pub const fn declaring(mut self, declaring: Declaring) -> Self {
        self.declaring = declaring;
        self
    }

    /// The broker a Location connects to.
    #[must_use]
    pub fn broker(&self) -> &str {
        &self.broker
    }

    /// The queue a receive declares and consumes.
    #[must_use]
    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// How long a peer that stops mid-frame, or a quiet broker, is waited
    /// on; unbounded where `None`.
    #[must_use]
    pub const fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// The login and virtual host as given, without the secret: what a
    /// far end expects.
    #[must_use]
    pub const fn expected(&self) -> &Credentials {
        self.presenting.expected()
    }

    /// How many connections it opened, to publish and to consume: one per
    /// broker each while the broker keeps them, however many messages.
    #[must_use]
    pub fn opened(&self) -> usize {
        self.publishers
            .opened()
            .saturating_add(self.consumers.opened())
    }

    /// Where a target names the broker, exchange and key itself —
    /// `amqp://host:5672/exchange/routing.key` — or is a routing key alone
    /// on this transport's broker and exchange, or empty and this
    /// transport's exchange and key (`transport::destination::named`).
    fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, &'a str, &'a str) {
        let Some(target) = destination::named(target) else {
            return (&self.broker, &self.exchange, &self.routing_key);
        };
        let Some(named) = Target::under(Self::SCHEMES, target) else {
            return (&self.broker, &self.exchange, target);
        };
        let (exchange, key) = named
            .path()
            .split_once('/')
            .unwrap_or_else(|| ("", named.path()));
        let key = destination::named(key).unwrap_or(&self.routing_key);
        (named.authority(), exchange, key)
    }

    /// Take one delivery that came, or the first that comes where none has,
    /// on the consumer the first receive declared and kept, each
    /// delivery from where `origin` says it came: what the broker
    /// delivered between two receives waits in the socket. A quiet queue
    /// is an empty vector, not an error. Nothing is acknowledged here:
    /// each delivery's [`acknowledging`] answers it on that consumer after
    /// the receive cycle.
    ///
    /// # Errors
    /// Where no consumer could be opened, or the one kept broke.
    pub fn received(
        &self,
        most: usize,
        origin: impl Fn(&Delivery) -> String,
    ) -> Result<Vec<Arrived>> {
        let deliveries = self.consumers.delivered(
            self.broker.as_str(),
            || self.connect()?.consuming(&self.queue),
            most.min(1),
            Client::next_delivery,
        )?;
        Ok(deliveries
            .into_iter()
            .map(|delivery| {
                let origin = origin(&delivery);
                let acknowledgement = acknowledging(&self.consumers, &self.broker, delivery.tag);
                let user = delivery
                    .properties
                    .user_id
                    .map(|user| (AMQP_USER_ID.to_string(), user));
                Arrived::whole(origin, delivery.body, acknowledgement)
                    .detected()
                    .with_headers(
                        Headers::of("amqp").text(delivery.properties.headers).text(
                            delivery
                                .properties
                                .content_type
                                .map(|value| ("content-type", value)),
                        ),
                    )
                    .observing_all(user)
            })
            .collect())
    }
}

#[cfg(feature = "default")]
impl Transport for AmqpTransport {
    fn name(&self) -> &'static str {
        "amqp"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered(
            "the acknowledgement goes on the session the receive reads from",
        )
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits(
            "what has come is handed on at once; where nothing has, the first is waited for",
        )
    }

    /// What [`AmqpTransport::received`] takes, each delivery's origin
    /// `amqp://broker/exchange/routing.key?delivery-tag=1`, answered after
    /// the receive cycle — `basic.ack` when accepted, `basic.reject`
    /// without requeue when refused, with requeue when the cycle failed.
    fn receive_up_to(&self, most: usize) -> Result<Vec<Arrived>> {
        self.received(most, |delivery| {
            format!(
                "amqp://{}/{}/{}?delivery-tag={}",
                self.broker, delivery.exchange, delivery.routing_key, delivery.tag
            )
        })
    }

    fn stop_waiting(&self) {
        self.consumers.stop_waiting();
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered("a publish is one message the broker confirms whole")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole(
            "a delivery is put together from its frames before it is handed over",
        )
    }

    /// Publish on the connection kept for the broker, connected on the
    /// first send to it, and return once the broker confirms it took the
    /// message: the confirm, not a close, is what says it arrived.
    /// The key goes in the message-id property, which a consumer, or a
    /// broker's deduplication plugin, recognizes a repeated publish by.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        let bytes: &[u8] = &outgoing.gather()?;
        let (broker, exchange, routing_key) = self.resolve(target);
        self.publish_to(broker, exchange, routing_key, bytes, outgoing.key())
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::net::TcpListener;

    use super::*;
    use method::Requeue;
    use transport::error::protocol_error;
    use transport::loopback::Loopback;
    use transport::payload::{edge_payloads, sized_payloads};
    use xcore::settings::{Applies, Given, given};

    fn node() -> AmqpTransport {
        AmqpTransport::new("127.0.0.1:0", "orders", "order.placed", "orders.in")
            .timing_out_after(Duration::from_secs(2))
    }

    #[test]
    fn amqp_declares_its_settings_and_reads_through_them() {
        AmqpTransport::SETTINGS.assert_sound();
        let sent = AmqpTransport::open(
            "broker:5672",
            Applies::Send,
            &[
                given("exchange", "orders"),
                given("routing_key", "order.placed"),
                given("virtual_host", "trade"),
                given("timeout", "2s"),
            ],
        )
        .expect("built");
        assert_eq!(sent.broker, "broker:5672");
        assert_eq!(sent.exchange, "orders");
        assert_eq!(sent.routing_key, "order.placed");
        assert_eq!(sent.presenting.expected().virtual_host, "trade");
        assert_eq!(sent.timeout, Some(Duration::from_secs(2)));
        let given = [given("queue", "in"), given("user", "orders")];
        let received = AmqpTransport::open("broker:5672", Applies::Receive, &given).expect("built");
        assert_eq!(received.queue, "in");
        let expected = received.presenting.expected();
        assert_eq!(expected.virtual_host, "/");
        assert_eq!(
            (
                expected.login.user.as_str(),
                expected.login.password.as_str()
            ),
            ("orders", ""),
            "the password is the Location's secret, none named here"
        );
        assert_eq!(
            sent.presenting.expected().login,
            Credentials::default().login,
            "no user named: the broker's default guest"
        );
        let Err(refused) = AmqpTransport::open("broker:5672", Applies::Receive, &[]) else {
            panic!("a Receive Location's queue is required");
        };
        assert!(refused.message.contains("\"queue\""), "{refused}");
    }

    #[test]
    fn a_client_publishes_to_a_session_in_frames() {
        let far_end = node();
        let (listener, address) = far_end.bind().expect("binding");
        let long = vec![0x2a; 300_000];
        let sent = long.clone();
        let sender = std::thread::spawn(move || {
            let near = AmqpTransport::new(address.clone(), "orders", "order.placed", "q")
                .timing_out_after(Duration::from_secs(2));
            near.send("order.placed", b"first")?;
            near.send(&format!("amqp://{address}/other/key.two"), &sent)
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert_eq!(session.user(), "guest");
        let first = session.next_publish().expect("first").expect("one");
        assert_eq!(first.body, b"first");
        assert_eq!(
            (first.exchange.as_str(), first.queue()),
            ("orders", "orders/order.placed".into())
        );
        // The same broker, so the same connection: connected once.
        let second = session.next_publish().expect("second").expect("one");
        assert_eq!(second.body, long, "many frames, one body");
        assert_eq!(second.queue(), "other/key.two");
        assert_matches!(session.next_publish().expect("closed"), None);
        sender.join().expect("thread").expect("sending");
    }

    #[test]
    fn a_publish_is_persistent_unless_the_location_says_not() {
        for (persistent, mode) in [
            (true, DeliveryMode::Persistent),
            (false, DeliveryMode::Transient),
        ] {
            let far_end = node();
            let (listener, address) = far_end.bind().expect("binding");
            let sender = std::thread::spawn(move || {
                let mut settings = vec![given("routing_key", "orders"), given("timeout", "2s")];
                if !persistent {
                    settings.push(("persistent".to_string(), Given::Boolean(false)));
                }
                AmqpTransport::open(&address, Applies::Send, &settings)?.send("", b"order")
            });
            let mut session = far_end.accept_one(&listener).expect("accepting");
            let publish = session.next_publish().expect("publish").expect("one");
            assert_eq!(publish.properties.delivery_mode, mode);
            sender.join().expect("thread").expect("sent");
        }
    }

    #[test]
    fn a_send_location_publishes_to_its_exchange_and_key_and_a_target_naming_another_wins() {
        let far_end = node();
        let (listener, address) = far_end.bind().expect("binding");
        let location = format!("amqp://{address}");
        let sender = std::thread::spawn(move || {
            let given = [
                given("exchange", "orders"),
                given("routing_key", "order.placed"),
                given("timeout", "2s"),
            ];
            let near = AmqpTransport::open(&location, Applies::Send, &given)?;
            near.send(AmqpTransport::own_target(&location), b"own")?;
            near.send("order.cancelled", b"other")
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let own = session.next_publish().expect("own").expect("one");
        assert_eq!(own.queue(), "orders/order.placed");
        let other = session.next_publish().expect("other").expect("one");
        assert_eq!(other.queue(), "orders/order.cancelled");
        sender.join().expect("thread").expect("sending");
    }

    #[test]
    fn a_thousand_publishes_connect_once_and_a_connection_the_broker_closed_is_replaced() {
        const SENDS: usize = 1000;
        let far_end = node().timing_out_after(Duration::from_secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = AmqpTransport::new(address, "orders", "order.placed", "q")
            .timing_out_after(Duration::from_secs(5));
        let sending = near.clone();
        let sender = std::thread::spawn(move || {
            for n in 0..SENDS {
                sending.send("order.placed", n.to_string().as_bytes())?;
            }
            sending.send("order.placed", b"after the close")
        });
        // One login for every publish: one session accepted.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        for n in 0..SENDS {
            let publish = session.next_publish().expect("publish").expect("one");
            assert_eq!(publish.body, n.to_string().as_bytes());
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new connection");
        let last = again.next_publish().expect("publish").expect("one");
        assert_eq!(last.body, b"after the close");
        sender.join().expect("thread").expect("sending");
        assert_eq!(near.publishers.opened(), 2);
    }

    #[test]
    fn a_delivery_is_acked_when_accepted_rejected_when_refused_and_requeued_when_failed() {
        // The far end outwaits the client: the client gives up on a quiet
        // broker after two seconds, answers each delivery and closes, and
        // the close must find the session still listening.
        let far_end = node().timing_out_after(Duration::from_secs(6));
        let (listener, address) = far_end.bind().expect("binding");
        let receiver = std::thread::spawn(move || {
            let near = AmqpTransport::new(address, "orders", "order.placed", "orders.in")
                .timing_out_after(Duration::from_secs(2));
            let mut batch = Vec::new();
            for _ in 0..3 {
                batch.extend(near.receive()?);
            }
            let mut arrived = batch.into_iter();
            let one = arrived.next().expect("one");
            assert!(one.defers());
            let one = one.taken()?;
            arrived
                .next()
                .expect("two")
                .refused(transport::Refusal::Unacceptable)?;
            let three = arrived.next().expect("three");
            let origin = three.origin_uri.clone();
            three.failed()?;
            Ok::<_, transport::TransportError>((one, origin))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert_eq!(
            session.next_event().expect("declared"),
            Some(Event::Declared("orders.in".into()))
        );
        assert_eq!(
            session.next_event().expect("consuming"),
            Some(Event::Consuming("orders.in".into()))
        );
        session.deliver("orders.in", b"one").expect("one");
        session.deliver("orders.in", b"two").expect("two");
        session.deliver("orders.in", b"three").expect("three");
        // Nothing answered until the cycle: then the ack, the reject the
        // broker does not deliver again, the reject with requeue, and the
        // client's close.
        assert_eq!(session.next_event().expect("ack"), Some(Event::Acked(1)));
        assert_eq!(
            session.next_event().expect("refused"),
            Some(Event::Rejected {
                delivery_tag: 2,
                requeue: Requeue::Never
            })
        );
        assert_eq!(
            session.next_event().expect("failed"),
            Some(Event::Rejected {
                delivery_tag: 3,
                requeue: Requeue::Again
            })
        );
        assert_matches!(session.next_event().expect("close"), None);
        let (one, origin) = receiver.join().expect("thread").expect("receiving");
        assert_eq!(one.bytes, b"one");
        assert!(
            origin.ends_with("//orders.in?delivery-tag=3"),
            "the default exchange, the queue as the key"
        );
    }

    #[test]
    fn a_verdict_on_a_consumer_the_broker_closed_opens_no_other() {
        let consumers = Pool::<Client>::new();
        let error = acknowledging(&consumers, "127.0.0.1:1", 1)
            .acknowledge(transport::Verdict::Accepted)
            .expect_err("no consumer kept");
        assert!(error.message.contains("delivers it again"), "{error}");
        assert_eq!(consumers.opened(), 0);
    }

    #[test]
    fn five_receives_consume_once_and_a_consumer_the_broker_closed_is_replaced() {
        let far_end = node().timing_out_after(Duration::from_secs(5));
        let (listener, address) = far_end.bind().expect("binding");
        let near = AmqpTransport::new(address, "orders", "order.placed", "orders.in")
            .timing_out_after(Duration::from_millis(100));
        let receiving = near.clone();
        let (taken, told) = std::sync::mpsc::channel();
        let receiver = std::thread::spawn(move || {
            let mut arrived = Vec::new();
            while arrived.len() < 6 {
                let now = receiving.receive()?;
                let any = !now.is_empty();
                for one in now {
                    arrived.push(one.taken()?.bytes);
                }
                // Told once each is acked: told before, the broker could
                // close the consumer first, and the ack find none to go on.
                if any {
                    taken.send(()).expect("told");
                }
            }
            Ok::<_, transport::TransportError>(arrived)
        });
        let consuming = |session: &mut Session| {
            let declared = session.next_event().expect("declared");
            assert_eq!(declared, Some(Event::Declared("orders.in".to_string())));
            let consuming = session.next_event().expect("consuming");
            assert_eq!(consuming, Some(Event::Consuming("orders.in".to_string())));
        };
        // One login, declaration and consumer for every receive.
        let mut session = far_end.accept_one(&listener).expect("accepting");
        consuming(&mut session);
        for round in 0..5u8 {
            session.deliver("orders.in", &[round]).expect("delivered");
            told.recv().expect("taken");
        }
        drop(session);
        let mut again = far_end.accept_one(&listener).expect("a new connection");
        consuming(&mut again);
        again.deliver("orders.in", &[5]).expect("delivered");
        let arrived = receiver.join().expect("thread").expect("receiving");
        assert_eq!(arrived, (0..6u8).map(|n| vec![n]).collect::<Vec<_>>());
        assert_eq!(near.consumers.opened(), 2);
    }

    #[test]
    fn a_session_delivers_what_it_is_given_while_the_client_listens() {
        let far_end = node();
        let (listener, address) = far_end.bind().expect("binding");
        let receiver = std::thread::spawn(move || {
            let near = AmqpTransport::new(address, "", "prices", "prices")
                .timing_out_after(Duration::from_secs(2));
            let mut client = near.connect()?;
            let tag = client.consume("prices")?;
            let first = client.next_delivery()?.expect("first");
            client.ack(first.tag)?;
            let second = client.next_delivery()?;
            Ok::<_, transport::TransportError>((tag, first, second))
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        assert_eq!(
            session.next_event().expect("consuming"),
            Some(Event::Consuming("prices".to_string()))
        );
        session.deliver("prices", b"42").expect("delivered");
        assert_eq!(session.next_event().expect("acked"), Some(Event::Acked(1)));
        drop(session);
        let (tag, first, second) = receiver.join().expect("thread").expect("listening");
        assert!(tag.starts_with("xmip."));
        assert_eq!(first.body, b"42");
        assert_eq!(
            (first.exchange.as_str(), first.routing_key.as_str()),
            ("", "prices")
        );
        assert_eq!(first.tag, 1);
        assert_matches!(second, None, "the broker closed");
    }

    #[test]
    fn a_quiet_queue_is_nothing_received_and_a_wrong_login_is_refused() {
        let far_end = node();
        let (listener, address) = far_end.bind().expect("binding");
        let near = address.clone();
        let receiver = std::thread::spawn(move || {
            AmqpTransport::new(near, "orders", "order.placed", "orders.in")
                .timing_out_after(Duration::from_millis(300))
                .receive()
        });
        let mut session = far_end.accept_one(&listener).expect("accepting");
        while session.next_event().expect("serving").is_some() {}
        let arrived = receiver.join().expect("thread").expect("quiet");
        assert!(arrived.is_empty());
        let stranger = std::thread::spawn(move || {
            AmqpTransport::new(address, "e", "k", "q")
                .logging_in(Login::new("guest", "wrong"))
                .timing_out_after(Duration::from_secs(2))
                .connect()
                .expect_err("refused")
        });
        let refused = far_end.accept_one(&listener).expect_err("refused");
        assert!(refused.message.contains("403"), "{refused}");
        let error = stranger.join().expect("thread");
        assert!(!error.retryable, "{error}");
    }

    #[test]
    fn a_wrong_login_is_refused_over_what_the_client_sent_after() {
        // The connection.close is written with megabytes the client sent
        // after its start-ok unread, which a bare drop resets away on
        // Windows.
        let far_end = node();
        let (listener, address) = far_end.bind().expect("binding");
        let serving = std::thread::spawn(move || far_end.accept_one(&listener).err());
        let mut head = wire::PROTOCOL_HEADER.to_vec();
        head.extend(
            method::connection_start_ok("guest", "wrong")
                .expect("written")
                .frame(0)
                .encode()
                .expect("framed"),
        );
        let answer = transport::unread::answered_over_unread(&address, &head, 0xCE, |stream| {
            let mut reader = std::io::BufReader::new(stream);
            wire::read_frame(&mut reader)
                .and_then(|_start| wire::read_frame(&mut reader))
                .and_then(|close| {
                    let close = close.ok_or_else(|| protocol_error("closed unanswered"))?;
                    method::close_of(&Method::of(close)?)
                })
        });
        let (code, _) = answer.expect("the connection.close");
        assert_eq!(code, 403);
        let refused = serving.join().expect("the far end").expect("refused");
        assert!(refused.message.contains("403"), "{refused}");
    }

    /// A Send Location of the broker at `address` logging in as `orders`,
    /// its password the secret `partner-x.amqp` that `kept` holds.
    fn secured(address: &str, kept: &std::sync::Arc<transport::secured::Kept>) -> AmqpTransport {
        let given = [
            given("exchange", "orders"),
            given("user", "orders"),
            given("timeout", "2s"),
        ];
        AmqpTransport::open(&format!("amqp://{address}"), Applies::Send, &given)
            .expect("built")
            .presenting(kept.presenting("partner-x.amqp"))
            .expect("a user is named")
    }

    #[test]
    fn the_password_is_the_locations_secret_read_at_each_connection() {
        use transport::secured::Kept;
        use xcore::SecretKind::Password;
        let kept = std::sync::Arc::new(Kept::default());
        let drawn = Kept::drawn();
        let far_end = node().logging_in(Login::new("orders", &drawn));
        let (listener, address) = far_end.bind().expect("binding");
        let near = secured(&address, &kept);
        let unset = near.send("order.placed", b"x").expect_err("not set");
        assert!(unset.retryable, "asked again at the next connection");
        assert!(
            unset.message.contains("'partner-x.amqp' is not set"),
            "{unset}"
        );

        kept.set("partner-x.amqp", Password, &format!("{drawn}-wrong"));
        let sending = near.clone();
        let sender = std::thread::spawn(move || sending.send("order.placed", b"x").err());
        let refused = far_end.accept_one(&listener).expect_err("refused");
        assert!(refused.message.contains("403"), "{refused}");
        let wrong = sender.join().expect("thread").expect("refused");
        assert!(wrong.message.contains("403 ACCESS_REFUSED"), "{wrong}");
        assert!(!wrong.retryable, "{wrong}");

        kept.set("partner-x.amqp", Password, &drawn);
        let sender = std::thread::spawn(move || near.send("order.placed", b"right"));
        let mut session = far_end.accept_one(&listener).expect("admitted");
        assert_eq!(session.user(), "orders");
        let published = session.next_publish().expect("published").expect("one");
        assert_eq!(published.body, b"right");
        sender.join().expect("thread").expect("sent");
    }

    /// A Party's `password` identity logs in as the user it names, with its
    /// own secret, where the Location names no user; its secret is never
    /// said of it.
    #[test]
    fn a_partys_identity_logs_in_as_its_user_and_never_says_its_secret() {
        use transport::secured::Kept;
        let kept = std::sync::Arc::new(Kept::default());
        let drawn = Kept::drawn();
        kept.set("party-x.amqp", xcore::SecretKind::Password, &drawn);
        let far_end = node().logging_in(Login::new("party-x-user", &drawn));
        let (listener, address) = far_end.bind().expect("binding");
        let party = kept.party(
            "party-x",
            &[(transport::Frame::Login, "party-x-user", "party-x.amqp")],
        );
        assert!(!format!("{party:?}").contains(&drawn), "never its secret");
        let given = [given("exchange", "orders"), given("timeout", "2s")];
        let near = AmqpTransport::open(&format!("amqp://{address}"), Applies::Send, &given)
            .expect("built")
            .presenting(party)
            .expect("the Party names its user");
        let sender = std::thread::spawn(move || near.send("order.placed", b"party"));
        let mut session = far_end.accept_one(&listener).expect("admitted");
        assert_eq!(session.user(), "party-x-user");
        let published = session.next_publish().expect("published").expect("one");
        assert_eq!(published.body, b"party");
        sender.join().expect("thread").expect("sent");
    }

    #[test]
    fn a_secret_named_without_a_user_is_refused_as_the_node_starts() {
        let kept = std::sync::Arc::new(transport::secured::Kept::default());
        let built = AmqpTransport::open("broker:5672", Applies::Send, &[]).expect("built");
        let Err(refused) = built.presenting(kept.presenting("partner-x.amqp")) else {
            panic!("no user is named");
        };
        assert!(!refused.retryable);
        assert!(refused.message.contains("\"user\" setting"), "{refused}");
    }

    #[test]
    fn a_peer_that_does_not_speak_amqp_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut header = [0u8; 8];
            std::io::Read::read_exact(&mut stream, &mut header).expect("header");
            std::io::Write::write_all(&mut stream, b"220 mail\r\n").expect("write");
            // Stay open until the client has read the greeting and gone.
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the stand-in only waits for the client to go; how it goes is not \
                          what is tested"
            )]
            let _ = std::io::Read::read(&mut stream, &mut header);
        });
        let Err(error) = AmqpTransport::new(address, "e", "k", "q")
            .timing_out_after(Duration::from_secs(2))
            .connect()
        else {
            panic!("connected");
        };
        assert!(!error.retryable, "{error}");
        assert!(node().claims().is_none());
    }

    #[test]
    fn the_loopback_round_returns_the_payload_and_its_origin() {
        let loopback = AmqpTransport::loopback();
        let arrived = loopback.round(b"published").expect("round");
        assert_eq!(arrived.bytes, b"published");
        assert!(arrived.origin_uri.starts_with("amqp://127.0.0.1:"));
        assert!(arrived.origin_uri.ends_with("/probe/probe"));
        assert_matches!(loopback.ceiling(), None);
        assert_matches!(loopback.refuses(b"anything"), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole() {
        let loopback = AmqpTransport::loopback();
        for (name, payload) in [edge_payloads(), sized_payloads()].concat() {
            let arrived = loopback.round(&payload).expect(name);
            assert!(arrived.bytes == payload, "{name} came back changed");
        }
    }

    /// The near end of a far end in TLS: `tls` read from its settings, and
    /// the far end's own certificate trusted.
    #[test]
    fn a_connection_is_made_in_tls_where_the_location_asks() {
        let far_end = node();
        let (listener, address) = far_end.bind().expect("binding");
        let (guarded, trust) = transport::connected::behind_tls(&address, 0).expect("in TLS");
        let settings = [
            given("exchange", "orders"),
            ("tls".into(), Given::Boolean(true)),
            given("timeout", "2s"),
        ];
        let mut near = AmqpTransport::open(&guarded, Applies::Send, &settings).expect("built");
        assert!(near.guard.is_some(), "tls is read");
        near.guard = Some(trust);
        let sender = std::thread::spawn(move || near.send("order.placed", b"sealed"));
        let mut session = far_end.accept_one(&listener).expect("accepting");
        let sent = session.next_publish().expect("published").expect("one");
        assert_eq!(sent.body, b"sealed");
        sender.join().expect("thread").expect("sent");
    }
}

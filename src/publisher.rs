//! The one send, [`AmqpTransport::publish_to`], and the connection it
//! publishes on, with what was declared on it before its first publish
//! there: nothing, or, where a technology asks, the queue a publish
//! through the default exchange goes to ([`Declaring`]), as `rabbitmq`
//! asks. Kept in the transport's pool, so each queue is declared once on
//! each connection, however many publishes follow.

use std::collections::BTreeSet;

use transport::error::Result;
use transport::pool::Pooled;

use crate::AmqpTransport;
use crate::client::Client;
use crate::content::Properties;

/// The broker's default exchange, the empty name: AMQP 0-9-1's direct
/// exchange that routes a publish to the queue its routing key names.
pub const DEFAULT_EXCHANGE: &str = "";

/// What a send declares on a connection before the first publish to it
/// there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Declaring {
    /// Nothing: the exchange routes the publish as the broker binds it.
    #[default]
    Nothing,
    /// The queue the routing key names, durable: through the default
    /// exchange, which drops what it cannot route and says nothing, a
    /// publish reaches a queue only once it is declared.
    Queue,
}

/// A connection a send publishes on, and the queues already declared on it.
#[derive(Debug)]
pub(crate) struct Publisher {
    client: Client,
    declared: BTreeSet<String>,
}

impl Publisher {
    /// Publishing on `client`, nothing declared on it yet.
    pub(crate) const fn new(client: Client) -> Self {
        Self {
            client,
            declared: BTreeSet::new(),
        }
    }

    /// Declare what `declaring` says where this connection has not yet,
    /// then publish `body` to `exchange` under `routing_key` with
    /// `properties`, and return once the broker confirms it took them.
    ///
    /// # Errors
    /// Where the broker refused the declaration, did not take the publish
    /// (`basic.nack`, retryable), closed the channel, or went away.
    pub(crate) fn publish(
        &mut self,
        declaring: Declaring,
        exchange: &str,
        routing_key: &str,
        properties: &Properties,
        body: &[u8],
    ) -> Result<()> {
        if declaring == Declaring::Queue && !self.declared.contains(routing_key) {
            self.client.declare(routing_key)?;
            self.declared.insert(routing_key.to_string());
        }
        self.client
            .publish_confirmed(exchange, routing_key, properties, body)
    }
}

impl Pooled for Publisher {
    fn usable(&mut self) -> bool {
        self.client.usable()
    }
}

impl AmqpTransport {
    /// The one send: `body` published to `exchange` under `routing_key`,
    /// marked as this transport marks, on the connection kept for
    /// `broker`, connected on the first send to it, what this transport
    /// declares declared on it first, once; and returned once the broker
    /// confirms it took the message, under `message_id` where there is
    /// one: the confirm, not a close, is what says it arrived.
    ///
    /// # Errors
    /// Where the Location's secret could not be presented, the broker
    /// could not be reached, refused the login or the declaration, did not
    /// take the publish (`basic.nack`, retryable) or went away, or a name
    /// is longer than its prefix holds.
    pub fn publish_to(
        &self,
        broker: &str,
        exchange: &str,
        routing_key: &str,
        body: &[u8],
        message_id: Option<&str>,
    ) -> Result<()> {
        let properties = Properties::octets(self.marking).keyed(message_id);
        self.publishers.exchange(
            broker,
            || self.connect_to(broker).map(Publisher::new),
            |publisher| publisher.publish(self.declaring, exchange, routing_key, &properties, body),
        )
    }
}

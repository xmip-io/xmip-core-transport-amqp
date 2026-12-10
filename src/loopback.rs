//! Both ends of the `amqp` technology on one machine: its loopback, the
//! far end that takes one publish, and the near end that makes it.

use std::net::{SocketAddr, TcpListener};

use transport::error::{Result, protocol_error};
use transport::listening::{Accepting, Listening};
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
use transport::{ArrivalIdentity, Configured, Taken};

use crate::{AmqpTransport, Publish};

impl AmqpTransport {
    /// Both ends on this machine: an ephemeral local port, the loopback
    /// timeout, an exchange, a routing key and a queue each called `probe`.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "probe", "probe", "probe").timing_out_after(LOOPBACK_TIMEOUT)
    }

    /// The one publish the next client on `listener` makes, accepted as
    /// [`AmqpTransport::accept_one`] accepts it, from where `origin` says a
    /// publish from that peer came. The confirm goes out as the publish is
    /// read; the client keeps its connection for the next.
    ///
    /// # Errors
    /// As [`AmqpTransport::accept_one`], and where the client closed
    /// without publishing.
    pub fn taken(
        &self,
        listener: &TcpListener,
        origin: impl FnOnce(SocketAddr, &Publish) -> String,
    ) -> Result<Taken> {
        let mut session = self.accept_one(listener)?;
        let publish = session
            .next_publish()?
            .ok_or_else(|| protocol_error("the client closed without publishing"))?;
        Ok(Taken::new(origin(session.peer(), &publish), publish.body))
    }
}

impl Accepting for AmqpTransport {
    /// [`AmqpTransport::taken`], its origin
    /// `amqp://peer/exchange/routing.key`.
    fn take_one(self, listener: &TcpListener) -> Result<Taken> {
        self.taken(listener, |peer, publish| {
            format!("amqp://{peer}/{}/{}", publish.exchange, publish.routing_key)
        })
    }
}

impl Loopback for AmqpTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "the broker delivers it: its headers say who sent it, the peer is the broker",
        )
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        Ok(Box::new(Listening::new(self.clone(), self.bind()?)))
    }

    /// A client to `address`, publishing to this transport's exchange under
    /// its routing key, confirmed before it returns.
    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        self.publish_to(address, &self.exchange, &self.routing_key, payload, None)
    }
}

//! The connections of an [`AmqpTransport`]: to the broker, and as the far
//! end clients connect to.

use std::net::TcpListener;

use transport::error::Result;
use transport::socket;

use crate::{AmqpTransport, Client, Session};

impl AmqpTransport {
    /// Connect to the broker.
    ///
    /// # Errors
    /// Where the Location's secret could not be presented, or the broker
    /// could not be reached, refused the login, or did not speak AMQP
    /// 0-9-1.
    pub fn connect(&self) -> Result<Client> {
        self.connect_to(&self.broker)
    }

    /// Connect to `broker`, the password the Location's secret holds read
    /// now where it names one: each new connection reads it, a kept one
    /// never again.
    pub(super) fn connect_to(&self, broker: &str) -> Result<Client> {
        let channel = transport::presenting::channel_to(broker, self.guard.is_some());
        let credentials = self.presenting.presented(self.technology, &channel)?;
        Client::secured(broker, &credentials, self.timeout, self.guard.as_ref())
    }

    /// Bind as the far end clients connect to, and report the address.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        socket::bind_tcp(&self.broker)
    }

    /// Accept one client on an already-bound listener, expecting this
    /// transport's login.
    ///
    /// # Errors
    /// Where the connection could not be accepted, the handshake failed,
    /// or the client was refused.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Session> {
        Session::accept(listener, self.presenting.expected(), self.timeout)
    }
}

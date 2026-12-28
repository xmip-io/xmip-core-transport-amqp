//! The `amqp` technology as a Location's settings make it: its declaration
//! read through `transport::Configured` (ADR-0064, amendment 2026-09-26).

use transport::error::Result;
use transport::{Configured, destination};
use xcore::settings::{Read, Settings};

use crate::{AmqpTransport, declaration};

impl Configured for AmqpTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// The exchange and routing key settings: the address names only the
    /// broker.
    fn own_target(_address: &str) -> &str {
        destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        let text = |name| settings.optional_text(name).unwrap_or_default();
        let amqp = Self::new(
            address,
            text("exchange"),
            text("routing_key"),
            text("queue"),
        );
        Ok(amqp.marked_by(settings).logging_in_as(settings))
    }

    /// The PLAIN login presents a user and its password.
    const FRAMES: &'static [transport::Frame] = &[transport::Frame::Login];

    /// The password the identity presents, beside the user a Party's
    /// identity names, else its `user`, read at each connection; the
    /// Location's own secret named without a user is refused.
    fn presenting(mut self, presenting: transport::Presenting) -> Result<Self> {
        self.presenting = self.presenting.presenting(presenting)?;
        Ok(self)
    }
}

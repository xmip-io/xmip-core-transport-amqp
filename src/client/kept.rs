//! A client kept between two uses: whether it may be used again, and
//! whether more has come on it.

use transport::connected;
use transport::error::Result;
use transport::pool::{Pooled, alive};
use transport::subscription::Subscribed;

use super::Client;

impl Pooled for Client {
    /// While the broker has closed neither the connection nor the channel.
    /// Tune-ok asks for no heartbeat, so an idle connection is not closed
    /// for silence.
    fn usable(&mut self) -> bool {
        !self.closed && alive(self.writer.socket())
    }
}

impl Subscribed for Client {
    fn more(&mut self) -> bool {
        self.closed || connected::come(&mut self.reader)
    }

    fn reads(&self) -> Result<net::reads::Reads> {
        connected::reads(&self.reader)
    }
}

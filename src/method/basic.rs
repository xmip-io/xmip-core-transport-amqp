//! The basic class's methods: consume and consume-ok, publish, deliver,
//! ack and reject — what a consumer and a publisher say and hear once a
//! queue is declared. Apart from the connection's, the channel's and the
//! queue's (`crate::method`), which name their ids.

use codec::writer::ByteWriter;
use transport::error::Result;

use super::{
    BASIC_ACK, BASIC_CONSUME, BASIC_CONSUME_OK, BASIC_DELIVER, BASIC_PUBLISH, BASIC_REJECT, Method,
};
use crate::wire::{Amqp, AmqpWrite};

/// An ack's or a reject's arguments: the delivery tag (8) and one octet of
/// bits.
const ACK_OR_REJECT: usize = 9;

/// basic.consume `queue` as `tag`, acknowledged by the consumer.
///
/// # Errors
/// A queue name or tag longer than a short string holds.
pub fn basic_consume(queue: &str, tag: &str) -> Result<Method> {
    let mut out = Vec::new();
    out.u16_be(0)
        .short_string(queue)?
        .short_string(tag)?
        .byte(0)
        .empty_table();
    Ok(Method::new(BASIC_CONSUME, out))
}

/// The queue and consumer tag a consume names.
///
/// # Errors
/// Arguments that end early.
pub fn consume_of(method: &Method) -> Result<(String, String)> {
    let mut cursor = method.cursor();
    cursor.u16_be()?;
    Ok((cursor.short_string()?, cursor.short_string()?))
}

/// basic.consume-ok under `tag`.
///
/// # Errors
/// A tag longer than a short string holds.
pub fn basic_consume_ok(tag: &str) -> Result<Method> {
    let mut out = Vec::new();
    out.short_string(tag)?;
    Ok(Method::new(BASIC_CONSUME_OK, out))
}

/// The consumer tag a consume-ok confirms.
///
/// # Errors
/// Arguments that end early.
pub fn tag_of(method: &Method) -> Result<String> {
    method.cursor().short_string()
}

/// basic.publish to `exchange` under `routing_key`, neither mandatory nor
/// immediate.
///
/// # Errors
/// An exchange or routing key longer than a short string holds.
pub fn basic_publish(exchange: &str, routing_key: &str) -> Result<Method> {
    // The ticket (2), two length octets and the bits: 5 bytes besides the
    // names. A capacity is a hint: at its ceiling the vector grows as it must.
    let names = exchange.len().saturating_add(routing_key.len());
    let mut out = Vec::with_capacity(names.saturating_add(5));
    out.u16_be(0)
        .short_string(exchange)?
        .short_string(routing_key)?
        .byte(0);
    Ok(Method::new(BASIC_PUBLISH, out))
}

/// The exchange and routing key a publish names.
///
/// # Errors
/// Arguments that end early.
pub fn publish_of(method: &Method) -> Result<(String, String)> {
    let mut cursor = method.cursor();
    cursor.u16_be()?;
    Ok((cursor.short_string()?, cursor.short_string()?))
}

/// basic.deliver to consumer `tag`: `delivery_tag`, not redelivered, from
/// `exchange` under `routing_key`.
///
/// # Errors
/// A tag, exchange or routing key longer than a short string holds.
pub fn basic_deliver(
    tag: &str,
    delivery_tag: u64,
    exchange: &str,
    routing_key: &str,
) -> Result<Method> {
    // Three length octets, the delivery tag (8) and the redelivered bit: 12
    // bytes besides the names.
    let names = tag
        .len()
        .saturating_add(exchange.len())
        .saturating_add(routing_key.len());
    let mut out = Vec::with_capacity(names.saturating_add(12));
    out.short_string(tag)?
        .u64_be(delivery_tag)
        .byte(0)
        .short_string(exchange)?
        .short_string(routing_key)?;
    Ok(Method::new(BASIC_DELIVER, out))
}

/// The delivery tag, exchange and routing key a deliver carries.
///
/// # Errors
/// Arguments that end early.
pub fn deliver_of(method: &Method) -> Result<(u64, String, String)> {
    let mut cursor = method.cursor();
    cursor.short_string()?;
    let delivery_tag = cursor.u64_be()?;
    cursor.byte()?;
    Ok((delivery_tag, cursor.short_string()?, cursor.short_string()?))
}

/// basic.ack of `delivery_tag`, and that one only.
#[must_use]
pub fn basic_ack(delivery_tag: u64) -> Method {
    let mut out = Vec::with_capacity(ACK_OR_REJECT);
    out.u64_be(delivery_tag).byte(0);
    Method::new(BASIC_ACK, out)
}

/// What a reject asks of the broker for the delivery: the requeue bit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Requeue {
    /// Back onto its queue, delivered again.
    Again,
    /// Never delivered again: dropped, or dead-lettered where the queue
    /// names a dead-letter exchange.
    Never,
}

/// basic.reject of `delivery_tag`, back onto its queue for redelivery
/// where `requeue` says [`Requeue::Again`].
#[must_use]
pub fn basic_reject(delivery_tag: u64, requeue: Requeue) -> Method {
    let mut out = Vec::with_capacity(ACK_OR_REJECT);
    out.u64_be(delivery_tag)
        .byte(u8::from(requeue == Requeue::Again));
    Method::new(BASIC_REJECT, out)
}

/// The delivery tag a reject names, and whether it is requeued.
///
/// # Errors
/// Arguments that end early.
pub fn reject_of(method: &Method) -> Result<(u64, Requeue)> {
    let mut cursor = method.cursor();
    let delivery_tag = cursor.u64_be()?;
    let requeue = if cursor.byte()? & 1 == 1 {
        Requeue::Again
    } else {
        Requeue::Never
    };
    Ok((delivery_tag, requeue))
}

/// The delivery tag an ack names.
///
/// # Errors
/// Arguments that end early.
pub fn delivery_tag_of(method: &Method) -> Result<u64> {
    Ok(method.cursor().u64_be()?)
}

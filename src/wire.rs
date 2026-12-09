//! AMQP 0-9-1 on the wire: the frame envelope, and the value encodings
//! every method argument is built from.
//!
//! A frame is a type octet, a channel short, a length long, that many
//! bytes of payload, and the frame-end octet `0xCE`. Everything inside is
//! big-endian, read off codec's byte cursor and written with codec's byte
//! writer. What is AMQP's own is here: strings come in two lengths — a
//! short one counted by an octet, a long one counted by a long — and a
//! field table is a long length followed by short-string keys each tagged
//! with the type of the value that follows. [`Amqp`] reads them off the
//! cursor, [`AmqpWrite`] writes them.
//!
//! Nothing here knows what a method means; that is `method.rs`.

use std::io::BufRead;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use net::ceiling;
use transport::error::{Result, protocol_error};

/// The octet every frame ends with.
const FRAME_END: u8 = 0xCE;

/// The largest frame Xmip will read, and what it asks for in tune and
/// tune-ok, as they carry it: a long.
pub const TUNED_FRAME_MAX: u32 = 1024 * 1024;

/// [`TUNED_FRAME_MAX`] as a length: the largest frame Xmip will read.
pub const MAX_FRAME: usize = TUNED_FRAME_MAX as usize;

/// The protocol header a connection opens with: `AMQP`, then 0, 0, 9, 1.
pub const PROTOCOL_HEADER: &[u8] = b"AMQP\x00\x00\x09\x01";

/// What a frame carries, by its type octet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    /// A class and method id, and the arguments they define. Type 1.
    Method,
    /// A class, a body size and the properties. Type 2.
    Header,
    /// Part of a message body. Type 3.
    Body,
    /// A heartbeat. Type 8.
    Heartbeat,
}

impl Kind {
    /// The type octet on the wire.
    #[must_use]
    pub const fn octet(self) -> u8 {
        match self {
            Self::Method => 1,
            Self::Header => 2,
            Self::Body => 3,
            Self::Heartbeat => 8,
        }
    }

    /// What `octet` says the frame carries.
    #[must_use]
    pub const fn of(octet: u8) -> Option<Self> {
        match octet {
            1 => Some(Self::Method),
            2 => Some(Self::Header),
            3 => Some(Self::Body),
            8 => Some(Self::Heartbeat),
            _ => None,
        }
    }
}

/// One frame: what it carries, on which channel, and its payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub kind: Kind,
    pub channel: u16,
    pub payload: Vec<u8>,
}

impl Frame {
    /// A frame of `kind` on `channel`.
    #[must_use]
    pub fn new(kind: Kind, channel: u16, payload: Vec<u8>) -> Self {
        Self {
            kind,
            channel,
            payload,
        }
    }

    /// The frame as bytes, frame-end included.
    ///
    /// # Errors
    /// A payload longer than its long length holds.
    pub fn encode(&self) -> Result<Vec<u8>> {
        // A capacity is a hint: at its ceiling the vector grows as it must.
        let mut out = Vec::with_capacity(self.payload.len().saturating_add(8));
        put_frame(&mut out, self.kind, self.channel, &self.payload)?;
        Ok(out)
    }
}

/// Append a frame of `kind` on `channel` to `out`, frame-end included,
/// its payload written from where it is held.
///
/// # Errors
/// A payload longer than its long length holds; nothing is written then.
pub fn put_frame(out: &mut Vec<u8>, kind: Kind, channel: u16, payload: &[u8]) -> Result<()> {
    let length: u32 = prefix(payload.len(), "a frame's payload")?;
    out.byte(kind.octet())
        .u16_be(channel)
        .u32_be(length)
        .bytes(payload)
        .byte(FRAME_END);
    Ok(())
}

/// Read one frame, or `None` when the peer closed between frames.
///
/// # Errors
/// A type octet AMQP does not define, a frame over [`MAX_FRAME`], a frame
/// that does not end in `0xCE`, or a connection that broke.
pub fn read_frame(reader: &mut impl BufRead) -> Result<Option<Frame>> {
    let Some(head) = net::read::header::<7>(reader, "a frame header")? else {
        return Ok(None);
    };
    let mut cursor = Cursor::new(&head);
    let octet = cursor.byte()?;
    let kind = Kind::of(octet)
        .ok_or_else(|| protocol_error(format!("a frame type AMQP does not define: {octet}")))?;
    let channel = cursor.u16_be()?;
    let size = cursor.u32_be()? as usize;
    ceiling::within(size, MAX_FRAME, "Xmip reads in one frame")?;
    let with_end = size
        .checked_add(1)
        .ok_or_else(|| protocol_error(format!("a frame size past what Xmip counts, {size}")))?;
    let mut payload = net::read::exact(reader, with_end, "a frame payload")?;
    if payload.pop() != Some(FRAME_END) {
        return Err(protocol_error("a frame that does not end in 0xCE"));
    }
    Ok(Some(Frame {
        kind,
        channel,
        payload,
    }))
}

/// `length` as the prefix `T` that counts it on the wire, or the refusal: a
/// prefix that says other than the bytes after it is never written, and a
/// short string is never cut. `field` names what is counted.
///
/// # Errors
/// Where `length` is more than `T` holds.
#[expect(
    clippy::map_err_ignore,
    reason = "a TryFromIntError says only that the length did not fit, which the message says \
              with the length"
)]
pub(crate) fn prefix<T: TryFrom<usize>>(length: usize, field: &str) -> Result<T> {
    T::try_from(length).map_err(|_| {
        protocol_error(format!(
            "{field} of {length} bytes is more than its length prefix holds"
        ))
    })
}

/// AMQP's own shapes, read off codec's cursor in the order a method
/// defines them. Octets, shorts, longs and long longs are the cursor's
/// `byte`, `u16_be`, `u32_be` and `u64_be`.
pub trait Amqp<'a> {
    /// A short string — an octet of length, then the bytes — as text.
    ///
    /// # Errors
    /// Where the payload has run out or the bytes are not UTF-8.
    fn short_string(&mut self) -> Result<String>;

    /// A long string — a long of length, then the bytes — as bytes.
    ///
    /// # Errors
    /// Where the payload has run out.
    fn long_string(&mut self) -> Result<&'a [u8]>;

    /// A field table, skipped: Xmip reads none of what a broker puts in
    /// its server properties, and skipping it is the whole of the need.
    ///
    /// # Errors
    /// Where the payload has run out.
    fn skip_table(&mut self) -> Result<()>;
}

impl<'a> Amqp<'a> for Cursor<'a> {
    fn short_string(&mut self) -> Result<String> {
        let length = usize::from(self.byte()?);
        text(self.take(length)?)
    }

    fn long_string(&mut self) -> Result<&'a [u8]> {
        let length = self.u32_be()? as usize;
        Ok(self.take(length)?)
    }

    fn skip_table(&mut self) -> Result<()> {
        let length = self.u32_be()? as usize;
        Ok(self.skip(length)?)
    }
}

/// AMQP's own shapes, written beside codec's [`ByteWriter`]; every method
/// returns the buffer so calls chain with the writer's, each length only
/// where it fits its prefix ([`prefix`]).
pub trait AmqpWrite {
    /// A short string: an octet of length, then the bytes.
    ///
    /// # Errors
    /// A string longer than 255 bytes: it is refused, never cut.
    fn short_string(&mut self, value: &str) -> Result<&mut Self>;

    /// A long string: a long of length, then the bytes.
    ///
    /// # Errors
    /// More bytes than a long counts.
    fn long_string(&mut self, value: &[u8]) -> Result<&mut Self>;

    /// An empty field table — a long zero. [`table`] reads the ones a
    /// broker sends.
    fn empty_table(&mut self) -> &mut Self;

    /// A field table of long-string values: the properties each side
    /// presents.
    ///
    /// # Errors
    /// A key longer than a short string holds, or a value or the table
    /// longer than a long counts.
    fn string_table(&mut self, entries: &[(&str, &str)]) -> Result<&mut Self>;
}

impl AmqpWrite for Vec<u8> {
    fn short_string(&mut self, value: &str) -> Result<&mut Self> {
        Ok(self
            .byte(prefix(value.len(), "a short string")?)
            .bytes(value.as_bytes()))
    }

    fn long_string(&mut self, value: &[u8]) -> Result<&mut Self> {
        Ok(self
            .u32_be(prefix(value.len(), "a long string")?)
            .bytes(value))
    }

    fn empty_table(&mut self) -> &mut Self {
        self.u32_be(0)
    }

    fn string_table(&mut self, entries: &[(&str, &str)]) -> Result<&mut Self> {
        let mut inner = Vec::new();
        for (key, value) in entries {
            inner
                .short_string(key)?
                .byte(b'S')
                .long_string(value.as_bytes())?;
        }
        self.long_string(&inner)
    }
}

fn text(bytes: &[u8]) -> Result<String> {
    str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|unread| protocol_error(format!("a string that is not UTF-8: {unread}")))
}

/// A field table's common types, read as text so a diagnostic can print
/// them: `S` long string, `I` long int, `t` boolean, `F` nested table, `V`
/// nothing. Anything else ends the reading, because the length of an
/// unknown type is unknown.
///
/// # Errors
/// Where the table ends mid-value.
pub fn table(bytes: &[u8]) -> Result<Vec<(String, String)>> {
    let mut cursor = Cursor::new(bytes);
    let mut pairs = Vec::new();
    while !cursor.is_empty() {
        let key = cursor.short_string()?;
        let value = match cursor.byte()? {
            b'S' => text(cursor.long_string()?)?,
            b'I' => cursor.i32_be()?.to_string(),
            b't' => (cursor.byte()? != 0).to_string(),
            b'F' => format!("{:?}", table(cursor.long_string()?)?),
            b'V' => String::new(),
            _ => break,
        };
        pairs.push((key, value));
    }
    Ok(pairs)
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn a_frame_round_trips_through_its_envelope() {
        let frame = Frame::new(Kind::Method, 1, vec![0, 10, 0, 11]);
        let bytes = frame.encode().expect("framed");
        assert_eq!(bytes[0], 1);
        assert_eq!(&bytes[1..3], &[0, 1]);
        assert_eq!(&bytes[3..7], &[0, 0, 0, 4]);
        assert_eq!(*bytes.last().expect("frame end"), FRAME_END);
        let back = read_frame(&mut bytes.as_slice())
            .expect("read")
            .expect("one");
        assert_eq!(back, frame);
        assert_matches!(read_frame(&mut &b""[..]).expect("closed"), None);
        assert_eq!(Kind::of(8), Some(Kind::Heartbeat));
        assert_eq!(Kind::Body.octet(), 3);
    }

    #[test]
    fn what_is_not_amqp_is_refused() {
        assert_matches!(
            read_frame(&mut &b"AMQP\x00\x00\x09\x01"[..]),
            Err(_),
            "type"
        );
        let mut bad_end = Frame::new(Kind::Body, 1, vec![7]).encode().expect("framed");
        *bad_end.last_mut().expect("last") = 0;
        assert_matches!(read_frame(&mut bad_end.as_slice()), Err(_), "frame end");
        let huge = [3u8, 0, 1, 0xFF, 0xFF, 0xFF, 0xFF];
        assert_matches!(read_frame(&mut &huge[..]), Err(_), "over the limit");
        let short = [1u8, 0, 1, 0, 0, 0, 4, 0];
        assert_matches!(read_frame(&mut &short[..]), Err(_), "ends mid-payload");
    }

    /// Every primitive and every one of AMQP's own shapes, written.
    fn values() -> Result<Vec<u8>> {
        let mut out = Vec::new();
        out.byte(7)
            .u16_be(4096)
            .u32_be(131_072)
            .u64_be(u64::MAX)
            .short_string("orders")?
            .long_string(b"a longer one")?
            .empty_table();
        Ok(out)
    }

    #[test]
    fn every_value_encoding_round_trips() {
        let out = values().expect("written");
        let mut cursor = Cursor::new(&out);
        assert_eq!(cursor.byte().expect("octet"), 7);
        assert_eq!(cursor.u16_be().expect("short"), 4096);
        assert_eq!(cursor.u32_be().expect("long"), 131_072);
        assert_eq!(cursor.u64_be().expect("longlong"), u64::MAX);
        assert_eq!(cursor.short_string().expect("short string"), "orders");
        assert_eq!(cursor.long_string().expect("long string"), b"a longer one");
        cursor.skip_table().expect("table");
        assert!(cursor.is_empty());
        let error = cursor.long_string().expect_err("nothing left");
        assert!(error.message.contains("runs past"), "{}", error.message);
        assert!(!error.retryable);
    }

    #[test]
    fn a_length_more_than_its_prefix_holds_is_refused_and_nothing_written() {
        let mut out = Vec::new();
        let fits = "x".repeat(255);
        assert_eq!(out.short_string(&fits).expect("fits").len(), 256);
        out.clear();
        let error = out
            .short_string(&"x".repeat(256))
            .expect_err("over what an octet counts");
        assert!(
            error.message.contains("a short string of 256 bytes"),
            "{error}"
        );
        assert!(!error.retryable);
        assert!(
            out.is_empty(),
            "no prefix that says other than what follows"
        );
        let error = prefix::<u32>(usize::MAX, "a long string").expect_err("over a long");
        assert!(error.message.contains("length prefix"), "{error}");
    }

    /// A field table as a broker sends one: a long string, a long int, a
    /// nested table and a void.
    fn broker_table() -> Result<Vec<u8>> {
        let mut inner = Vec::new();
        inner.short_string("publish")?.byte(b't').byte(1);
        let mut out = Vec::new();
        out.short_string("product")?
            .byte(b'S')
            .long_string(b"RabbitMQ")?
            .short_string("channel_max")?
            .byte(b'I')
            .i32_be(2047)
            .short_string("capabilities")?
            .byte(b'F')
            .long_string(&inner)?
            .short_string("nothing")?
            .byte(b'V');
        Ok(out)
    }

    #[test]
    fn a_field_table_reads_the_types_a_broker_sends() {
        let out = broker_table().expect("written");
        let pairs = table(&out).expect("table");
        assert_eq!(pairs[0], ("product".into(), "RabbitMQ".into()));
        assert_eq!(pairs[1], ("channel_max".into(), "2047".into()));
        assert!(pairs[2].1.contains("publish"));
        assert_eq!(pairs[3], ("nothing".into(), String::new()));
        let mut unknown = Vec::new();
        unknown.short_string("x").expect("written").byte(b'?');
        assert_eq!(table(&unknown).expect("stops"), [] as [(String, String); 0]);
        let mut written = Vec::new();
        written
            .string_table(&[("product", "xmip")])
            .expect("written");
        let written = Cursor::new(&written).long_string().expect("table");
        assert_eq!(
            table(written).expect("read back"),
            vec![("product".to_string(), "xmip".to_string())]
        );
    }
}

//! The content a publish or a delivery carries: a header frame that says
//! how long the body is and what its properties are, then the body frames
//! it announces, each within the frame size the connection settled on.
//!
//! Only the basic class carries content here, and of the fourteen
//! properties a header may carry Xmip writes and reads four:
//! content-type, the headers field table, delivery-mode and message-id
//! ([`Properties`]). The rest are skipped when read and never written.
//! message-id carries a keyed send's deduplication key, since 2026-10-04. The
//! headers table is where the event capability's wire event attributes
//! travel (`event_wire.rs`); until 2026-09-26 a header said only
//! `application/octet-stream` and delivery-mode, and nothing of what a
//! delivery's header said was read.

use std::io::BufRead;

use codec::cursor::Cursor;
use codec::writer::ByteWriter;
use net::MAX_BODY;
use net::ceiling;
use transport::error::{Result, protocol_error};

use crate::wire::{Amqp, AmqpWrite, Frame, Kind, prefix, put_frame, read_frame, table};

/// The class a content header names.
const CLASS_BASIC: u16 = 60;
/// The property flags, first bit highest: content-type is bit 15,
/// content-encoding 14, headers 13, delivery-mode 12.
const HAS_CONTENT_TYPE: u16 = 1 << 15;
const HAS_CONTENT_ENCODING: u16 = 1 << 14;
const HAS_HEADERS: u16 = 1 << 13;
const HAS_DELIVERY_MODE: u16 = 1 << 12;
/// priority 11, correlation-id 10, reply-to 9, expiration 8: skipped when
/// read, to reach message-id, bit 7.
const HAS_PRIORITY: u16 = 1 << 11;
const HAS_CORRELATION_ID: u16 = 1 << 10;
const HAS_REPLY_TO: u16 = 1 << 9;
const HAS_EXPIRATION: u16 = 1 << 8;
const HAS_MESSAGE_ID: u16 = 1 << 7;
/// timestamp 6 and type 5: skipped when read, to reach user-id, bit 4, which
/// the broker validates against the connection's login.
const HAS_TIMESTAMP: u16 = 1 << 6;
const HAS_TYPE: u16 = 1 << 5;
const HAS_USER_ID: u16 = 1 << 4;
/// delivery-mode 1: the broker may keep the message in memory only.
const TRANSIENT: u8 = 1;
/// delivery-mode 2: the broker writes the message to disk.
const PERSISTENT: u8 = 2;
/// What a Stream is published as: bytes.
const OCTETS: &str = "application/octet-stream";

/// How a broker keeps a message: its delivery-mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DeliveryMode {
    /// delivery-mode 1: the broker may keep it in memory only.
    #[default]
    Transient,
    /// delivery-mode 2: the broker writes it to disk.
    Persistent,
}

/// The properties of one message that Xmip writes and reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Properties {
    pub content_type: Option<String>,
    /// The headers field table, each value as text: written as long
    /// strings, read from the types [`table`] reads.
    pub headers: Vec<(String, String)>,
    pub delivery_mode: DeliveryMode,
    /// The message-id: a keyed send's deduplication key, the Journey's
    /// identifier, which a consumer or a deduplicating broker plugin
    /// recognizes a repeated publish by.
    pub message_id: Option<String>,
    /// The user-id: who published it, as the broker validated it against the
    /// publisher's login. Read, never written: Xmip does not claim one.
    pub user_id: Option<String>,
}

impl Properties {
    /// A Stream's: bytes, kept as `delivery_mode` says, no headers.
    #[must_use]
    pub fn octets(delivery_mode: DeliveryMode) -> Self {
        Self {
            content_type: Some(OCTETS.to_string()),
            headers: Vec::new(),
            delivery_mode,
            message_id: None,
            user_id: None,
        }
    }

    /// These properties, with `key` as the message-id where there is one.
    #[must_use]
    pub fn keyed(self, key: Option<&str>) -> Self {
        Self {
            message_id: key.map(str::to_string),
            ..self
        }
    }

    /// The property flags and the properties, as a content header writes
    /// them after the body size.
    ///
    /// # Errors
    /// A content type or message-id longer than a short string holds, or
    /// headers longer than a long counts.
    fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        let mut flags = HAS_DELIVERY_MODE;
        if self.content_type.is_some() {
            flags |= HAS_CONTENT_TYPE;
        }
        if !self.headers.is_empty() {
            flags |= HAS_HEADERS;
        }
        if self.message_id.is_some() {
            flags |= HAS_MESSAGE_ID;
        }
        out.u16_be(flags);
        if let Some(content_type) = &self.content_type {
            out.short_string(content_type)?;
        }
        if !self.headers.is_empty() {
            let entries: Vec<(&str, &str)> = self
                .headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect();
            out.string_table(&entries)?;
        }
        out.byte(match self.delivery_mode {
            DeliveryMode::Transient => TRANSIENT,
            DeliveryMode::Persistent => PERSISTENT,
        });
        if let Some(message_id) = &self.message_id {
            out.short_string(message_id)?;
        }
        Ok(())
    }

    /// The properties a content header carries after its body size.
    fn read(cursor: &mut Cursor<'_>) -> Result<Self> {
        let flags = cursor.u16_be()?;
        let mut properties = Self::default();
        if flags & HAS_CONTENT_TYPE != 0 {
            properties.content_type = Some(cursor.short_string()?);
        }
        if flags & HAS_CONTENT_ENCODING != 0 {
            cursor.short_string()?;
        }
        if flags & HAS_HEADERS != 0 {
            properties.headers = table(cursor.long_string()?)?;
        }
        if flags & HAS_DELIVERY_MODE != 0 && cursor.byte()? == PERSISTENT {
            properties.delivery_mode = DeliveryMode::Persistent;
        }
        if flags & HAS_PRIORITY != 0 {
            cursor.byte()?;
        }
        for skipped in [HAS_CORRELATION_ID, HAS_REPLY_TO, HAS_EXPIRATION] {
            if flags & skipped != 0 {
                cursor.short_string()?;
            }
        }
        if flags & HAS_MESSAGE_ID != 0 {
            properties.message_id = Some(cursor.short_string()?);
        }
        if flags & HAS_TIMESTAMP != 0 {
            cursor.u64_be()?;
        }
        if flags & HAS_TYPE != 0 {
            cursor.short_string()?;
        }
        if flags & HAS_USER_ID != 0 {
            properties.user_id = Some(cursor.short_string()?);
        }
        Ok(properties)
    }
}

/// Append the frames that carry `body` on `channel` to `out`: a content
/// header saying its size and its `properties`, then body frames that fit
/// `frame_max` with their envelope, each written from where the body is
/// held.
///
/// # Errors
/// A body longer than its long-long size holds, or properties longer than
/// their prefixes hold.
pub fn put(
    out: &mut Vec<u8>,
    channel: u16,
    properties: &Properties,
    body: &[u8],
    frame_max: usize,
) -> Result<()> {
    let mut header = Vec::with_capacity(40);
    header
        .u16_be(CLASS_BASIC)
        .u16_be(0)
        .u64_be(prefix(body.len(), "a body")?);
    properties.write(&mut header)?;
    // A frame's envelope is eight bytes; a frame size below that still
    // carries a byte a frame, so the body always ends.
    let chunk = frame_max.saturating_sub(8).max(1);
    // The header, the body and an envelope a frame, at most one more than
    // the whole chunks: reserved once.
    let frames = body
        .len()
        .checked_div(chunk)
        .unwrap_or_default()
        .saturating_add(2);
    out.reserve(
        header
            .len()
            .saturating_add(body.len())
            .saturating_add(frames.saturating_mul(8)),
    );
    put_frame(out, Kind::Header, channel, &header)?;
    for part in body.chunks(chunk) {
        put_frame(out, Kind::Body, channel, part)?;
    }
    Ok(())
}

/// The content that follows a publish or a deliver: the properties and
/// the size the header announces, then that many bytes of body frames.
///
/// # Errors
/// A header that is not there or ends inside its properties, a body over
/// [`MAX_BODY`], or one that broke off.
pub fn read(reader: &mut impl BufRead) -> Result<(Properties, Vec<u8>)> {
    let (properties, size) = match read_frame(reader)? {
        Some(frame) if frame.kind == Kind::Header => header_of(&frame)?,
        _ => return Err(protocol_error("content without its header")),
    };
    ceiling::within(size, MAX_BODY, "Xmip reads in one body")?;
    // The size is the peer's word: what is held grows with the body frames
    // as they arrive, never to a size claimed before a byte of it was sent.
    let mut body = Vec::new();
    while body.len() < size {
        match read_frame(reader)? {
            Some(frame) if frame.kind == Kind::Body => body.extend_from_slice(&frame.payload),
            Some(frame) if frame.kind == Kind::Heartbeat => {}
            _ => return Err(protocol_error("a body that broke off")),
        }
    }
    Ok((properties, body))
}

/// The properties and the body size a content header announces, after its
/// class and weight.
fn header_of(frame: &Frame) -> Result<(Properties, usize)> {
    let mut cursor = Cursor::new(&frame.payload);
    cursor.u16_be()?;
    cursor.u16_be()?;
    let size = cursor.u64_be()?;
    #[expect(
        clippy::map_err_ignore,
        reason = "a TryFromIntError says only that the size did not fit, which the message says \
                  with the size"
    )]
    let size = usize::try_from(size)
        .map_err(|_| protocol_error(format!("a body of {size} bytes, too long to hold")))?;
    Ok((Properties::read(&mut cursor)?, size))
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use crate::method::basic_ack;

    fn wire(frames: &[Frame]) -> Vec<u8> {
        frames
            .iter()
            .flat_map(|frame| frame.encode().expect("framed"))
            .collect()
    }

    /// The frames [`put`] writes for `body` on channel 1, read back.
    fn framed(properties: &Properties, body: &[u8], frame_max: usize) -> Result<Vec<Frame>> {
        let mut out = Vec::new();
        put(&mut out, 1, properties, body, frame_max)?;
        let mut written = out.as_slice();
        let mut frames = Vec::new();
        while let Some(frame) = read_frame(&mut written)? {
            frames.push(frame);
        }
        Ok(frames)
    }

    #[test]
    fn content_is_a_header_and_the_body_frames_it_announces() {
        let body = vec![0x2a; 1000];
        let kept = Properties::octets(DeliveryMode::Persistent);
        let frames = framed(&kept, &body, 408).expect("framed");
        assert_eq!(frames.len(), 4, "a header and three bodies of 400");
        assert_eq!(frames[0].kind, Kind::Header);
        assert_eq!(&frames[0].payload[..4], &[0, 60, 0, 0]);
        assert_eq!(&frames[0].payload[4..12], &1000u64.to_be_bytes());
        let flags = HAS_CONTENT_TYPE | HAS_DELIVERY_MODE;
        assert_eq!(&frames[0].payload[12..14], &flags.to_be_bytes());
        assert_eq!(*frames[0].payload.last().expect("mode"), PERSISTENT);
        assert_eq!(frames[1].payload.len(), 400);
        let (properties, taken) = read(&mut wire(&frames).as_slice()).expect("content");
        assert_eq!((properties, taken), (kept, body));
        let memory = Properties::octets(DeliveryMode::Transient);
        let empty = framed(&memory, b"", 16).expect("framed");
        assert_eq!(empty.len(), 1, "an empty body is a header alone");
        assert_eq!(*empty[0].payload.last().expect("mode"), TRANSIENT);
        let (_, body) = read(&mut wire(&empty).as_slice()).expect("empty");
        assert_eq!(body, [] as [u8; 0]);
    }

    #[test]
    fn the_content_type_and_the_headers_table_travel_with_the_body() {
        let properties = Properties {
            content_type: Some("application/cloudevents+json; charset=UTF-8".to_string()),
            headers: vec![
                ("cloudEvents_id".to_string(), "a b%".to_string()),
                (
                    "cloudEvents_type".to_string(),
                    "se.xmip.send.failure".to_string(),
                ),
            ],
            delivery_mode: DeliveryMode::Persistent,
            message_id: Some("0b6f5a52-7c1e-4d0a-9a4e-3f1d2c8b9e70".to_string()),
            user_id: None,
        };
        let frames = framed(&properties, b"{}", 4096).expect("framed");
        let (taken, body) = read(&mut wire(&frames).as_slice()).expect("content");
        assert_eq!((taken, body), (properties, b"{}".to_vec()));
        let bare = Properties::default();
        let sent = framed(&bare, b"x", 64).expect("framed");
        let (taken, _) = read(&mut wire(&sent).as_slice()).expect("bare");
        assert_eq!(taken, bare, "no content type, no headers, transient");
        let named =
            Properties::octets(DeliveryMode::Persistent).keyed(Some("k".repeat(256).as_str()));
        let error = framed(&named, b"x", 64).expect_err("a message-id of 256 bytes");
        assert!(error.message.contains("a short string of 256"), "{error}");
    }

    #[test]
    fn what_is_not_content_is_refused() {
        let method = wire(&[basic_ack(1).frame(1)]);
        assert_matches!(read(&mut method.as_slice()), Err(_), "no header");
        let kept = Properties::octets(DeliveryMode::Persistent);
        let framed = framed(&kept, b"abc", 16).expect("framed");
        let cut = wire(&framed[..1]);
        assert_matches!(read(&mut cut.as_slice()), Err(_), "broke off");
        let mut huge = Vec::new();
        huge.u16_be(CLASS_BASIC)
            .u16_be(0)
            .u64_be(u64::MAX)
            .u16_be(0);
        let bytes = wire(&[Frame::new(Kind::Header, 1, huge)]);
        assert_matches!(read(&mut bytes.as_slice()), Err(_), "over the limit");
        let mut short = Vec::new();
        short
            .u16_be(CLASS_BASIC)
            .u16_be(0)
            .u64_be(0)
            .u16_be(HAS_HEADERS);
        let bytes = wire(&[Frame::new(Kind::Header, 1, short)]);
        assert_matches!(
            read(&mut bytes.as_slice()),
            Err(_),
            "headers announced, not there"
        );
    }

    #[test]
    fn a_delivery_says_who_published_it_in_its_user_id() {
        // AMQP 0-9-1, basic properties: timestamp and type are passed over
        // to reach the user-id the broker validated.
        let mut header = Vec::new();
        header.u16_be(HAS_TIMESTAMP | HAS_TYPE | HAS_USER_ID);
        header.u64_be(1_700_000_000);
        header.short_string("order").expect("type");
        header.short_string("c1").expect("user-id");
        let properties = Properties::read(&mut Cursor::new(&header)).expect("read");
        assert_eq!(properties.user_id.as_deref(), Some("c1"));
    }
}

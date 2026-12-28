# xmip-core-transport-amqp

AMQP 0-9-1 (Advanced Message Queuing Protocol) transport, the protocol of RabbitMQ and its kin on port 5672: one `basic.publish` or `basic.deliver` is one Stream, the exchange and routing key kept beside it. A Receive Location declares its queue and consumes it; a Send Location publishes to an exchange under a routing key. `Session`, one client's worth of broker on one channel, is the far end the tests and the System Tests stand up; no Location accepts clients itself. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

This is the one AMQP 0-9-1 in the estate: `wire` (the frame, and AMQP's own value encodings — short string, long string, field table — as the `Amqp` and `AmqpWrite` traits over [xmip-core-library-codec](https://github.com/xmip-io/xmip-core-library-codec)'s byte cursor and writer), `method`, `content` (the header and body frames), `client`, `session` (the far end a test or the System Tests stand up in place of a broker), `publisher` (the connection a send publishes on) and `presenting` (who a Location logs in as). [xmip-core-transport-rabbitmq](https://github.com/xmip-io/xmip-core-transport-rabbitmq) carries no transport of its own: its `RabbitMqTransport` is one `AmqpTransport` in RabbitMQ's idiom (since 2026-12-10) — it speaks for `rabbitmq` (`AmqpTransport::speaking_for`), declares the queue it publishes to through the default exchange before a connection's first publish there (`AmqpTransport::declaring`, `publisher::Declaring::Queue`), and keeps its own targets and origin URIs around `AmqpTransport::publish_to`, `AmqpTransport::received` and `AmqpTransport::taken`.

## Sending and receiving

A Send Location publishes on a connection kept per broker (`transport::Pool`), its channel in confirm mode, and a publish returns once the broker confirms it. It publishes through the exchange and under the routing key its `exchange` and `routing_key` settings name, on the broker its address names (`Configured::own_target` is `transport::destination::OWN`, read through `transport::destination::named`). A target naming another still wins: `order.cancelled`, or `amqp://host:5672/orders/order.cancelled` (ADR-0064, amendment 2026-11-10).

A Receive Location declares and consumes its queue once, on its first receive, and the consumer stays attached between receives; each receive hands on one delivery, at once where it has come, and waits only where none has: for the timeout where one is set, and until the node stops where none is (`Client::consuming`, `Client::next_delivery`, `transport::Pool::delivered`). A consumer the broker closed is replaced. A delivery's user-id, which the broker validated against the publisher's login, travels to the identity gates under `context::property::AMQP_USER_ID`.

## Acknowledgement

A delivery is acknowledged after the runtime's whole receive cycle, never on its own (the consumer does not use `no-ack`). `acknowledging` writes, on the consumer that received it:

- **Accepted**: `basic.ack`.
- **Refused**: `basic.reject` without requeue, so the broker drops it, or dead-letters it where the queue names a dead-letter exchange, and never delivers it again.
- **Failed**: `basic.reject` with requeue, so the broker delivers it again.

A delivery tag names a delivery on one channel only, so where the broker closed that consumer meanwhile no other is opened: the broker requeued every delivery that consumer had not answered, and delivers it again. An answer is one method frame on the kept connection; the broker sends nothing back for it. `Session` reports a reject as `Event::Rejected`. The `rabbitmq` technology acknowledges with the same function.

A node that dies after its Ledger has the Message and before the broker has its answer is delivered it again, so a receive is at least once: the message-id is the publisher's choice, not the broker's, and is no record of what was received (`Arrived::with_record`). Until 2026-12-25 it was, and a second message under an id already seen was acknowledged and lost.

## Properties, publisher confirms, and the event capability's wire events

A content header carries the basic class's properties (`content::Properties`): content-type, the headers field table, delivery-mode and message-id are written by a publish and read off a publish or a delivery (`Publish::properties`, `Delivery::properties`); user-id is read, never written. The other properties are skipped when read. A publish goes out as one write: method, header and body frames together.

Publisher confirms (`confirm`): `Client::publish_confirmed` puts the channel in confirm mode and returns once the broker's `basic.ack` names the publish; a `basic.nack` is a retryable failure. A `Session` confirms every publish on a channel in confirm mode, and nacks the first few where told to (`Session::nacking`).

On them rides the event capability (ADR-0065 clause 3): `event_wire::EventWire` implements [xmip-core-event](https://github.com/xmip-io/xmip-core-event)'s `Wire`, and the AMQP protocol binding's rules are here, `event_wire::AmqpEventRules` (ADR-0065, amendment 2026-11-14): `cloudEvents_` names, matched exactly, and `cloudEvents:`, the prefix before version 1.0.2 of the Event wire form, read too. The wire answers them (`Wire::rules`), the event crate writes either mode over them, once, and the wire publishes what was written, persistent and confirmed: the content type in the content-type property and the `cloudEvents_` attributes in the **headers field table**. The Event wire form's AMQP binding is written for AMQP 1.0, where the attributes are application-properties; AMQP 0-9-1 has none, and its headers table is where an application's own named values go, so it is their equivalent here, the names and the prefix unchanged.

The identity presented for a Party is the one its `Exchange` is configured with (`Exchange::presenting`; ADR-0019 clause 3): the transport capability's `Login` and the virtual host. The connections to each Party are the capability's `Pool`, kept between events; one that fails is replaced and the event published again. `event_wire::carried` is the read side: a delivery's properties and body, as `AmqpEventRules` reads a `WireEvent` from. `tests/measured` times a publish to its receipt at the far end, round by round beside a plain wake, and keeps the fastest of five (`xcore::latency::Rounds`): under a millisecond beyond its two wakes, and this process's processor time across it under a millisecond beyond the plain wake's.

## The deduplication key

A keyed send (`Outgoing::key`) carries the Journey's identifier as the message-id basic property (`content::Properties::message_id`, flag bit 7, after delivery-mode), the same on every attempt on one Journey. An AMQP 0-9-1 broker does not drop a repeated publish by it; a consumer, or a broker's deduplication plugin, recognizes the repeat by its message-id. An unkeyed `send` sets none.

## Security

- **The wire.** Where `tls` is on, the connection Xmip makes is in Xmip's own TLS (Transport Layer Security, `xmip-core-library-tls`) from its first byte, the server's certificate checked against the system's trust store for `tls_name`, or the address's host, before the login is said. It is in the clear when `tls` is left out, and so is a loopback's far end, `Session`.
- **What it presents.** A PLAIN login, on a send and on a receive alike (`Configured::FRAMES`, `Login`): a user and a password, with the virtual host, kept in `presenting::Presenting`, which the `rabbitmq` technology keeps its own in too. Its password is the Location's own `secret` as held, beside the `user` setting, or else a Party's `password` identity (ADR-0019 clause 3), the login then the identity's user and the password as [xmip-core-authenticate-password](https://github.com/xmip-io/xmip-core-authenticate-password)'s presenter says it (`transport::presenting::logged_in`). The service links that presenter wherever it links amqp or rabbitmq (ADR-0019, amendment 2026-12-05). It is read as each connection opens, never per Message on a kept one (ADR-0019, amendment 2026-11-25). A Location naming no secret presents its `user` with an empty password; one naming no `user` logs in as the broker's default guest; one naming its own secret and no `user` is refused as the node starts. The far end `Session` admits only the login it is given, closing with 403 `ACCESS_REFUSED`.
- **Not spoken yet.** The SASL (Simple Authentication and Security Layer) mechanism `EXTERNAL`, by which a client's certificate logs it in (open problem 278).

## The declaration

`src/declaration.rs` declares the settings and the scheme, `amqp`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). `user` and the name `virtual_host` are `presenting`'s, built with the declaration, and `rabbitmq` declares them from there too.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `queue` | receive | required | the queue declared and consumed |
| `exchange` | send | optional | the exchange published to; the broker's default when left out |
| `routing_key` | send | optional | the routing key where a target names none |
| `virtual_host` | both | optional | the broker's virtual host; its default when left out |
| `user` | both | optional | the user the PLAIN login presents; guest when left out |
| `persistent` | send | on | the broker keeps each message on storage through its restart (delivery mode 2); off, a restart loses what no consumer took |
| `tls` | both | off | connect in Xmip's TLS, the server's certificate checked against the system's trust store before anything is presented |
| `tls_name` | both | optional | the name the server's certificate is checked for; the address's host when left out |
| `timeout` | both | optional | how long a stalled peer or a quiet broker is waited on |

## Not built yet

- Transactions.
- AMQP 1.0, a different protocol under the same name.

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.

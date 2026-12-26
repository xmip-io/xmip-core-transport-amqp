//! A keyed send carries its deduplication key as the message's
//! message-id property, the same on every attempt on one Journey; an
//! unkeyed send carries none. A received one is the publisher's, never a record
//! of what was received: two publishers may choose the same.

use std::thread;

use transport::Transport;
use xmip_core_transport_amqp::{AmqpTransport, Event};

/// A Journey's identifier, as the runtime hands it.
const KEY: &str = "0b6f5a52-7c1e-4d0a-9a4e-3f1d2c8b9e70";

#[test]
fn a_keyed_publish_carries_the_journey_id_as_its_message_id_on_every_attempt() {
    let far_end = AmqpTransport::loopback();
    let (listener, address) = far_end.bind().expect("bound");
    let sender = thread::spawn(move || {
        let near = AmqpTransport::loopback();
        let target = format!("amqp://{address}/probe/probe");
        near.send_from(&target, transport::Outgoing::held(b"order").keyed(KEY))?;
        near.send_from(&target, transport::Outgoing::held(b"order").keyed(KEY))?;
        near.send(&target, b"order")
    });
    let mut session = far_end.accept_one(&listener).expect("accepted");
    let heard: Vec<Option<String>> = (0..3)
        .map(|_| {
            let publish = session.next_publish().expect("read").expect("published");
            assert_eq!(publish.body, b"order");
            publish.properties.message_id
        })
        .collect();
    sender.join().expect("sender").expect("sent");
    let key = Some(KEY.to_string());
    assert_eq!(heard, [key.clone(), key, None]);
}

#[test]
fn two_messages_one_publisher_named_alike_are_two_arrivals_and_neither_a_record() {
    let far_end = AmqpTransport::loopback();
    let (listener, address) = far_end.bind().expect("bound");
    let receiver = thread::spawn(move || {
        let near = AmqpTransport::new(address, "orders", "order.placed", "orders.in");
        (0..2)
            .map(|_| {
                let arrived = near.receive().expect("received").remove(0);
                let record = arrived.source_record();
                (arrived.taken().expect("taken").bytes, record)
            })
            .collect::<Vec<_>>()
    });
    let mut session = far_end.accept_one(&listener).expect("accepted");
    let consuming = Some(Event::Consuming("orders.in".into()));
    while session.next_event().expect("subscribed") != consuming {}
    for body in [&b"first"[..], b"second"] {
        session
            .deliver_under("orders.in", body, Some("order"))
            .expect("delivered");
    }
    let heard = receiver.join().expect("received");
    assert_eq!(
        heard,
        [(b"first".to_vec(), None), (b"second".to_vec(), None)]
    );
}

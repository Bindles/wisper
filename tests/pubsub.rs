use std::sync::{Arc, Mutex};

use wisper::{Event, Publisher, Registry};

#[derive(Clone, Debug, PartialEq, Eq)]
enum OrderEvent {
    Created(u32),
    Cancelled(u32),
}

impl Event for OrderEvent {
    fn name(&self) -> &'static str {
        match self {
            Self::Created(_) => "order.created",
            Self::Cancelled(_) => "order.cancelled",
        }
    }
}

#[derive(Default)]
struct Log {
    created: Vec<u32>,
    cancelled: Vec<u32>,
    subscribed: Vec<u32>,
}

type LogRef = Arc<Mutex<Log>>;

#[test]
fn local_listeners_receive_matching_events() {
    let log = LogRef::default();
    let publisher = Publisher::new();
    publisher.on("order.created", {
        let log = Arc::clone(&log);
        move |event: &OrderEvent| {
            if let OrderEvent::Created(id) = event {
                log.lock().expect("log lock").created.push(*id);
            }
        }
    });
    publisher.subscribe({
        let log = Arc::clone(&log);
        move |event: &OrderEvent| match event {
            OrderEvent::Created(id) | OrderEvent::Cancelled(id) => {
                log.lock().expect("log lock").subscribed.push(*id);
            }
        }
    });

    assert_eq!(publisher.publish(&OrderEvent::Created(7)), 2);
    assert_eq!(publisher.publish(&OrderEvent::Cancelled(7)), 1);

    let log = log.lock().expect("log lock");
    assert_eq!(log.created, vec![7]);
    assert!(log.cancelled.is_empty());
    assert_eq!(log.subscribed, vec![7, 7]);
}

#[test]
fn unsubscribe_removes_one_listener() {
    let hits = Arc::new(Mutex::new(0_u32));
    let publisher = Publisher::new();
    let id = publisher.on("order.created", {
        let hits = Arc::clone(&hits);
        move |_event: &OrderEvent| *hits.lock().expect("hits lock") += 1
    });
    assert_eq!(publisher.listener_count(), 1);
    assert_eq!(publisher.publish(&OrderEvent::Created(1)), 1);
    assert!(publisher.unsubscribe(id));
    assert!(!publisher.unsubscribe(id));
    assert_eq!(publisher.listener_count(), 0);
    assert_eq!(publisher.publish(&OrderEvent::Created(2)), 0);
    assert_eq!(*hits.lock().expect("hits lock"), 1);
}

#[test]
fn global_listeners_hear_every_attached_publisher() {
    let registry = Arc::new(Registry::<OrderEvent>::new());
    let log = LogRef::default();
    registry.on("order.created", {
        let log = Arc::clone(&log);
        move |event: &OrderEvent| {
            if let OrderEvent::Created(id) = event {
                log.lock().expect("log lock").created.push(*id);
            }
        }
    });
    let first = Publisher::with_global(Arc::clone(&registry));
    let second = Publisher::with_global(Arc::clone(&registry));
    let local = Publisher::new();
    assert_eq!(first.publish(&OrderEvent::Created(1)), 1);
    assert_eq!(second.publish(&OrderEvent::Created(2)), 1);
    assert_eq!(local.publish(&OrderEvent::Created(3)), 0);
    assert_eq!(registry.listener_count(), 1);
    assert_eq!(log.lock().expect("log lock").created, vec![1, 2]);
    registry.clear();
    assert_eq!(registry.listener_count(), 0);
    assert_eq!(first.publish(&OrderEvent::Created(4)), 0);
}

#[test]
fn temporary_listeners_are_removed_after_a_panic() {
    let publisher = Publisher::new();
    publisher.on("order.created", |_event: &OrderEvent| {});
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        publisher.with_listeners(|inner| {
            inner.on("order.created", |_event: &OrderEvent| {});
            assert_eq!(inner.listener_count(), 2);
            panic!("expected test panic");
        });
    }));
    assert!(result.is_err());
    assert_eq!(publisher.listener_count(), 1);
    assert_eq!(publisher.publish(&OrderEvent::Created(1)), 1);
}

#[test]
fn temporary_listeners_only_hear_events_inside_the_block() {
    let permanent = Arc::new(Mutex::new(0_u32));
    let temporary = Arc::new(Mutex::new(0_u32));
    let publisher = Publisher::new();
    publisher.on("order.created", {
        let permanent = Arc::clone(&permanent);
        move |_event: &OrderEvent| *permanent.lock().expect("permanent lock") += 1
    });
    publisher.with_listeners(|inner| {
        inner.on("order.created", {
            let temporary = Arc::clone(&temporary);
            move |_event: &OrderEvent| *temporary.lock().expect("temporary lock") += 1
        });
        assert_eq!(inner.listener_count(), 2);
        assert_eq!(inner.publish(&OrderEvent::Created(1)), 2);
    });
    assert_eq!(publisher.listener_count(), 1);
    assert_eq!(publisher.publish(&OrderEvent::Created(2)), 1);
    assert_eq!(*permanent.lock().expect("permanent lock"), 2);
    assert_eq!(*temporary.lock().expect("temporary lock"), 1);
}

# wisper

[![CI](https://github.com/Bindles/wisper/actions/workflows/ci.yml/badge.svg)](https://github.com/Bindles/wisper/actions/workflows/ci.yml)

Typed publish-subscribe with local, global and temporary listeners, for Rust.

A Rust port of the [`wisper`](https://github.com/krisleech/wisper) gem.
Part of [#rustports](https://github.com/Bindles/bindles#rust-ports-rustports).

Online: [GitHub](https://github.com/Bindles/wisper) ·
[Docs](https://bindles-rust-ports-7k5h3q.freebuff.site/docs/wisper-listeners) ·
[How and why](https://bindles-rust-ports-7k5h3q.freebuff.site/blog/wisper-listeners-how-and-why) ·
[Map](https://github.com/Bindles/bindles#rust-ports-rustports).

## Status

Version 0.1.0. One crate, no dependencies, tests on stable Rust.
The core is framework-neutral and enables `#![forbid(unsafe_code)]` and
`#![warn(missing_docs)]`.

## Rails to Rust

| wisper gem | this crate |
| --- | --- |
| `include Wisper::Publisher` and `broadcast(:event, args)` | `impl Event` and `Publisher::publish(&event)` |
| `publisher.on(:event) { \|args\| ... }` | `publisher.on("event", handler)` |
| `publisher.subscribe(listener, on: :event)` | `subscribe` or `on`, with a closure |
| `Wisper.subscribe(listener)` | `Registry::subscribe` or `Registry::on` |
| `Wisper.subscribe(listener) { ... }` | `Publisher::with_listeners` |
| `Wisper.clear` | `Registry::clear` |
| `async: true` adapters | not ported; listeners run synchronously |

## Quick start

```rust
use std::sync::Arc;
use wisper::{Event, Publisher, Registry};

enum OrderEvent {
    Created(u32),
}

impl Event for OrderEvent {
    fn name(&self) -> &'static str {
        match self {
            OrderEvent::Created(_) => "order.created",
        }
    }
}

let registry = Arc::new(Registry::new());
registry.on("order.created", |event: &OrderEvent| {
    if let OrderEvent::Created(id) = event {
        println!("global saw order {id}");
    }
});

let publisher = Publisher::with_global(Arc::clone(&registry));
publisher.on("order.created", |_event: &OrderEvent| {
    println!("local handler");
});

let delivered = publisher.publish(&OrderEvent::Created(7));
assert_eq!(delivered, 2);
```

## Delivery rules

- A local listener belongs to one `Publisher`. A global listener belongs to a
  `Registry` shared by every publisher attached to it.
- `on(name, handler)` matches one event name; `subscribe(handler)` receives
  every event.
- Local listeners run first, in registration order, then registry listeners.
- `publish` returns the number of handlers called.
- Handlers may subscribe, unsubscribe or publish. Delivery uses a snapshot of
  the handlers taken before the first call.
- `with_listeners` removes listeners added inside the block at the end;
  listeners that existed before the call stay. A drop guard still removes the
  temporary listeners during panic unwinding.

## API

`Event` has `fn name(&self) -> &'static str`. Listener closures implement
`Fn(&E) + Send + Sync + 'static`.

`Registry<E>` holds global listeners: `new`/`default`, `subscribe(handler)` for
every event, `on(name, handler)` for one event, `unsubscribe(id)`, `clear()`,
`listener_count()` and `publish(&event)`. `publish` returns the number of
handlers called.

`Publisher<E>` has `new`, `with_global(Arc<Registry<E>>)`, `subscribe`, `on`,
`unsubscribe`, `listener_count`, `publish` and `with_listeners(f)`. Local
listeners run in registration order before global listeners. `publish` clones
the handler snapshot and releases the lock before calling handlers, so handlers
may subscribe, unsubscribe or publish recursively. `SubscriptionId` is the
opaque handle returned by subscription methods and accepts `Copy`, `Clone`,
`Hash`, `Ord` and `Debug`. `with_listeners` removes temporary listeners with a
drop guard, including during panic unwinding.

## Limits

- Events are typed values. There is no method-name dispatch, no `prefix:`,
  no `with:` mapping and no regular-expression event filter.
- Delivery is synchronous on the calling thread. Async adapters such as
  wisper-sidekiq and wisper-activejob are not ported.
- Listeners cannot return a value to the publisher.
- `with_listeners` is for one publisher, not global listeners.

## Tests

```sh
cargo test
```

CI runs `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings`
and `cargo test --all-features` on every push.

## License

MIT.

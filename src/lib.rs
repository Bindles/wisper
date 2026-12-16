//! A Rust port of the [`wisper`](https://github.com/krisleech/wisper) gem.
//!
//! A [`Publisher`] broadcasts a typed event to its local listeners and to an
//! optional shared [`Registry`]. Listeners are closures. `on` subscribes to
//! one event name; `subscribe` receives every event.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeSet;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

/// An event that a publisher can broadcast.
pub trait Event {
    /// The name used by [`Publisher::on`] and [`Registry::on`].
    fn name(&self) -> &'static str;
}

type Handler<E> = Arc<dyn Fn(&E) + Send + Sync + 'static>;

/// A handle for one subscription. Pass it to `unsubscribe`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(u64);

struct Entry<E> {
    id: SubscriptionId,
    event: Option<&'static str>,
    handler: Handler<E>,
}

struct Store<E> {
    next_id: u64,
    entries: Vec<Entry<E>>,
}

impl<E> Default for Store<E> {
    fn default() -> Self {
        Self {
            next_id: 1,
            entries: Vec::new(),
        }
    }
}

impl<E> Store<E> {
    fn insert(&mut self, event: Option<&'static str>, handler: Handler<E>) -> SubscriptionId {
        let id = SubscriptionId(self.next_id);
        self.next_id += 1;
        self.entries.push(Entry { id, event, handler });
        id
    }

    fn remove(&mut self, id: SubscriptionId) -> bool {
        let before = self.entries.len();
        self.entries.retain(|entry| entry.id != id);
        self.entries.len() != before
    }

    fn matching(&self, name: &str) -> Vec<Handler<E>> {
        self.entries
            .iter()
            .filter(|entry| entry.event.is_none_or(|event| event == name))
            .map(|entry| Arc::clone(&entry.handler))
            .collect()
    }
}

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|error| error.into_inner())
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|error| error.into_inner())
}

/// Listeners that hear events from every [`Publisher`] attached to the registry.
pub struct Registry<E> {
    store: RwLock<Store<E>>,
}

impl<E: 'static> Default for Registry<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E: 'static> Registry<E> {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self {
            store: RwLock::new(Store::default()),
        }
    }

    /// Subscribes `handler` to every event.
    pub fn subscribe<F>(&self, handler: F) -> SubscriptionId
    where
        F: Fn(&E) + Send + Sync + 'static,
    {
        write(&self.store).insert(None, Arc::new(handler))
    }

    /// Subscribes `handler` to one event name.
    pub fn on<F>(&self, event: &'static str, handler: F) -> SubscriptionId
    where
        F: Fn(&E) + Send + Sync + 'static,
    {
        write(&self.store).insert(Some(event), Arc::new(handler))
    }

    /// Removes a subscription. Returns true when a listener was removed.
    pub fn unsubscribe(&self, id: SubscriptionId) -> bool {
        write(&self.store).remove(id)
    }

    /// Removes every subscription.
    pub fn clear(&self) {
        write(&self.store).entries.clear();
    }

    /// Returns the number of listeners.
    pub fn listener_count(&self) -> usize {
        read(&self.store).entries.len()
    }

    /// Delivers an event to every matching listener and returns the count.
    pub fn publish(&self, event: &E) -> usize
    where
        E: Event,
    {
        let handlers = read(&self.store).matching(event.name());
        for handler in &handlers {
            handler(event);
        }
        handlers.len()
    }
}

/// Broadcasts typed events to local listeners and an optional global registry.
pub struct Publisher<E> {
    store: RwLock<Store<E>>,
    global: Option<Arc<Registry<E>>>,
}

impl<E: 'static> Default for Publisher<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E: 'static> Publisher<E> {
    /// Creates a publisher with no global registry.
    pub fn new() -> Self {
        Self {
            store: RwLock::new(Store::default()),
            global: None,
        }
    }

    /// Creates a publisher whose events also go to `global`.
    pub fn with_global(global: Arc<Registry<E>>) -> Self {
        Self {
            store: RwLock::new(Store::default()),
            global: Some(global),
        }
    }

    /// Subscribes `handler` to every event from this publisher.
    pub fn subscribe<F>(&self, handler: F) -> SubscriptionId
    where
        F: Fn(&E) + Send + Sync + 'static,
    {
        write(&self.store).insert(None, Arc::new(handler))
    }

    /// Subscribes `handler` to one event name.
    pub fn on<F>(&self, event: &'static str, handler: F) -> SubscriptionId
    where
        F: Fn(&E) + Send + Sync + 'static,
    {
        write(&self.store).insert(Some(event), Arc::new(handler))
    }

    /// Removes a local subscription.
    pub fn unsubscribe(&self, id: SubscriptionId) -> bool {
        write(&self.store).remove(id)
    }

    /// Returns the number of local listeners.
    pub fn listener_count(&self) -> usize {
        read(&self.store).entries.len()
    }

    /// Delivers an event to local listeners, then to the global registry.
    pub fn publish(&self, event: &E) -> usize
    where
        E: Event,
    {
        let handlers = read(&self.store).matching(event.name());
        for handler in &handlers {
            handler(event);
        }
        let mut delivered = handlers.len();
        if let Some(global) = &self.global {
            delivered += global.publish(event);
        }
        delivered
    }

    /// Runs `f` with temporary local listeners, then removes them.
    ///
    /// Listeners added inside `f` hear events published inside `f` only.
    /// Cleanup also runs when `f` panics; listeners that existed before the
    /// call stay unless `f` unsubscribed them.
    pub fn with_listeners<R>(&self, f: impl FnOnce(&Self) -> R) -> R {
        let keep: BTreeSet<SubscriptionId> = read(&self.store)
            .entries
            .iter()
            .map(|entry| entry.id)
            .collect();
        let _cleanup = ListenerCleanup {
            publisher: self,
            keep,
        };
        f(self)
    }
}

struct ListenerCleanup<'a, E> {
    publisher: &'a Publisher<E>,
    keep: BTreeSet<SubscriptionId>,
}

impl<E> Drop for ListenerCleanup<'_, E> {
    fn drop(&mut self) {
        write(&self.publisher.store)
            .entries
            .retain(|entry| self.keep.contains(&entry.id));
    }
}

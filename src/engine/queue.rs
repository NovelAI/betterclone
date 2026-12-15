//! A blocking work queue and a counter of outstanding work.

use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

struct Inner<T> {
    items: VecDeque<T>,
    closed: bool,
}

/// A multi-producer, multi-consumer queue with an optional bound.
pub struct Queue<T> {
    inner: Mutex<Inner<T>>,
    not_empty: Condvar,
    not_full: Condvar,
    cap: usize,
}

impl<T> Queue<T> {
    /// `cap` bounds `push`; `push_force` ignores it.
    pub fn new(cap: usize) -> Self {
        Queue {
            inner: Mutex::new(Inner {
                items: VecDeque::new(),
                closed: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            cap: cap.max(1),
        }
    }

    /// Add an item, waiting while the queue is full.
    pub fn push(&self, item: T) {
        let mut g = self.inner.lock().unwrap();
        while g.items.len() >= self.cap && !g.closed {
            g = self.not_full.wait(g).unwrap();
        }
        g.items.push_back(item);
        drop(g);
        self.not_empty.notify_one();
    }

    /// Add an item without ever waiting. For producers that are also the only thing
    /// that can make room, where waiting would deadlock.
    pub fn push_force(&self, item: T) {
        let mut g = self.inner.lock().unwrap();
        g.items.push_back(item);
        drop(g);
        self.not_empty.notify_one();
    }

    /// Take the oldest item. `None` once the queue is closed and empty.
    pub fn pop(&self) -> Option<T> {
        self.take(false)
    }

    /// Take the oldest item if there is one right now and it satisfies `want`.
    /// Never waits.
    pub fn pop_if(&self, want: impl Fn(&T) -> bool) -> Option<T> {
        let mut g = self.inner.lock().unwrap();
        if !g.items.front().is_some_and(&want) {
            return None;
        }
        let item = g.items.pop_front();
        drop(g);
        self.not_full.notify_one();
        item
    }

    /// Take the newest item, which keeps a directory walk depth-first and the queue
    /// small.
    pub fn pop_newest(&self) -> Option<T> {
        self.take(true)
    }

    fn take(&self, newest: bool) -> Option<T> {
        let mut g = self.inner.lock().unwrap();
        loop {
            let item = if newest {
                g.items.pop_back()
            } else {
                g.items.pop_front()
            };
            if let Some(item) = item {
                drop(g);
                self.not_full.notify_one();
                return Some(item);
            }
            if g.closed {
                return None;
            }
            g = self.not_empty.wait(g).unwrap();
        }
    }

    /// Wait for at least one item, then take up to `max`. `None` once closed and
    /// empty.
    pub fn drain(&self, max: usize) -> Option<Vec<T>> {
        let mut g = self.inner.lock().unwrap();
        loop {
            if !g.items.is_empty() {
                let n = g.items.len().min(max.max(1));
                let batch: Vec<T> = g.items.drain(..n).collect();
                drop(g);
                self.not_full.notify_all();
                return Some(batch);
            }
            if g.closed {
                return None;
            }
            g = self.not_empty.wait(g).unwrap();
        }
    }

    /// Like `drain`, but lets a batch build up first: once there is an item, it
    /// keeps waiting until `ready` approves of what has gathered, `max_wait` has
    /// passed, or the queue is closed.
    pub fn drain_gathered(
        &self,
        max: usize,
        max_wait: Duration,
        ready: impl Fn(&VecDeque<T>) -> bool,
    ) -> Option<Vec<T>> {
        let mut g = self.inner.lock().unwrap();
        while g.items.is_empty() {
            if g.closed {
                return None;
            }
            g = self.not_empty.wait(g).unwrap();
        }
        let since = Instant::now();
        while !g.closed && !ready(&g.items) {
            let waited = since.elapsed();
            if waited >= max_wait {
                break;
            }
            // Short steps: `ready` may depend on things that change without a push.
            let step = (max_wait - waited).min(Duration::from_millis(5));
            g = self.not_empty.wait_timeout(g, step).unwrap().0;
        }
        let n = g.items.len().min(max.max(1));
        let batch: Vec<T> = g.items.drain(..n).collect();
        drop(g);
        self.not_full.notify_all();
        Some(batch)
    }

    pub fn close(&self) {
        let mut g = self.inner.lock().unwrap();
        g.closed = true;
        drop(g);
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }
}

/// Counts units of work that have been handed out and not yet finished.
#[derive(Default)]
pub struct Tracker {
    state: Mutex<TrackerState>,
    zero: Condvar,
}

#[derive(Default)]
struct TrackerState {
    n: usize,
    aborted: bool,
}

impl Tracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&self) {
        self.state.lock().unwrap().n += 1;
    }

    pub fn done(&self) {
        let mut s = self.state.lock().unwrap();
        if s.aborted {
            s.n = s.n.saturating_sub(1);
            return;
        }
        s.n =
            s.n.checked_sub(1)
                .expect("more work finished than was started");
        if s.n == 0 {
            drop(s);
            self.zero.notify_all();
        }
    }

    /// Stop waiting for outstanding work. Used when a worker died and its share of
    /// the count will never be released.
    pub fn abort(&self) {
        self.state.lock().unwrap().aborted = true;
        self.zero.notify_all();
    }

    /// How much work is outstanding right now.
    pub fn count(&self) -> usize {
        self.state.lock().unwrap().n
    }

    /// Wait until all work is finished, or the tracker was aborted.
    pub fn wait_zero(&self) {
        let mut s = self.state.lock().unwrap();
        while s.n != 0 && !s.aborted {
            s = self.zero.wait(s).unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn pop_returns_none_after_close() {
        let q = Queue::new(4);
        q.push(1);
        q.push(2);
        q.close();
        assert_eq!(q.pop(), Some(1));
        assert_eq!(q.pop_newest(), Some(2));
        assert_eq!(q.pop(), None);
        assert_eq!(q.drain(10), None);
    }

    #[test]
    fn bounded_push_waits_for_room() {
        let q = Arc::new(Queue::new(1));
        q.push(1);
        let q2 = q.clone();
        let t = std::thread::spawn(move || q2.push(2));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!t.is_finished(), "push must block while the queue is full");
        assert_eq!(q.pop(), Some(1));
        t.join().unwrap();
        assert_eq!(q.pop(), Some(2));
    }

    #[test]
    fn pop_if_only_takes_a_matching_front() {
        let q = Queue::new(10);
        assert_eq!(q.pop_if(|_: &i32| true), None);
        q.push(2);
        q.push(3);
        q.push(4);
        assert_eq!(q.pop_if(|n| n % 2 == 1), None, "the front is even");
        assert_eq!(q.pop_if(|n| n % 2 == 0), Some(2));
        assert_eq!(q.pop_if(|n| n % 2 == 0), None, "3 is in the way of 4");
        assert_eq!(q.pop(), Some(3));
    }

    #[test]
    fn drain_takes_a_batch() {
        let q = Queue::new(100);
        for i in 0..10 {
            q.push(i);
        }
        assert_eq!(q.drain(4).unwrap(), vec![0, 1, 2, 3]);
        assert_eq!(q.drain(100).unwrap().len(), 6);
    }

    #[test]
    fn drain_gathered_waits_for_a_worthwhile_batch() {
        let q = Arc::new(Queue::new(100));
        q.push(1);
        let q2 = q.clone();
        let feeder = std::thread::spawn(move || {
            for i in 2..=5 {
                std::thread::sleep(Duration::from_millis(10));
                q2.push(i);
            }
        });
        // Not ready until four have gathered; the wait limit is far away.
        let batch = q
            .drain_gathered(100, Duration::from_secs(10), |items| items.len() >= 4)
            .unwrap();
        assert!(batch.len() >= 4, "{batch:?}");
        feeder.join().unwrap();

        // Never ready: the wait limit ends it, with whatever is there.
        q.push(9);
        let started = Instant::now();
        let batch = q
            .drain_gathered(100, Duration::from_millis(30), |_| false)
            .unwrap();
        assert!(batch.contains(&9));
        assert!(started.elapsed() >= Duration::from_millis(30));

        // Closed and empty: no more batches.
        q.close();
        assert!(
            q.drain_gathered(100, Duration::from_secs(10), |_| false)
                .is_none()
        );
    }

    #[test]
    fn tracker_waits_for_all_work() {
        let t = Arc::new(Tracker::new());
        for _ in 0..8 {
            t.add();
        }
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let t = t.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    t.done();
                })
            })
            .collect();
        t.wait_zero();
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn aborted_tracker_stops_waiting() {
        let t = Tracker::new();
        t.add();
        t.add();
        t.abort();
        t.wait_zero();
        // Late finishers must not panic.
        t.done();
        t.done();
        t.done();
    }
}

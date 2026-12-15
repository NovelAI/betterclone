//! What every thread is doing right now.
//!
//! A run that stands still is waiting on something: a directory being listed, a
//! connection, a sync. The counts in the progress line cannot say what. So every
//! operation that can take long writes down what it is before it starts and
//! crosses that out when it is done, and whoever wants to know where the run is
//! reads the list: the progress line shows the oldest entry, `-v` logs the ones
//! that took long, and a signal prints them all.
//!
//! This is kept for the process as a whole, not handed around, because the
//! operations worth watching are spread over the engine and every backend.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

struct Entry {
    id: u64,
    thread_id: std::thread::ThreadId,
    thread: String,
    since: Instant,
    what: String,
}

static ACTIVE: Mutex<Vec<Entry>> = Mutex::new(Vec::new());
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Something that takes one line of `-v` output.
type Log = Box<dyn Fn(&str) + Send + Sync>;

/// Where `-v` output goes, once `-v` was given.
static LOG: OnceLock<Log> = OnceLock::new();

/// The part of the run that is under way, for the start of the progress line.
static PHASE: Mutex<&'static str> = Mutex::new("starting");

/// Entries compared so far by a check or an audit. For display only.
pub static COMPARED: AtomicU64 = AtomicU64::new(0);

/// With `-v`, an operation that took at least this long is logged when it ends.
pub const SLOW: Duration = Duration::from_secs(10);

fn active() -> std::sync::MutexGuard<'static, Vec<Entry>> {
    // What a panicking thread left behind is still a usable list.
    ACTIVE.lock().unwrap_or_else(|e| e.into_inner())
}

/// An operation in progress. It is taken off the list when this is dropped.
pub struct Doing {
    id: u64,
    since: Instant,
}

/// Write down that this thread is starting `what`.
pub fn doing(what: impl Into<String>) -> Doing {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    let since = Instant::now();
    let thread = std::thread::current()
        .name()
        .unwrap_or("thread")
        .to_string();
    active().push(Entry {
        id,
        thread_id: std::thread::current().id(),
        thread,
        since,
        what: what.into(),
    });
    Doing { id, since }
}

impl Doing {
    /// The operation has moved on to its next part: say which, and count the time
    /// from now, so that the list shows how long this part has taken.
    pub fn step(&self, what: impl Into<String>) {
        if let Some(e) = active().iter_mut().find(|e| e.id == self.id) {
            e.what = what.into();
            e.since = Instant::now();
        }
    }
}

impl Drop for Doing {
    fn drop(&mut self) {
        let mut list = active();
        let Some(at) = list.iter().position(|e| e.id == self.id) else {
            return;
        };
        let entry = list.swap_remove(at);
        drop(list);
        let took = self.since.elapsed();
        if took >= SLOW {
            say(&format!("took {}: {}", seconds(took), entry.what));
        }
    }
}

/// What each busy thread is doing, the longest-running first: how long, which
/// thread, what. An operation started inside another one says more exactly what
/// the thread is at, so only the innermost of each thread is given.
pub fn snapshot() -> Vec<(Duration, String, String)> {
    let now = Instant::now();
    let list = active();
    let mut all: Vec<(Duration, String, String)> = Vec::new();
    for (i, e) in list.iter().enumerate() {
        // Entries are in the order they were started, except where one was
        // removed; the innermost of a thread is the one with the highest id.
        let innermost = !list
            .iter()
            .enumerate()
            .any(|(j, o)| j != i && o.thread_id == e.thread_id && o.id > e.id);
        if innermost {
            all.push((
                now.duration_since(e.since),
                e.thread.clone(),
                e.what.clone(),
            ));
        }
    }
    drop(list);
    all.sort_by_key(|one| std::cmp::Reverse(one.0));
    all
}

/// The operation that has been going on longest, and how many others have been
/// going on for at least `SLOW` as well.
pub fn longest() -> Option<(Duration, String, usize)> {
    let all = snapshot();
    let others = all.iter().skip(1).filter(|(d, _, _)| *d >= SLOW).count();
    all.into_iter()
        .next()
        .map(|(took, _, what)| (took, what, others))
}

/// A duration the way the messages show it.
pub fn seconds(d: Duration) -> String {
    if d < Duration::from_secs(10) {
        format!("{:.1} s", d.as_secs_f64())
    } else {
        format!("{} s", d.as_secs())
    }
}

/// Turn `-v` on: `log` receives one line at a time.
pub fn set_verbose(log: Log) {
    let _ = LOG.set(log);
}

pub fn verbose() -> bool {
    LOG.get().is_some()
}

/// Log a line if `-v` was given.
pub fn say(msg: &str) {
    if let Some(log) = LOG.get() {
        log(msg);
    }
}

/// Name the part of the run that is starting.
pub fn phase(name: &'static str) {
    *PHASE.lock().unwrap_or_else(|e| e.into_inner()) = name;
    say(&format!("phase: {name}"));
}

pub fn current_phase() -> &'static str {
    *PHASE.lock().unwrap_or_else(|e| e.into_inner())
}

/// Set by a signal (SIGQUIT, which is Ctrl-\ on a terminal, or SIGUSR1) to ask for
/// the whole list to be printed. The thread that keeps the progress line clears it.
pub fn dump_requested() -> Arc<AtomicBool> {
    static FLAG: OnceLock<Arc<AtomicBool>> = OnceLock::new();
    FLAG.get_or_init(|| Arc::new(AtomicBool::new(false)))
        .clone()
}

/// The list, as lines to print.
pub fn report() -> Vec<String> {
    let all = snapshot();
    let mut lines = vec![format!(
        "what brclone is doing now (phase: {}; busy threads: {}):",
        current_phase(),
        all.len()
    )];
    if all.is_empty() {
        lines.push("  no thread is in the middle of anything that is tracked".into());
    }
    for (took, thread, what) in all {
        lines.push(format!("  {:>7}  {:<10} {}", seconds(took), thread, what));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_operation_is_listed_while_it_lasts_and_not_after() {
        // Other tests in this process may have entries of their own; look for ours.
        let mine = |list: Vec<(Duration, String, String)>| {
            list.into_iter()
                .filter(|(_, _, what)| what.starts_with("activity-test"))
                .map(|(_, _, what)| what)
                .collect::<Vec<_>>()
        };
        let outer = doing("activity-test outer");
        assert_eq!(mine(snapshot()), vec!["activity-test outer".to_string()]);
        {
            // Inside another operation: the more exact one is what is shown.
            let inner = doing("activity-test inner");
            assert_eq!(mine(snapshot()), vec!["activity-test inner".to_string()]);
            inner.step("activity-test inner, second part");
            assert_eq!(
                mine(snapshot()),
                vec!["activity-test inner, second part".to_string()]
            );
        }
        assert_eq!(mine(snapshot()), vec!["activity-test outer".to_string()]);
        drop(outer);
        assert!(mine(snapshot()).is_empty());
    }

    #[test]
    fn durations_read_naturally() {
        assert_eq!(seconds(Duration::from_millis(1234)), "1.2 s");
        assert_eq!(seconds(Duration::from_secs(95)), "95 s");
    }
}

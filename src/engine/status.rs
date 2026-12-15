//! Keeping the user told where a run is.
//!
//! One thread, for the whole run: a line redrawn all the time on a terminal, a
//! line now and then in a log, and on request the list of what every thread is
//! doing.

use super::record::Counters;
use crate::activity;
use crate::ui::{Ui, human_bytes};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The rate shown is measured over this long, so that it says what is happening
/// now and not what the average has been.
const RATE_WINDOW: Duration = Duration::from_secs(5);

/// The longest text about what is being waited for that the line carries. More
/// than a terminal is wide, and a line that is redrawn in place wraps and smears.
const WAIT_TEXT_MAX: usize = 90;

/// The counts of a copy. `rate` is bytes per second being moved now.
pub fn copy_line(c: &Counters, rate: f64) -> String {
    let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let mut line = format!(
        "seen {} | up to date {} | copied {} ({}) | in transfer {} ({} sent, {}/s) | not copied {}",
        get(&c.seen),
        get(&c.up_to_date),
        get(&c.copied),
        human_bytes(get(&c.bytes_copied)),
        get(&c.in_transfer),
        human_bytes(get(&c.bytes_moved)),
        human_bytes(rate as u64),
        get(&c.skipped) + get(&c.failed),
    );
    let audited = activity::COMPARED.load(Ordering::Relaxed);
    if audited > 0 {
        line.push_str(&format!(" | audited {audited}"));
    }
    line
}

/// What has been going on for longest, if it has been long enough to be worth
/// saying: this is what a run that seems to stand still is waiting for.
fn waiting() -> String {
    match activity::longest() {
        Some((took, what, others)) if took >= activity::SLOW => {
            let mut what: String = what.chars().take(WAIT_TEXT_MAX).collect();
            if others > 0 {
                what.push_str(&format!(" (and {others} more)"));
            }
            format!(" | for {}: {what}", activity::seconds(took))
        }
        _ => String::new(),
    }
}

/// Run until `finished`. `moved` is the number of bytes transferred so far, for
/// the rate; `counts` turns that rate into the first part of the line. `every` is
/// how often the line goes into a log, zero for never.
pub fn run(
    ui: &Ui,
    every: Duration,
    finished: &AtomicBool,
    moved: &dyn Fn() -> u64,
    counts: &dyn Fn(f64) -> String,
) {
    let redraw = ui.wants_progress();
    let lines = ui.wants_progress_lines() && !every.is_zero();
    let dump = activity::dump_requested();
    let mut samples: VecDeque<(Instant, u64)> = VecDeque::new();
    let mut last_line = Instant::now();
    while !finished.load(Ordering::SeqCst) {
        let now = Instant::now();
        let bytes = moved();
        samples.push_back((now, bytes));
        while samples.len() > 2 && now.duration_since(samples[0].0) > RATE_WINDOW {
            samples.pop_front();
        }
        let (then, bytes_then) = samples[0];
        let secs = now.duration_since(then).as_secs_f64();
        let rate = if secs > 0.0 {
            bytes.saturating_sub(bytes_then) as f64 / secs
        } else {
            0.0
        };
        // Asked for by signal: what every thread is doing. This is said even in a
        // run that is otherwise quiet.
        if dump.swap(false, Ordering::SeqCst) {
            for line in activity::report() {
                ui.note(&line);
            }
        }
        if redraw || (lines && last_line.elapsed() >= every) {
            let line = format!(
                "{}: {}{}",
                activity::current_phase(),
                counts(rate),
                waiting()
            );
            if redraw {
                ui.progress(&line);
            } else {
                ui.info(&line);
                last_line = Instant::now();
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

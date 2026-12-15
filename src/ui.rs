//! Terminal output: notes that must not be lost, and a progress line that may be.

use std::io::Write;
use std::sync::{Arc, Mutex};

struct Inner {
    quiet: bool,
    tty: bool,
    /// Whether a progress line is currently on screen and must be cleared first.
    drawn: Mutex<bool>,
}

#[derive(Clone)]
pub struct Ui {
    inner: Arc<Inner>,
}

impl Ui {
    pub fn new(quiet: bool) -> Ui {
        Ui {
            inner: Arc::new(Inner {
                quiet,
                tty: crate::platform::stderr_is_tty(),
                drawn: Mutex::new(false),
            }),
        }
    }

    /// Output for tests and the remote end: nothing but notes.
    pub fn silent() -> Ui {
        Ui {
            inner: Arc::new(Inner {
                quiet: true,
                tty: false,
                drawn: Mutex::new(false),
            }),
        }
    }

    fn clear_locked(&self, drawn: &mut bool) {
        if *drawn {
            eprint!("\r\x1b[K");
            *drawn = false;
        }
    }

    /// A message about something that went wrong. Printed even with `--quiet`.
    pub fn note(&self, msg: &str) {
        let mut drawn = self.inner.drawn.lock().unwrap();
        self.clear_locked(&mut drawn);
        eprintln!("{msg}");
    }

    /// Ordinary output, suppressed by `--quiet`.
    pub fn info(&self, msg: &str) {
        if self.inner.quiet {
            return;
        }
        let mut drawn = self.inner.drawn.lock().unwrap();
        self.clear_locked(&mut drawn);
        eprintln!("{msg}");
    }

    pub fn wants_progress(&self) -> bool {
        self.inner.tty && !self.inner.quiet
    }

    /// Whether progress should go out as ordinary lines now and then: the output is
    /// a log, not a terminal that a line can be redrawn on.
    pub fn wants_progress_lines(&self) -> bool {
        !self.inner.tty && !self.inner.quiet
    }

    pub fn progress(&self, line: &str) {
        if !self.wants_progress() {
            return;
        }
        let mut drawn = self.inner.drawn.lock().unwrap();
        eprint!("\r\x1b[K{line}");
        let _ = std::io::stderr().flush();
        *drawn = true;
    }

    pub fn clear(&self) {
        let mut drawn = self.inner.drawn.lock().unwrap();
        self.clear_locked(&mut drawn);
    }
}

pub fn human_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut unit = 0;
    while v >= 1024.0 && unit < UNITS.len() - 1 {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{v:.2} {}", UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn human_sizes() {
        assert_eq!(human_bytes(0), "0 B");
        assert_eq!(human_bytes(1023), "1023 B");
        assert_eq!(human_bytes(1024), "1.00 KiB");
        assert_eq!(human_bytes(5 * 1024 * 1024 + 512 * 1024), "5.50 MiB");
    }
}

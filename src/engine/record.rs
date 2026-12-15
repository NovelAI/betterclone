//! Bookkeeping: every entry the scan sees is counted, and every one of them must end
//! in exactly one outcome. Entries that were not copied are written to
//! `skipped.jsonl` the moment that is known.

use crate::backend::{Kind, MTime};
use crate::error::{Error, Result};
use crate::hash::Digest;
use crate::relpath::RelPath;
use crate::ui::Ui;
use base64::Engine as _;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Counters {
    pub seen: AtomicU64,
    pub copied: AtomicU64,
    pub up_to_date: AtomicU64,
    pub excluded: AtomicU64,
    pub skipped: AtomicU64,
    pub failed: AtomicU64,

    pub files_copied: AtomicU64,
    pub bytes_copied: AtomicU64,
    pub bytes_up_to_date: AtomicU64,
    pub retries: AtomicU64,
    pub metadata_warnings: AtomicU64,
    pub media_confirmed: AtomicU64,
    pub media_unconfirmed: AtomicU64,
    pub media_unknown: AtomicU64,
    pub source_checked: AtomicU64,

    /// Bytes read from the source and handed to the destination so far, whether
    /// or not their file is finished. For showing progress only: a file counts in
    /// `bytes_copied` once it is verified, which for a large file is a long wait.
    pub bytes_moved: AtomicU64,
    /// Files being transferred right now.
    pub in_transfer: AtomicU64,

    pub audit_mismatch: AtomicU64,
    pub changed_during_run: AtomicU64,
    pub mtime_mismatch: AtomicU64,
    pub extras_at_dest: AtomicU64,
    pub stale_temps: AtomicU64,
}

fn get(a: &AtomicU64) -> u64 {
    a.load(Ordering::Relaxed)
}

fn bump(a: &AtomicU64) {
    a.fetch_add(1, Ordering::Relaxed);
}

impl Counters {
    /// Entries that reached a terminal outcome.
    pub fn accounted(&self) -> u64 {
        get(&self.copied)
            + get(&self.up_to_date)
            + get(&self.excluded)
            + get(&self.skipped)
            + get(&self.failed)
    }

    pub fn to_json(&self) -> Value {
        json!({
            "seen": get(&self.seen),
            "copied": get(&self.copied),
            "up_to_date": get(&self.up_to_date),
            "excluded": get(&self.excluded),
            "skipped": get(&self.skipped),
            "failed": get(&self.failed),
            "files_copied": get(&self.files_copied),
            "bytes_copied": get(&self.bytes_copied),
            "bytes_up_to_date": get(&self.bytes_up_to_date),
            "retries": get(&self.retries),
            "metadata_warnings": get(&self.metadata_warnings),
            "stale_temp_files": get(&self.stale_temps),
        })
    }
}

/// Path as JSON fields: `path` is always readable text; `path_b64` carries the exact
/// bytes when the name is not valid UTF-8.
pub fn path_fields(obj: &mut Map<String, Value>, path: &RelPath) {
    match path.as_str() {
        Some(_) if path.is_root() => {
            obj.insert("path".into(), Value::String(".".to_string()));
        }
        Some(s) => {
            obj.insert("path".into(), Value::String(s.to_string()));
        }
        None => {
            obj.insert(
                "path".into(),
                Value::String(String::from_utf8_lossy(path.as_bytes()).into_owned()),
            );
            obj.insert(
                "path_b64".into(),
                Value::String(base64::engine::general_purpose::STANDARD.encode(path.as_bytes())),
            );
        }
    }
}

struct Sink {
    file: BufWriter<File>,
    path: PathBuf,
}

impl Sink {
    fn create(dir: &Path, name: &str) -> Result<Sink> {
        let path = dir.join(name);
        let file = File::create(&path).map_err(|e| Error::io(e, "create", path.display()))?;
        Ok(Sink {
            file: BufWriter::new(file),
            path,
        })
    }

    fn line(&mut self, v: &Value, flush: bool) -> std::io::Result<()> {
        serde_json::to_writer(&mut self.file, v)?;
        self.file.write_all(b"\n")?;
        if flush {
            self.file.flush()?;
        }
        Ok(())
    }
}

/// A terminal state, tracked per path when strict accounting is on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Seen,
    Done,
}

pub struct Recorder {
    pub dir: PathBuf,
    pub c: Counters,
    ui: Ui,
    skipped: Mutex<Sink>,
    excluded: Mutex<Sink>,
    manifest: Mutex<Sink>,
    /// Paths whose outcome was excluded, skipped or failed. The audit leaves these
    /// alone: they are already written down.
    noted: Mutex<HashSet<RelPath>>,
    /// Fingerprints of the entries that ended as copied or up to date, as the scan
    /// saw them. The audit uses these to tell a lost entry from a changed one.
    delivered: Mutex<HashSet<u64>>,
    /// Per-path state, kept only in strict mode to prove the accounting.
    strict: Option<Mutex<HashMap<RelPath, State>>>,
    violations: Mutex<Vec<String>>,
    report_error: Mutex<Option<String>>,
    printed: AtomicU64,
}

/// How many notes are echoed to the terminal before pointing at the file instead.
const MAX_PRINTED_NOTES: u64 = 40;

impl Recorder {
    pub fn new(dir: &Path, ui: Ui, strict: bool) -> Result<Recorder> {
        std::fs::create_dir_all(dir)
            .map_err(|e| Error::io(e, "create report directory", dir.display()))?;
        Ok(Recorder {
            dir: dir.to_path_buf(),
            c: Counters::default(),
            ui,
            skipped: Mutex::new(Sink::create(dir, "skipped.jsonl")?),
            excluded: Mutex::new(Sink::create(dir, "excluded.jsonl")?),
            manifest: Mutex::new(Sink::create(dir, "manifest.jsonl")?),
            noted: Mutex::new(HashSet::new()),
            delivered: Mutex::new(HashSet::new()),
            strict: strict.then(|| Mutex::new(HashMap::new())),
            violations: Mutex::new(Vec::new()),
            report_error: Mutex::new(None),
            printed: AtomicU64::new(0),
        })
    }

    pub fn ui(&self) -> &Ui {
        &self.ui
    }

    fn write(&self, sink: &Mutex<Sink>, v: &Value, flush: bool) {
        let mut s = sink.lock().unwrap();
        if let Err(e) = s.line(v, flush) {
            let msg = format!("cannot write {}: {e}", s.path.display());
            drop(s);
            // The record must not be lost just because the report file is broken.
            self.ui
                .note(&format!("REPORT WRITE FAILED ({msg}); record: {v}"));
            self.report_error.lock().unwrap().get_or_insert(msg);
        }
    }

    /// An entry was discovered. Must be followed by exactly one outcome.
    pub fn seen(&self, path: &RelPath) {
        bump(&self.c.seen);
        if let Some(strict) = &self.strict {
            let mut m = strict.lock().unwrap();
            if m.insert(path.clone(), State::Seen).is_some() {
                self.violations
                    .lock()
                    .unwrap()
                    .push(format!("{path}: seen twice"));
            }
        }
    }

    fn terminal(&self, path: &RelPath) {
        if let Some(strict) = &self.strict {
            let mut m = strict.lock().unwrap();
            match m.insert(path.clone(), State::Done) {
                Some(State::Seen) => {}
                Some(State::Done) => self
                    .violations
                    .lock()
                    .unwrap()
                    .push(format!("{path}: two outcomes")),
                None => self
                    .violations
                    .lock()
                    .unwrap()
                    .push(format!("{path}: outcome without being seen")),
            }
        }
    }

    /// `fp` is the entry's fingerprint from the scan (see `engine::fingerprint`).
    #[allow(clippy::too_many_arguments)]
    pub fn copied(
        &self,
        path: &RelPath,
        kind: Kind,
        fp: u64,
        digest: Option<&Digest>,
        mtime: Option<MTime>,
        verify: &str,
        source_check: Option<&str>,
        warnings: &[String],
    ) {
        self.terminal(path);
        self.delivered.lock().unwrap().insert(fp);
        bump(&self.c.copied);
        if kind == Kind::File {
            bump(&self.c.files_copied);
        }
        if let Some(d) = digest {
            self.c.bytes_copied.fetch_add(d.size, Ordering::Relaxed);
        }
        if source_check.is_some() {
            bump(&self.c.source_checked);
        }
        if !warnings.is_empty() {
            bump(&self.c.metadata_warnings);
        }
        let mut obj = Map::new();
        path_fields(&mut obj, path);
        obj.insert("kind".into(), json!(kind.as_str()));
        obj.insert("outcome".into(), json!("copied"));
        if let Some(d) = digest {
            obj.insert("size".into(), json!(d.size));
            obj.insert("crc32".into(), json!(d.crc32_hex()));
            obj.insert("xxh3".into(), json!(d.xxh3_hex()));
        }
        if let Some(m) = mtime {
            obj.insert("mtime".into(), json!(m.to_decimal()));
        }
        obj.insert("verify".into(), json!(verify));
        if let Some(sc) = source_check {
            obj.insert("source_check".into(), json!(sc));
        }
        if !warnings.is_empty() {
            obj.insert("warnings".into(), json!(warnings));
        }
        self.write(&self.manifest, &Value::Object(obj), false);
    }

    pub fn up_to_date(&self, path: &RelPath, kind: Kind, fp: u64, size: u64, how: &str) {
        self.terminal(path);
        self.delivered.lock().unwrap().insert(fp);
        bump(&self.c.up_to_date);
        self.c.bytes_up_to_date.fetch_add(size, Ordering::Relaxed);
        let mut obj = Map::new();
        path_fields(&mut obj, path);
        obj.insert("kind".into(), json!(kind.as_str()));
        obj.insert("outcome".into(), json!("up_to_date"));
        if kind == Kind::File {
            obj.insert("size".into(), json!(size));
        }
        obj.insert("matched_by".into(), json!(how));
        self.write(&self.manifest, &Value::Object(obj), false);
    }

    /// Something that is in place and intact, but whose metadata (mode, time,
    /// extended attributes) could not all be set. An extra line in the manifest,
    /// next to the entry's own: this is not an outcome.
    pub fn metadata_warning(&self, path: &RelPath, kind: Kind, detail: &str) {
        bump(&self.c.metadata_warnings);
        let mut obj = Map::new();
        path_fields(&mut obj, path);
        obj.insert("kind".into(), json!(kind.as_str()));
        obj.insert("note".into(), json!("metadata_not_set"));
        obj.insert("detail".into(), json!(detail));
        self.write(&self.manifest, &Value::Object(obj), false);
    }

    pub fn excluded(&self, path: &RelPath, kind: Kind, why: &str) {
        self.terminal(path);
        bump(&self.c.excluded);
        self.noted.lock().unwrap().insert(path.clone());
        let mut obj = Map::new();
        path_fields(&mut obj, path);
        obj.insert("kind".into(), json!(kind.as_str()));
        obj.insert("outcome".into(), json!("excluded"));
        obj.insert("reason".into(), json!(why));
        self.write(&self.excluded, &Value::Object(obj), false);
    }

    /// The entry could not be copied because of what it is or what happened to it
    /// at the source.
    pub fn skipped(&self, path: &RelPath, kind: Kind, reason: &str, detail: &str, attempts: u32) {
        bump(&self.c.skipped);
        self.note(path, kind, "skipped", reason, detail, attempts);
    }

    /// An entry that has no path of its own: its name cannot be turned into one (a
    /// listing from a remote or an object store returned `..` or an empty name), or
    /// it shares its name with another entry of the same directory. It is counted
    /// as seen and skipped in one step.
    pub fn skipped_unnamed(&self, dir: &RelPath, raw_name: &[u8], reason: &str, detail: &str) {
        bump(&self.c.seen);
        bump(&self.c.skipped);
        let shown = format!("{dir}/{}", String::from_utf8_lossy(raw_name));
        let obj = json!({
            "path": shown,
            "name_b64": base64::engine::general_purpose::STANDARD.encode(raw_name),
            "kind": "unknown",
            "outcome": "skipped",
            "reason": reason,
            "detail": detail,
        });
        self.write(&self.skipped, &obj, true);
        self.echo(&format!("skipped: {shown}: {reason}: {detail}"));
    }

    /// The entry should have been copied and was not.
    pub fn failed(&self, path: &RelPath, kind: Kind, reason: &str, detail: &str, attempts: u32) {
        bump(&self.c.failed);
        self.note(path, kind, "failed", reason, detail, attempts);
    }

    fn note(
        &self,
        path: &RelPath,
        kind: Kind,
        outcome: &str,
        reason: &str,
        detail: &str,
        attempts: u32,
    ) {
        self.terminal(path);
        self.noted.lock().unwrap().insert(path.clone());
        let mut obj = Map::new();
        path_fields(&mut obj, path);
        obj.insert("kind".into(), json!(kind.as_str()));
        obj.insert("outcome".into(), json!(outcome));
        obj.insert("reason".into(), json!(reason));
        obj.insert("detail".into(), json!(detail));
        if attempts > 0 {
            obj.insert("attempts".into(), json!(attempts));
        }
        self.write(&self.skipped, &Value::Object(obj), true);
        self.echo(&format!("{outcome}: {path}: {reason}: {detail}"));
    }

    /// Something the end-of-run audit found. Not tied to a scanned entry, so it is
    /// outside the seen/outcome accounting.
    pub fn audit_finding(&self, path: &RelPath, kind: Kind, reason: &str, detail: &str) {
        match reason {
            "changed_during_run" => bump(&self.c.changed_during_run),
            _ => bump(&self.c.audit_mismatch),
        }
        let mut obj = Map::new();
        path_fields(&mut obj, path);
        obj.insert("kind".into(), json!(kind.as_str()));
        obj.insert("outcome".into(), json!("audit"));
        obj.insert("reason".into(), json!(reason));
        obj.insert("detail".into(), json!(detail));
        self.write(&self.skipped, &Value::Object(obj), true);
        self.echo(&format!("audit: {path}: {reason}: {detail}"));
    }

    fn echo(&self, msg: &str) {
        let n = self.printed.fetch_add(1, Ordering::Relaxed);
        if n < MAX_PRINTED_NOTES {
            self.ui.note(msg);
        } else if n == MAX_PRINTED_NOTES {
            self.ui.note(&format!(
                "further entries are listed only in {}",
                self.dir.join("skipped.jsonl").display()
            ));
        }
    }

    pub fn media(&self, confirmed: Option<bool>) {
        match confirmed {
            Some(true) => bump(&self.c.media_confirmed),
            Some(false) => bump(&self.c.media_unconfirmed),
            None => bump(&self.c.media_unknown),
        }
    }

    pub fn is_noted(&self, path: &RelPath) -> bool {
        self.noted.lock().unwrap().contains(path)
    }

    pub fn noted_snapshot(&self) -> HashSet<RelPath> {
        self.noted.lock().unwrap().clone()
    }

    /// Whether the scan brought an entry with this fingerprint to the destination.
    pub fn was_delivered(&self, fp: u64) -> bool {
        self.delivered.lock().unwrap().contains(&fp)
    }

    /// Flush everything and report any way in which the bookkeeping does not add up.
    /// `interrupted` allows entries that were seen but never processed.
    pub fn close(&self, interrupted: bool) -> Vec<String> {
        for sink in [&self.skipped, &self.excluded, &self.manifest] {
            let mut s = sink.lock().unwrap();
            let res = s.file.flush().and_then(|_| s.file.get_ref().sync_all());
            if let Err(e) = res {
                let msg = format!("cannot write {}: {e}", s.path.display());
                self.report_error.lock().unwrap().get_or_insert(msg);
            }
        }
        let mut problems = self.violations.lock().unwrap().clone();
        let seen = get(&self.c.seen);
        let accounted = self.c.accounted();
        if accounted > seen || (!interrupted && accounted != seen) {
            problems.push(format!(
                "{seen} entries were seen but {accounted} have an outcome"
            ));
        }
        if !interrupted && let Some(strict) = &self.strict {
            let m = strict.lock().unwrap();
            let mut open: Vec<&RelPath> = m
                .iter()
                .filter(|(_, s)| **s == State::Seen)
                .map(|(p, _)| p)
                .collect();
            open.sort();
            for p in open.into_iter().take(20) {
                problems.push(format!("{p}: seen but never given an outcome"));
            }
        }
        if let Some(e) = self.report_error.lock().unwrap().clone() {
            problems.push(e);
        }
        problems
    }
}

/// Broken-down UTC time, without pulling in a date library.
pub fn utc(secs: i64) -> (i64, u32, u32, u32, u32, u32) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    // Civil-from-days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + if month <= 2 { 1 } else { 0 };
    (year, month, day, rem / 3600, rem % 3600 / 60, rem % 60)
}

pub fn iso8601(secs: i64) -> String {
    let (y, mo, d, h, mi, s) = utc(secs);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
}

/// A name for this run's report directory.
pub fn run_dir_name(secs: i64) -> String {
    let (y, mo, d, h, mi, s) = utc(secs);
    format!(
        "{y:04}{mo:02}{d:02}-{h:02}{mi:02}{s:02}-{}",
        std::process::id()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_conversion() {
        assert_eq!(iso8601(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso8601(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(iso8601(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(iso8601(-1), "1969-12-31T23:59:59Z");
    }
}

//! Fault injection: every way a copy can go wrong must end with the entry written
//! down, nothing wrong under a final name, and the books balanced.

mod common;

use brclone::backend::local::{LocalBackend, LocalOpts, VerifyMode};
use brclone::backend::{Backend, SetMeta};
use brclone::engine::record::Recorder;
use brclone::engine::{self, CopyOpts, Filter};
use brclone::error::ErrKind;
use brclone::hash::Hasher;
use brclone::relpath::RelPath;
use brclone::ui::Ui;
use common::fault::{FaultBackend, Faults};
use common::{Sandbox, assert_same_tree, temp_files};
use serde_json::Value;
use std::ffi::OsStr;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

struct Lab {
    sb: Sandbox,
    src_faults: Arc<Faults>,
    dst_faults: Arc<Faults>,
}

struct Ran {
    code: i32,
    summary: Value,
    skipped: Vec<Value>,
}

impl Ran {
    fn note(&self, path: &str) -> &Value {
        self.skipped
            .iter()
            .find(|v| v["path"] == path)
            .unwrap_or_else(|| panic!("no note for {path}: {:?}", self.skipped))
    }

    fn count(&self, key: &str) -> u64 {
        self.summary["counts"][key].as_u64().unwrap()
    }

    fn consistent(&self) -> &Ran {
        assert_eq!(
            self.summary["problems"].as_array().unwrap().len(),
            0,
            "{}",
            self.summary["problems"]
        );
        let c = |k: &str| self.count(k);
        assert_eq!(
            c("seen"),
            c("copied") + c("up_to_date") + c("excluded") + c("skipped") + c("failed")
        );
        self
    }
}

fn local_opts(run_id: u32) -> LocalOpts {
    LocalOpts {
        verify: VerifyMode::Media,
        follow_links: false,
        follow_root_entry: None,
        threads: 4,
        run_id,
        fsync_each: false,
        make_parents: false,
        xattrs: false,
    }
}

impl Lab {
    fn new(name: &str) -> Lab {
        let sb = Sandbox::new(name);
        // A small tree that every test starts from.
        sb.write("a.txt", b"alpha\n");
        sb.write("victim.bin", &common::Rng::new(7).bytes(300_000));
        sb.write("sub/b.txt", b"bravo\n");
        sb.write("sub/deep/c.txt", b"charlie\n");
        Lab {
            sb,
            src_faults: Arc::new(Faults::default()),
            dst_faults: Arc::new(Faults::default()),
        }
    }

    fn run(&self) -> Ran {
        self.run_with(1, u64::MAX, 64 << 20)
    }

    /// As `run`, with files of `split_from` bytes or more copied in pieces of
    /// `piece_len`, `streams` at a time.
    fn run_with(&self, streams: usize, split_from: u64, piece_len: u64) -> Ran {
        let report = self.sb.next_report();
        let run_id = 0x00c0_ffee;
        let src = FaultBackend::new(
            Arc::new(LocalBackend::new(self.sb.src(), local_opts(run_id))),
            self.src_faults.clone(),
        );
        let dst = FaultBackend::new(
            Arc::new(LocalBackend::new(self.sb.dst(), local_opts(run_id))),
            self.dst_faults.clone(),
        );
        let rec = Recorder::new(&report, Ui::silent(), true).unwrap();
        let opts = CopyOpts {
            transfers: 4,
            checkers: 4,
            checksum: false,
            retries: 2,
            dry_run: false,
            audit: true,
            modify_window: None,
            clean_stale_temps: false,
            stats_every: std::time::Duration::ZERO,
            xattrs: false,
            streams,
            split_from,
            piece_len,
            run_id,
        };
        let cancel = AtomicBool::new(false);
        let res = engine::run_copy(&src, &dst, &opts, &Filter::default(), &rec, &cancel).unwrap();
        let skipped = fs::read_to_string(report.join("skipped.jsonl"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        Ran {
            code: res.exit_code,
            summary: res.summary,
            skipped,
        }
    }
}

#[test]
fn clean_run_copies_everything() {
    let lab = Lab::new("fault-clean");
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 0);
    assert!(ran.skipped.is_empty());
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &[]);
    assert_eq!(ran.summary["audit"]["mismatches"], 0);
}

#[test]
fn a_corrupted_write_is_caught_and_retried() {
    let lab = Lab::new("fault-corrupt-once");
    Faults::times(&lab.dst_faults.corrupt_write, "victim.bin", 1);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 0, "{:?}", ran.skipped);
    assert_eq!(ran.count("retries"), 1);
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &[]);
    assert!(temp_files(&lab.sb.dst()).is_empty());
}

#[test]
fn a_write_that_stays_corrupt_fails_and_leaves_nothing_behind() {
    let lab = Lab::new("fault-corrupt-always");
    Faults::times(&lab.dst_faults.corrupt_write, "victim.bin", 100);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("victim.bin");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "verify_mismatch");
    assert_eq!(note["attempts"], 3);
    // One flipped bit: both checksums must have noticed.
    let detail = note["detail"].as_str().unwrap();
    assert!(
        detail.contains("crc32") && detail.contains("xxh3"),
        "{detail}"
    );
    assert!(!lab.sb.dst().join("victim.bin").exists());
    assert!(temp_files(&lab.sb.dst()).is_empty());
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &["victim.bin"]);
    // The audit must not report it a second time.
    assert_eq!(ran.summary["audit"]["mismatches"], 0);
    assert_eq!(ran.skipped.len(), 1);
}

#[test]
fn a_short_write_is_caught() {
    let lab = Lab::new("fault-truncate");
    Faults::times(&lab.dst_faults.truncate_write, "victim.bin", 100);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    assert_eq!(ran.note("victim.bin")["reason"], "verify_mismatch");
    assert!(!lab.sb.dst().join("victim.bin").exists());
    assert!(temp_files(&lab.sb.dst()).is_empty());
}

#[test]
fn a_directory_that_cannot_be_listed_is_noted_and_the_rest_is_copied() {
    let lab = Lab::new("fault-list");
    Faults::set(&lab.src_faults.fail_list, "sub");
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("sub");
    assert_eq!(note["outcome"], "skipped");
    assert_eq!(note["reason"], "list_failed");
    assert!(
        note["detail"]
            .as_str()
            .unwrap()
            .contains("nothing below this directory was examined")
    );
    assert!(lab.sb.dst().join("a.txt").exists());
    assert!(lab.sb.dst().join("victim.bin").exists());
    assert_eq!(ran.skipped.len(), 1, "{:?}", ran.skipped);
    assert_eq!(ran.summary["audit"]["mismatches"], 0);
}

#[test]
fn a_destination_directory_that_cannot_be_listed_fails_that_directory() {
    let lab = Lab::new("fault-dst-list");
    fs::create_dir_all(lab.sb.dst().join("sub")).unwrap();
    Faults::set(&lab.dst_faults.fail_list, "sub");
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("sub");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "dest_list_failed");
    assert!(!lab.sb.dst().join("sub/b.txt").exists());
    assert!(lab.sb.dst().join("a.txt").exists());
}

#[test]
fn a_file_that_vanishes_is_skipped() {
    let lab = Lab::new("fault-vanish");
    Faults::set(&lab.src_faults.vanish, "sub/b.txt");
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("sub/b.txt");
    assert_eq!(note["outcome"], "skipped");
    assert_eq!(note["reason"], "vanished");
    assert!(!lab.sb.dst().join("sub/b.txt").exists());
    assert!(lab.sb.dst().join("sub/deep/c.txt").exists());
}

#[test]
fn a_file_that_changes_once_is_copied_on_the_next_attempt() {
    let lab = Lab::new("fault-change-once");
    Faults::times(&lab.src_faults.change_during_read, "victim.bin", 1);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 0);
    assert_eq!(ran.count("retries"), 1);
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &[]);
}

#[test]
fn a_file_that_keeps_changing_is_skipped_not_copied_half_way() {
    let lab = Lab::new("fault-change-always");
    Faults::times(&lab.src_faults.change_during_read, "victim.bin", 100);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("victim.bin");
    assert_eq!(note["outcome"], "skipped");
    assert_eq!(note["reason"], "changed_during_copy");
    assert_eq!(note["attempts"], 3);
    assert!(!lab.sb.dst().join("victim.bin").exists());
    assert!(temp_files(&lab.sb.dst()).is_empty());
}

#[test]
fn a_read_error_in_the_middle_of_a_file_is_retried_then_reported() {
    let lab = Lab::new("fault-read-error");
    Faults::times(&lab.src_faults.read_error, "victim.bin", 1);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 0);
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &[]);

    let lab = Lab::new("fault-read-error-always");
    Faults::times(&lab.src_faults.read_error, "victim.bin", 100);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("victim.bin");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "source_error");
    assert!(!lab.sb.dst().join("victim.bin").exists());
    assert!(temp_files(&lab.sb.dst()).is_empty());
}

#[test]
fn a_commit_that_fails_is_reported_without_retrying_the_hopeless() {
    let lab = Lab::new("fault-commit");
    lab.dst_faults
        .fail_commit
        .lock()
        .unwrap()
        .insert(b"victim.bin".to_vec(), ErrKind::PermissionDenied);
    let ran = lab.run();
    ran.consistent();
    assert_eq!(ran.code, 1);
    let note = ran.note("victim.bin");
    assert_eq!(note["outcome"], "failed");
    assert_eq!(note["reason"], "dest_permission_denied");
    assert_eq!(note["attempts"], 1);
    assert_eq!(ran.count("retries"), 0);
    assert!(temp_files(&lab.sb.dst()).is_empty());
}

#[test]
fn the_audit_catches_a_file_the_pipeline_lost() {
    // The destination claims success for a file it never published. Nothing in the
    // transfer bookkeeping can know; the independent audit has to.
    let lab = Lab::new("fault-lost");
    Faults::set(&lab.dst_faults.lose_on_commit, "sub/deep/c.txt");
    let ran = lab.run();
    assert_eq!(
        ran.code, 3,
        "a lost file must be reported as an inconsistency"
    );
    let note = ran.note("sub/deep/c.txt");
    assert_eq!(note["outcome"], "audit");
    assert_eq!(note["reason"], "audit_mismatch");
    assert_eq!(ran.summary["audit"]["mismatches"], 1);
}

fn digest_of(data: &[u8]) -> brclone::hash::Digest {
    let mut h = Hasher::new();
    h.update(data);
    h.finish()
}

fn rel(s: &str) -> RelPath {
    RelPath::from_bytes(s.as_bytes()).unwrap()
}

#[test]
fn corruption_on_disk_after_the_write_is_caught_by_the_read_back() {
    // The closest thing to a bad disk a test can do: the right bytes were written,
    // then the file changed underneath before it was verified.
    let sb = Sandbox::new("fault-on-disk");
    fs::create_dir_all(sb.dst()).unwrap();
    let be = LocalBackend::new(sb.dst(), local_opts(1));
    let data = common::Rng::new(3).bytes(200_000);
    let mut w = be
        .create(&rel("f.bin"), data.len() as u64, &SetMeta::default(), false)
        .unwrap();
    w.write(&data).unwrap();
    let pending = w.finish(&digest_of(&data)).unwrap();

    let tmp = sb.dst().join(OsStr::from_bytes(&pending.token));
    let mut on_disk = fs::read(&tmp).unwrap();
    on_disk[123_456] ^= 0x80;
    fs::write(&tmp, &on_disk).unwrap();

    let results = be.commit_batch(vec![pending]);
    let err = results[0].as_ref().unwrap_err();
    assert_eq!(err.kind, ErrKind::Verify, "{err}");
    assert!(
        !sb.dst().join("f.bin").exists(),
        "a corrupt file was published"
    );
    assert!(
        temp_files(&sb.dst()).is_empty(),
        "the bad temp file was left behind"
    );
}

#[test]
fn a_name_that_appears_during_the_run_is_not_overwritten() {
    // What a case-insensitive destination does to `Readme` and `README`: the second
    // one finds the name taken. It must fail, not replace the first.
    let sb = Sandbox::new("fault-noreplace");
    fs::create_dir_all(sb.dst()).unwrap();
    let be = LocalBackend::new(sb.dst(), local_opts(2));
    let data = b"second arrival";
    let mut w = be
        .create(&rel("name"), data.len() as u64, &SetMeta::default(), false)
        .unwrap();
    w.write(data).unwrap();
    let pending = w.finish(&digest_of(data)).unwrap();

    fs::write(sb.dst().join("name"), b"first arrival").unwrap();

    let results = be.commit_batch(vec![pending]);
    let err = results[0].as_ref().unwrap_err();
    assert_eq!(err.kind, ErrKind::Exists, "{err}");
    assert_eq!(fs::read(sb.dst().join("name")).unwrap(), b"first arrival");
    assert!(temp_files(&sb.dst()).is_empty());
}

#[test]
fn only_our_own_temp_files_can_be_removed() {
    let sb = Sandbox::new("fault-remove-temp");
    fs::create_dir_all(sb.dst()).unwrap();
    let be = LocalBackend::new(sb.dst(), local_opts(3));
    fs::write(sb.dst().join("precious.txt"), b"keep").unwrap();
    fs::write(sb.dst().join(".brclone-0000abcd-00000001-7.tmp"), b"junk").unwrap();
    fs::create_dir(sb.dst().join(".brclone-0000abcd-00000001-8.tmp")).unwrap();

    assert!(be.remove_temp(&rel("precious.txt")).is_err());
    assert!(sb.dst().join("precious.txt").exists());
    assert!(
        be.remove_temp(&rel(".brclone-0000abcd-00000001-8.tmp"))
            .is_err(),
        "a directory is not ours"
    );
    be.remove_temp(&rel(".brclone-0000abcd-00000001-7.tmp"))
        .unwrap();
    assert!(!sb.dst().join(".brclone-0000abcd-00000001-7.tmp").exists());
}

#[test]
fn an_aborted_or_dropped_write_leaves_no_temp_file() {
    let sb = Sandbox::new("fault-abort");
    fs::create_dir_all(sb.dst()).unwrap();
    let be = LocalBackend::new(sb.dst(), local_opts(4));
    let mut w = be
        .create(&rel("a"), 10, &SetMeta::default(), false)
        .unwrap();
    w.write(b"partial").unwrap();
    assert_eq!(temp_files(&sb.dst()).len(), 1);
    w.abort();
    assert!(temp_files(&sb.dst()).is_empty());

    let mut w = be
        .create(&rel("b"), 10, &SetMeta::default(), false)
        .unwrap();
    w.write(b"partial").unwrap();
    drop(w);
    assert!(temp_files(&sb.dst()).is_empty());
    assert!(!sb.dst().join("a").exists() && !sb.dst().join("b").exists());
}

/// A file written in pieces is checked piece by piece when it is read back. Here
/// one byte of one piece changes on disk between the write and the check: the
/// file must be refused, with the piece named, and never get its name.
#[test]
fn a_damaged_piece_of_a_file_written_in_pieces_is_caught() {
    use brclone::backend::{Backend, Pieces, SetMeta};
    use brclone::hash::{Hasher, crc32_of_pieces};
    use brclone::relpath::RelPath;

    let sb = Sandbox::new("fault-piece");
    fs::create_dir_all(sb.dst()).unwrap();
    let dst = LocalBackend::new(sb.dst(), local_opts(0x00c0_ffee));
    let path = RelPath::from_bytes(b"big.bin").unwrap();
    // Five pieces, the last one short.
    let piece = 64 * 1024;
    let data = common::Rng::new(3).bytes(4 * piece + 1000);
    let sums: Vec<(u32, u128, u64)> = data
        .chunks(piece)
        .map(|c| {
            let mut h = Hasher::new();
            h.update(c);
            let d = h.finish();
            (d.crc32, d.xxh3, c.len() as u64)
        })
        .collect();
    let pieces = || Pieces {
        len: piece as u64,
        xxh3: sums.iter().map(|s| s.1).collect(),
    };
    let crc32 = crc32_of_pieces(sums.iter().map(|s| (s.0, s.2)));
    let write = |damage: Option<usize>| {
        let out = dst
            .create_split(&path, data.len() as u64, &SetMeta::default(), false)
            .unwrap();
        // Out of order, as several streams would deliver them.
        for i in [3usize, 0, 4, 2, 1] {
            let from = i * piece;
            let to = (from + piece).min(data.len());
            out.write_at(from as u64, &data[from..to]).unwrap();
        }
        if let Some(at) = damage {
            out.write_at(at as u64, &[data[at] ^ 0x01]).unwrap();
        }
        out.finish(data.len() as u64, crc32, pieces()).unwrap()
    };

    // Intact: it is published, and its digest is that of the data as a whole.
    let done = dst.commit_batch(vec![write(None)]).remove(0).unwrap();
    let mut whole = Hasher::new();
    whole.update(&data);
    assert_eq!(done.read_back, Some(whole.finish()));
    assert_eq!(fs::read(sb.dst().join("big.bin")).unwrap(), data);
    fs::remove_file(sb.dst().join("big.bin")).unwrap();

    // One bit wrong in the third piece.
    let err = dst
        .commit_batch(vec![write(Some(2 * piece + 17))])
        .remove(0)
        .unwrap_err();
    assert_eq!(err.kind, ErrKind::Verify, "{err}");
    assert!(!sb.dst().join("big.bin").exists());
    assert!(common::temp_files(&sb.dst()).is_empty());
}

/// When one piece of a large file fails on the way, as when its connection is lost,
/// that piece is fetched again and the others are not.
#[test]
fn a_piece_that_fails_is_fetched_again_and_the_others_are_kept() {
    use std::sync::atomic::Ordering;
    let lab = Lab::new("fault-piece-retry");
    let piece: u64 = 64 * 1024;
    lab.sb.write(
        "big.bin",
        &common::Rng::new(11).bytes(5 * piece as usize + 123),
    );
    for faults in [&lab.src_faults, &lab.dst_faults] {
        faults.pieces.store(true, Ordering::SeqCst);
    }
    // The third piece cannot be read twice, then can.
    let third = (b"big.bin".to_vec(), 2 * piece);
    lab.src_faults
        .fail_piece
        .lock()
        .unwrap()
        .insert(third.clone(), 2);

    let ran = lab.run_with(4, piece, piece);
    assert_eq!(ran.code, 0, "{:?}", ran.skipped);
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &[]);
    assert_eq!(ran.summary["counts"]["retries"], 2);
    let opens = lab.src_faults.piece_opens.lock().unwrap();
    assert_eq!(
        opens[&third], 3,
        "the failed piece: twice in vain, once for good"
    );
    for i in [0u64, 1, 3, 4, 5] {
        assert_eq!(
            opens[&(b"big.bin".to_vec(), i * piece)],
            1,
            "piece {} was fetched more than once",
            i + 1
        );
    }
}

/// A piece that never comes fails the file, which is noted like any other failure
/// and leaves nothing half-written behind; the other files are unaffected.
#[test]
fn a_piece_that_never_arrives_fails_the_file_cleanly() {
    use std::sync::atomic::Ordering;
    let lab = Lab::new("fault-piece-lost");
    let piece: u64 = 64 * 1024;
    lab.sb
        .write("big.bin", &common::Rng::new(12).bytes(4 * piece as usize));
    for faults in [&lab.src_faults, &lab.dst_faults] {
        faults.pieces.store(true, Ordering::SeqCst);
    }
    lab.src_faults
        .fail_piece
        .lock()
        .unwrap()
        .insert((b"big.bin".to_vec(), piece), u32::MAX);

    let ran = lab.run_with(4, piece, piece);
    assert_eq!(ran.code, 1);
    assert_eq!(ran.skipped.len(), 1, "{:?}", ran.skipped);
    assert_eq!(ran.skipped[0]["path"], "big.bin");
    assert_eq!(ran.skipped[0]["outcome"], "failed");
    assert!(!lab.sb.dst().join("big.bin").exists());
    assert!(temp_files(&lab.sb.dst()).is_empty());
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &["big.bin"]);
}

/// A file that changes while its pieces are being copied is not patched up piece
/// by piece: what has arrived belongs to the old version, so the whole file is
/// copied again. This is the opposite of a lost connection, where one piece is.
#[test]
fn a_file_that_changes_while_its_pieces_are_copied_starts_over_whole() {
    use std::sync::atomic::Ordering;
    let lab = Lab::new("fault-piece-changed");
    let piece: u64 = 64 * 1024;
    let pieces = 6u64;
    lab.sb.write(
        "big.bin",
        &common::Rng::new(13).bytes((pieces * piece) as usize - 77),
    );
    for faults in [&lab.src_faults, &lab.dst_faults] {
        faults.pieces.store(true, Ordering::SeqCst);
    }
    // The last piece ends with the news that the file is not what it was. Pieces
    // are handed out in order, so by then every other piece has been asked for.
    let last = (b"big.bin".to_vec(), (pieces - 1) * piece);
    lab.src_faults
        .change_during_piece
        .lock()
        .unwrap()
        .insert(last, 1);

    let ran = lab.run_with(2, piece, piece);
    assert_eq!(ran.code, 0, "{:?}", ran.skipped);
    assert_same_tree(&lab.sb.src(), &lab.sb.dst(), &[]);
    // One retry, of the file. And every piece was asked for twice: once in the
    // attempt that was thrown away, once in the one that was kept.
    assert_eq!(ran.summary["counts"]["retries"], 1);
    let opens = lab.src_faults.piece_opens.lock().unwrap();
    for i in 0..pieces {
        assert_eq!(
            opens[&(b"big.bin".to_vec(), i * piece)],
            2,
            "piece {} of {pieces}",
            i + 1
        );
    }
}

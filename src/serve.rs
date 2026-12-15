//! `brclone serve`: the remote end of an ssh connection.
//!
//! It is the local backend behind the wire protocol. Verification therefore happens
//! here, on the machine that holds the disk: the read-back comes from this host's
//! device, not from a copy sent back over the network.
//!
//! Nothing a client sends is trusted to stay inside the root: every path is
//! validated before it is used.

use crate::backend::local::{BUF_SIZE, LocalBackend};
use crate::backend::{Backend, Pending, SetMeta, WriteStream, temp_ids, temp_prefix};
use crate::error::{Error, Result};
use crate::hash::{Digest, Hasher};
use crate::proto::{
    Frame, GREETING, LIST_CHUNK, PROTO_VERSION, Request, Response, read_frame, write_data,
    write_msg,
};
use crate::relpath::RelPath;
use std::collections::HashSet;
use std::ffi::OsStr;
use std::io::{BufReader, BufWriter, Read, Write};
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;

/// Serve one connection on stdin and stdout until the client closes it.
pub fn run() -> Result<i32> {
    // The descriptors themselves, not std's stdin and stdout: those add a second
    // layer of buffering, and stdout one that looks for line ends in binary data.
    let dup = |fd: std::os::fd::BorrowedFd<'_>, what: &str| {
        fd.try_clone_to_owned()
            .map(std::fs::File::from)
            .map_err(|e| Error::other(format!("cannot use {what}: {e}")))
    };
    let stdin = dup(std::io::stdin().as_fd(), "stdin")?;
    let stdout = dup(std::io::stdout().as_fd(), "stdout")?;
    let mut r = BufReader::with_capacity(BUF_SIZE, stdin);
    let mut w = BufWriter::with_capacity(BUF_SIZE, stdout);
    serve(&mut r, &mut w)
}

fn resolve_root(raw: &[u8]) -> Result<PathBuf> {
    if raw.is_empty() || raw.contains(&0) {
        return Err(Error::other("empty or invalid root path"));
    }
    let home = || {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or_else(|| Error::other("cannot expand ~: HOME is not set on the remote end"))
    };
    let path = if raw == b"~" {
        home()?
    } else if let Some(rest) = raw.strip_prefix(b"~/") {
        home()?.join(OsStr::from_bytes(rest))
    } else {
        PathBuf::from(OsStr::from_bytes(raw))
    };
    crate::platform::canonical_lenient(&path).map_err(|e| Error::io(e, "resolve", path.display()))
}

fn flush<W: Write>(w: &mut W) -> Result<()> {
    w.flush()
        .map_err(|e| Error::remote(format!("connection write failed: {e}")))
}

/// Longest error text sent in reply to a `Put`.
const PUT_ERROR_MAX: usize = 200;

/// A write that is receiving data frames.
struct Writing {
    stream: Option<Box<dyn WriteStream>>,
    /// The first error; data frames after it are read and dropped.
    error: Option<Error>,
    hasher: Hasher,
}

/// A `Put` whose data frame has not arrived yet.
struct PutHeader {
    path: RelPath,
    token: Vec<u8>,
    meta: SetMeta,
    replace: bool,
    expected: Digest,
    len: u64,
}

struct Session {
    be: LocalBackend,
    writing: Option<Writing>,
    put: Option<PutHeader>,
    /// Where this connection created temporary files, and the name prefixes they
    /// carry, so that what is left of them can be found if the client disappears.
    temp_dirs: HashSet<RelPath>,
    temp_prefixes: HashSet<Vec<u8>>,
}

fn send<W: Write>(w: &mut W, resp: &Response) -> Result<()> {
    write_msg(w, resp)?;
    flush(w)
}

fn reply<W: Write>(w: &mut W, result: Result<Response>) -> Result<()> {
    match result {
        Ok(r) => send(w, &r),
        Err(e) => send(w, &Response::Err(e)),
    }
}

pub fn serve<R: Read, W: Write>(r: &mut BufReader<R>, w: &mut W) -> Result<i32> {
    w.write_all(GREETING)
        .map_err(|e| Error::remote(format!("connection write failed: {e}")))?;
    flush(w)?;

    let be = match read_frame::<_, Request>(r)? {
        None => return Ok(0),
        Some(Frame::Msg(Request::Hello {
            proto,
            version,
            root,
            opts,
        })) => {
            if proto != PROTO_VERSION {
                send(
                    w,
                    &Response::Err(Error::protocol(format!(
                        "protocol mismatch: the remote brclone {} speaks version {}, the \
                         local brclone {} speaks version {}; install the same release on \
                         both ends",
                        env!("CARGO_PKG_VERSION"),
                        PROTO_VERSION,
                        version,
                        proto
                    ))),
                )?;
                return Ok(2);
            }
            match resolve_root(&root) {
                Ok(root) => {
                    let be = LocalBackend::new(root, opts);
                    send(
                        w,
                        &Response::Hello {
                            proto: PROTO_VERSION,
                            version: env!("CARGO_PKG_VERSION").to_string(),
                            describe: be.describe(),
                        },
                    )?;
                    be
                }
                Err(e) => {
                    send(w, &Response::Err(e))?;
                    return Ok(2);
                }
            }
        }
        Some(_) => {
            send(
                w,
                &Response::Err(Error::protocol("the first message must be Hello")),
            )?;
            return Ok(2);
        }
    };

    let mut s = Session {
        temp_prefixes: HashSet::from([temp_prefix(be.run_id(), be.writer_id())]),
        be,
        writing: None,
        put: None,
        temp_dirs: HashSet::new(),
    };
    let ended = s.run(r, w);
    if !matches!(ended, Ok(true)) {
        // The client vanished, or the connection broke, without saying that all was
        // settled. Whatever this connection wrote and nobody published is litter.
        s.remove_leftover_temps();
    }
    ended.map(|_| 0)
}

impl Session {
    /// Handle requests until the connection ends. `Ok(true)` if the client said
    /// goodbye first.
    fn run<R: Read, W: Write>(&mut self, r: &mut BufReader<R>, w: &mut W) -> Result<bool> {
        loop {
            // About to wait for the client: it must have every reply first. While
            // more requests are already here, replies to `Put`s gather instead, so
            // that a burst of small files is answered with one write.
            if r.buffer().is_empty() {
                flush(w)?;
            }
            match read_frame::<_, Request>(r)? {
                None => return Ok(false),
                Some(Frame::Data(data)) => self.on_data(&data, w)?,
                Some(Frame::Msg(Request::Bye)) => return Ok(true),
                Some(Frame::Msg(req)) => self.handle(req, w)?,
            }
        }
    }

    /// Remove the temporary files this connection created that are still there.
    /// A committed file has been renamed away, so anything left under one of this
    /// connection's own names was never published.
    fn remove_leftover_temps(&mut self) {
        // A write still in progress cleans up after itself when dropped.
        self.writing = None;
        for dir in &self.temp_dirs {
            let path = dir.to_path(self.be.root());
            let Ok(rd) = std::fs::read_dir(&path) else {
                continue;
            };
            for entry in rd.flatten() {
                let name = entry.file_name();
                let name = name.as_bytes();
                let ours = temp_ids(name).is_some()
                    && self.temp_prefixes.iter().any(|p| name.starts_with(p));
                if ours && entry.file_type().is_ok_and(|t| t.is_file()) {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }

    fn remember_temp_dir(&mut self, path: &RelPath) {
        if let Some(dir) = path.parent()
            && !self.temp_dirs.contains(&dir)
        {
            self.temp_dirs.insert(dir);
        }
    }

    fn on_data<W: Write>(&mut self, data: &[u8], w: &mut W) -> Result<()> {
        if let Some(put) = self.put.take() {
            return self.finish_put(put, data, w);
        }
        // Data outside a write is a protocol violation; with no request to answer,
        // the only thing to do is drop it. The next request is still answered.
        let Some(wr) = self.writing.as_mut() else {
            return Ok(());
        };
        if wr.error.is_some() {
            return Ok(());
        }
        wr.hasher.update(data);
        if let Some(stream) = wr.stream.as_mut()
            && let Err(e) = stream.write(data)
        {
            wr.error = Some(e);
            if let Some(stream) = wr.stream.take() {
                stream.abort();
            }
        }
        Ok(())
    }

    fn finish_put<W: Write>(&mut self, put: PutHeader, data: &[u8], w: &mut W) -> Result<()> {
        let result = (|| {
            if data.len() as u64 != put.len {
                return Err(Error::protocol(format!(
                    "Put announced {} bytes and sent {}",
                    put.len,
                    data.len()
                )));
            }
            let path = put.path.clone().validated()?;
            // The names the client chooses are its own; remember their prefix.
            if let Some((run, writer)) = temp_ids(&put.token) {
                self.temp_prefixes.insert(temp_prefix(run, writer));
            }
            self.remember_temp_dir(&path);
            self.be.put_small(
                &path,
                &put.token,
                &put.meta,
                put.replace,
                &put.expected,
                data,
            )
        })();
        // The client reads these replies in bulk, later. Keeping each one short
        // bounds how much can pile up unread in the pipe (see PUT_WINDOW there).
        let result = result.map_err(|mut e| {
            if e.msg.len() > PUT_ERROR_MAX {
                let mut cut = PUT_ERROR_MAX;
                while !e.msg.is_char_boundary(cut) {
                    cut -= 1;
                }
                e.msg.truncate(cut);
                e.msg.push_str("...");
            }
            e
        });
        // Not flushed here; see the loop in `run`.
        match result {
            Ok(_) => write_msg(w, &Response::Ok),
            Err(e) => write_msg(w, &Response::Err(e)),
        }
    }

    fn handle<W: Write>(&mut self, req: Request, w: &mut W) -> Result<()> {
        // A Put header may only be followed by its data.
        if self.put.take().is_some() {
            return send(
                w,
                &Response::Err(Error::protocol("request where the data of a Put belongs")),
            );
        }
        // A write in progress may only be followed by its end.
        if self.writing.is_some()
            && !matches!(req, Request::WriteFinish { .. } | Request::WriteAbort)
        {
            if let Some(mut wr) = self.writing.take()
                && let Some(stream) = wr.stream.take()
            {
                stream.abort();
            }
            return send(
                w,
                &Response::Err(Error::protocol("request in the middle of a write")),
            );
        }
        match req {
            Request::Hello { .. } => send(w, &Response::Err(Error::protocol("second Hello"))),
            // Ends the session; handled by the caller.
            Request::Bye => Ok(()),
            Request::Caps => send(w, &Response::Caps(self.be.caps())),
            Request::PrepareDest => reply(w, self.be.prepare_dest().map(|_| Response::Ok)),
            Request::List { dir } => {
                self.list_one(dir, w)?;
                flush(w)
            }
            Request::ListMany { dirs } => {
                for dir in dirs {
                    self.list_one(dir, w)?;
                }
                flush(w)
            }
            Request::Stat { path } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.stat(&p))
                    .map(Response::Meta),
            ),
            Request::Readlink { path } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.readlink(&p))
                    .map(Response::Bytes),
            ),
            Request::Hash { path, want_md5 } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.hash(&p, want_md5))
                    .map(Response::Hashes),
            ),
            Request::Mkdir { path, mode } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.mkdir(&p, mode))
                    .map(|_| Response::Ok),
            ),
            Request::Symlink {
                path,
                target,
                mtime,
                replace,
            } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.symlink(&p, &target, mtime, replace))
                    .map(|_| Response::Ok),
            ),
            Request::SetMeta { path, meta } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.set_meta(&p, &meta))
                    .map(|_| Response::Ok),
            ),
            Request::SymlinkMany { links } => {
                let results = links
                    .into_iter()
                    .map(|l| {
                        l.path
                            .validated()
                            .and_then(|p| self.be.symlink(&p, &l.target, l.mtime, l.replace))
                    })
                    .collect();
                send(w, &Response::Results(results))
            }
            Request::FinishDirs { dirs } => {
                let results = dirs
                    .into_iter()
                    .map(|(path, meta)| {
                        path.validated().and_then(|p| self.be.ensure_dir(&p, &meta))
                    })
                    .collect();
                send(w, &Response::DirResults(results))
            }
            Request::RemoveTemp { path } => reply(
                w,
                path.validated()
                    .and_then(|p| self.be.remove_temp(&p))
                    .map(|_| Response::Ok),
            ),
            Request::Finish => reply(w, self.be.finish().map(|_| Response::Ok)),
            Request::OpenRead { path } => {
                self.read_one(path, None, w)?;
                flush(w)
            }
            Request::OpenReadRange { path, offset, len } => {
                self.read_one(path, Some((offset, len)), w)?;
                flush(w)
            }
            Request::ReadMany { paths } => {
                for path in paths {
                    self.read_one(path, None, w)?;
                }
                flush(w)
            }
            Request::Put {
                path,
                token,
                meta,
                replace,
                expected,
                len,
            } => {
                let put = PutHeader {
                    path,
                    token,
                    meta,
                    replace,
                    expected,
                    len,
                };
                if len == 0 {
                    self.finish_put(put, &[], w)
                } else {
                    self.put = Some(put);
                    Ok(())
                }
            }
            Request::Create {
                path,
                size_hint,
                meta,
                replace,
            } => {
                let created = path.validated().and_then(|p| {
                    self.remember_temp_dir(&p);
                    self.be.create(&p, size_hint, &meta, replace)
                });
                match created {
                    Ok(stream) => {
                        self.writing = Some(Writing {
                            stream: Some(stream),
                            error: None,
                            hasher: Hasher::new(),
                        });
                        send(w, &Response::Ok)
                    }
                    Err(e) => send(w, &Response::Err(e)),
                }
            }
            Request::WriteFinish { expected } => {
                let Some(mut wr) = self.writing.take() else {
                    return send(
                        w,
                        &Response::Err(Error::protocol("WriteFinish without a write")),
                    );
                };
                if let Some(e) = wr.error {
                    return send(w, &Response::Err(e));
                }
                let Some(stream) = wr.stream.take() else {
                    return send(w, &Response::Err(Error::other("write stream lost")));
                };
                let arrived = wr.hasher.finish();
                if arrived != expected {
                    stream.abort();
                    return send(
                        w,
                        &Response::Err(Error::verify(format!(
                            "data arrived different from what was sent ({})",
                            arrived.diff(&expected)
                        ))),
                    );
                }
                reply(w, stream.finish(&expected).map(Response::Pending))
            }
            Request::WriteAbort => {
                if let Some(mut wr) = self.writing.take()
                    && let Some(stream) = wr.stream.take()
                {
                    stream.abort();
                }
                send(w, &Response::Ok)
            }
            Request::CommitBatch { items } => {
                // Commit the items with valid paths in one batch; the others get
                // their error in place.
                let mut slots: Vec<Option<Error>> = Vec::with_capacity(items.len());
                let mut valid: Vec<Pending> = Vec::new();
                for item in items {
                    match item.path.clone().validated() {
                        Ok(_) => {
                            slots.push(None);
                            valid.push(item);
                        }
                        Err(e) => slots.push(Some(e)),
                    }
                }
                let mut done = self.be.commit_batch(valid).into_iter();
                let results = slots
                    .into_iter()
                    .map(|slot| match slot {
                        Some(e) => Err(e),
                        None => done
                            .next()
                            .unwrap_or_else(|| Err(Error::other("no result for this file"))),
                    })
                    .collect();
                send(w, &Response::Committed(results))
            }
            Request::Discard { items } => {
                for item in items {
                    if item.path.clone().validated().is_ok() {
                        self.be.discard(&item);
                    }
                }
                send(w, &Response::Ok)
            }
        }
    }

    /// Send one directory listing, in chunks, or an `Err` in its place. Does not
    /// flush, so several listings can share a buffer.
    fn list_one<W: Write>(&mut self, dir: RelPath, w: &mut W) -> Result<()> {
        let listing = match dir.validated().and_then(|d| self.be.list(&d)) {
            Ok(l) => l,
            Err(e) => return write_msg(w, &Response::Err(e)),
        };
        let mut entries = listing.entries;
        let mut bad = Some(listing.bad);
        loop {
            let rest = if entries.len() > LIST_CHUNK {
                entries.split_off(LIST_CHUNK)
            } else {
                Vec::new()
            };
            let more = !rest.is_empty();
            write_msg(
                w,
                &Response::Listing {
                    entries,
                    // The unreadable entries travel with the first chunk.
                    bad: bad.take().unwrap_or_default(),
                    more,
                },
            )?;
            if !more {
                break;
            }
            entries = rest;
        }
        Ok(())
    }

    /// Send one file: `Opened`, its data, `ReadEnd`; or an `Err` where either
    /// message would be. Does not flush, so several files can share a buffer.
    fn read_one<W: Write>(
        &mut self,
        path: RelPath,
        range: Option<(u64, u64)>,
        w: &mut W,
    ) -> Result<()> {
        let opened = path.validated().and_then(|p| match range {
            None => self.be.open_read(&p),
            Some((offset, len)) => self.be.open_read_range(&p, offset, len),
        });
        let mut stream = match opened {
            Ok(s) => s,
            Err(e) => return write_msg(w, &Response::Err(e)),
        };
        write_msg(w, &Response::Opened(stream.meta().clone()))?;
        let want = (stream.meta().size as usize).saturating_add(1);
        let mut buf = vec![0u8; want.clamp(4096, BUF_SIZE)];
        let mut hasher = Hasher::new();
        loop {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    hasher.update(&buf[..n]);
                    write_data(w, &buf[..n])?;
                }
                Err(e) => return write_msg(w, &Response::Err(e)),
            }
        }
        match stream.finish() {
            Ok(end) => write_msg(
                w,
                &Response::ReadEnd {
                    end,
                    digest: hasher.finish(),
                },
            ),
            Err(e) => write_msg(w, &Response::Err(e)),
        }
    }
}

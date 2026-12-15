//! The wire protocol between a brclone client and `brclone serve`, spoken
//! over the stdin and stdout of an ssh session.
//!
//! The server announces itself with a line of text (so that anything a remote shell
//! prints first can be skipped), then both sides exchange frames:
//!
//! ```text
//! [length: u32 LE] [tag: u8] [payload: length - 1 bytes]
//! ```
//!
//! Tag 1 carries a postcard-encoded `Request` or `Response`, tag 2 carries raw file
//! data. Every request gets exactly one response, except for the streaming
//! operations, which are described on `Request::OpenRead`, `Request::ReadMany` and
//! `Request::Create`.
//!
//! Nothing here needs a round trip per file or per directory. A client may send any
//! number of `Put` requests before reading their replies; `ReadMany` and `ListMany`
//! return many files and many listings for one request; directories are created by
//! what is written into them and finished off in one `FinishDirs`. On a link with
//! any latency that is the difference between a copy that takes seconds and one
//! that takes minutes.

use crate::backend::local::LocalOpts;
use crate::backend::{
    BadEntry, Caps, Committed, Entry, LinkSpec, MTime, Meta, Pending, ReadEnd, SetMeta,
};
use crate::error::{ErrKind, Error, Result};
use crate::hash::{Digest, Hashes};
use crate::relpath::RelPath;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};

/// Bumped whenever a message changes shape. Both ends must agree exactly.
pub const PROTO_VERSION: u32 = 5;

/// Printed by the server before the first frame.
pub const GREETING: &[u8] = b"\nbrclone-serve-ready\n";

/// Starts the line printed instead by the command that looks for brclone on the
/// remote host, when what it looks for (a helper, or a `brclone` on the `PATH`) is
/// not there. The rest of the line is what `uname -sm` says on that host, when the
/// command cared to ask.
pub const NOT_INSTALLED: &[u8] = b"\nbrclone-not-installed";

/// What the remote end said first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Greeting {
    /// The server is running and frames follow.
    Ready,
    /// Nothing started: the program that was looked for is not on that host. With
    /// the host's platform, if the remote command reported it.
    NotInstalled(Option<String>),
}

/// How much shell noise before the greeting is tolerated.
pub const MAX_NOISE: usize = 64 * 1024;

const TAG_MSG: u8 = 1;
const TAG_DATA: u8 = 2;

/// Upper bound for one frame; anything larger is a corrupted stream.
const MAX_FRAME: usize = 32 << 20;

/// Entries per listing frame.
pub const LIST_CHUNK: usize = 2048;

#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    /// First message. `root` is the directory everything else is relative to.
    Hello {
        proto: u32,
        version: String,
        root: Vec<u8>,
        opts: LocalOpts,
    },
    Caps,
    PrepareDest,
    /// Answered by one or more `Response::Listing`, the last with `more == false`.
    List {
        dir: RelPath,
    },
    Stat {
        path: RelPath,
    },
    Readlink {
        path: RelPath,
    },
    Hash {
        path: RelPath,
        want_md5: bool,
    },
    Mkdir {
        path: RelPath,
        mode: Option<u32>,
    },
    Symlink {
        path: RelPath,
        target: Vec<u8>,
        mtime: Option<MTime>,
        replace: bool,
    },
    SetMeta {
        path: RelPath,
        meta: SetMeta,
    },
    RemoveTemp {
        path: RelPath,
    },
    Finish,
    /// Answered by `Opened`, then data frames, then `ReadEnd` (or `Err` at any
    /// point instead).
    OpenRead {
        path: RelPath,
    },
    /// Answered by `Ok`. The client then sends data frames and ends with
    /// `WriteFinish` (answered by `Pending`) or `WriteAbort` (answered by `Ok`).
    Create {
        path: RelPath,
        size_hint: u64,
        meta: SetMeta,
        replace: bool,
    },
    WriteFinish {
        expected: Digest,
    },
    WriteAbort,
    CommitBatch {
        items: Vec<Pending>,
    },
    Discard {
        items: Vec<Pending>,
    },
    /// A whole small file in one request: this message, then one data frame with
    /// `len` bytes (none if `len` is 0). The server writes it to the temporary name
    /// `token`, which the client chose, so the client knows the pending file without
    /// waiting. Answered by `Ok` or `Err`; the client may read the answer later.
    Put {
        path: RelPath,
        token: Vec<u8>,
        meta: SetMeta,
        replace: bool,
        expected: Digest,
        len: u64,
    },
    /// Several files, one after the other. For each path in order the server sends
    /// `Opened`, data frames and `ReadEnd`; an `Err` in place of `Opened` or of
    /// `ReadEnd` ends that file only.
    ReadMany {
        paths: Vec<RelPath>,
    },
    /// As `OpenRead`, for `len` bytes from `offset` on. The digest at the end is of
    /// those bytes.
    OpenReadRange {
        path: RelPath,
        offset: u64,
        len: u64,
    },
    /// For each directory in order: `Listing` messages as for `List`, or one `Err`.
    ListMany {
        dirs: Vec<RelPath>,
    },
    /// Answered by `Results`, one per link, in order.
    SymlinkMany {
        links: Vec<LinkSpec>,
    },
    /// Make sure each directory exists and carries this metadata. Answered by
    /// `DirResults`, one per directory, in order.
    FinishDirs {
        dirs: Vec<(RelPath, SetMeta)>,
    },
    /// The client is done and everything it wrote was committed or discarded. A
    /// connection that ends without it makes the server remove the temporary files
    /// it wrote that are still there. Not answered.
    Bye,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Response {
    Hello {
        proto: u32,
        version: String,
        describe: String,
    },
    Ok,
    Err(Error),
    Caps(Caps),
    Listing {
        entries: Vec<Entry>,
        bad: Vec<BadEntry>,
        more: bool,
    },
    Meta(Option<Meta>),
    Bytes(Vec<u8>),
    Hashes(Hashes),
    Opened(Meta),
    /// End of a read stream, with the digest of everything the server sent.
    ReadEnd {
        end: ReadEnd,
        digest: Digest,
    },
    Pending(Pending),
    Committed(Vec<std::result::Result<Committed, Error>>),
    Results(Vec<std::result::Result<(), Error>>),
    /// Per directory: `Err` if it is not there, `Ok(Some(text))` if it is but its
    /// metadata could not be set.
    DirResults(Vec<std::result::Result<Option<String>, Error>>),
}

/// A frame as received.
pub enum Frame<M> {
    Msg(M),
    Data(Vec<u8>),
}

fn io_err(e: std::io::Error, what: &str) -> Error {
    Error::new(ErrKind::Remote, format!("connection {what} failed: {e}"))
}

pub fn write_msg<W: Write, M: Serialize>(w: &mut W, msg: &M) -> Result<()> {
    let body = postcard::to_stdvec(msg)
        .map_err(|e| Error::protocol(format!("cannot encode message: {e}")))?;
    if body.len() + 1 > MAX_FRAME {
        return Err(Error::protocol("message too large for one frame"));
    }
    let len = (body.len() + 1) as u32;
    w.write_all(&len.to_le_bytes())
        .and_then(|_| w.write_all(&[TAG_MSG]))
        .and_then(|_| w.write_all(&body))
        .map_err(|e| io_err(e, "write"))
}

pub fn write_data<W: Write>(w: &mut W, data: &[u8]) -> Result<()> {
    // Split so that no frame exceeds the limit whatever the caller passes.
    for chunk in data.chunks(MAX_FRAME / 2) {
        let len = (chunk.len() + 1) as u32;
        w.write_all(&len.to_le_bytes())
            .and_then(|_| w.write_all(&[TAG_DATA]))
            .and_then(|_| w.write_all(chunk))
            .map_err(|e| io_err(e, "write"))?;
    }
    Ok(())
}

/// Read one frame. `Ok(None)` means the peer closed the connection cleanly between
/// frames.
pub fn read_frame<R: Read, M: DeserializeOwned>(r: &mut R) -> Result<Option<Frame<M>>> {
    let mut head = [0u8; 4];
    let mut got = 0;
    while got < head.len() {
        match r.read(&mut head[got..]) {
            Ok(0) if got == 0 => return Ok(None),
            Ok(0) => return Err(Error::remote("connection closed in the middle of a frame")),
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_err(e, "read")),
        }
    }
    let len = u32::from_le_bytes(head) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(Error::protocol(format!(
            "bad frame length {len}; the stream is corrupted or the peer is not brclone"
        )));
    }
    let mut tag = [0u8; 1];
    r.read_exact(&mut tag).map_err(|e| io_err(e, "read"))?;
    let mut body = vec![0u8; len - 1];
    r.read_exact(&mut body).map_err(|e| io_err(e, "read"))?;
    match tag[0] {
        TAG_MSG => {
            let msg = postcard::from_bytes(&body)
                .map_err(|e| Error::protocol(format!("cannot decode message: {e}")))?;
            Ok(Some(Frame::Msg(msg)))
        }
        TAG_DATA => Ok(Some(Frame::Data(body))),
        other => Err(Error::protocol(format!("unknown frame tag {other}"))),
    }
}

/// Skip whatever the remote shell printed until the server's greeting appears.
pub fn await_greeting<R: Read>(r: &mut R) -> Result<Greeting> {
    let mut seen: Vec<u8> = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match r.read(&mut byte) {
            Ok(0) => {
                let shown = String::from_utf8_lossy(&seen);
                let shown = shown.trim();
                let hint = "brclone did not start on the remote end";
                return Err(Error::remote(if shown.is_empty() {
                    hint.to_string()
                } else {
                    format!("{hint}; the remote end printed: {shown}")
                }));
            }
            Ok(_) => {
                seen.push(byte[0]);
                if seen.ends_with(GREETING) {
                    return Ok(Greeting::Ready);
                }
                if byte[0] == b'\n'
                    && let Some(at) = seen[..seen.len() - 1].iter().rposition(|&b| b == b'\n')
                    && let Some(rest) = seen[at..seen.len() - 1].strip_prefix(NOT_INSTALLED)
                {
                    let platform = String::from_utf8_lossy(rest).trim().to_string();
                    return Ok(Greeting::NotInstalled(
                        (!platform.is_empty()).then_some(platform),
                    ));
                }
                if seen.len() > MAX_NOISE {
                    return Err(Error::remote(
                        "the remote end printed too much before brclone started",
                    ));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(io_err(e, "read")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::Kind;
    use std::io::Cursor;

    fn round_trip<M: Serialize + DeserializeOwned>(msg: &M) -> M {
        let mut buf = Vec::new();
        write_msg(&mut buf, msg).unwrap();
        match read_frame::<_, M>(&mut Cursor::new(buf)).unwrap().unwrap() {
            Frame::Msg(m) => m,
            Frame::Data(_) => panic!("expected a message"),
        }
    }

    #[test]
    fn messages_survive_the_wire() {
        let digest = Digest {
            size: u64::MAX,
            crc32: 0xdead_beef,
            xxh3: u128::MAX - 5,
        };
        match round_trip(&Request::WriteFinish { expected: digest }) {
            Request::WriteFinish { expected } => assert_eq!(expected, digest),
            other => panic!("{other:?}"),
        }
        let meta = Meta {
            kind: Kind::File,
            size: 1 << 40,
            mtime: Some(MTime {
                sec: -5,
                nsec: 999_999_999,
            }),
            mode: Some(0o640),
            id: Some((7, 9)),
            xattrs: Some(vec![(b"user.note".to_vec(), vec![0, 255, 7])]),
        };
        match round_trip(&Response::Meta(Some(meta.clone()))) {
            Response::Meta(Some(m)) => assert_eq!(m, meta),
            other => panic!("{other:?}"),
        }
        let results = vec![
            Ok(Committed {
                verify: "media-readback".into(),
                media_confirmed: Some(true),
                warnings: vec!["w".into()],
                read_back: Some(digest),
            }),
            Err(Error::verify("mismatch")),
        ];
        match round_trip(&Response::Committed(results)) {
            Response::Committed(v) => {
                assert!(v[0].is_ok());
                assert_eq!(v[1].as_ref().unwrap_err().kind, ErrKind::Verify);
            }
            other => panic!("{other:?}"),
        }
        let name = b"odd\xff\nname".to_vec();
        match round_trip(&Request::Symlink {
            path: RelPath::from_bytes(b"a/b").unwrap(),
            target: name.clone(),
            mtime: None,
            replace: true,
        }) {
            Request::Symlink {
                target, replace, ..
            } => {
                assert_eq!(target, name);
                assert!(replace);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn data_frames_and_clean_eof() {
        let mut buf = Vec::new();
        write_data(&mut buf, b"hello").unwrap();
        write_data(&mut buf, b"").unwrap();
        let mut cur = Cursor::new(buf);
        match read_frame::<_, Response>(&mut cur).unwrap().unwrap() {
            Frame::Data(d) => assert_eq!(d, b"hello"),
            Frame::Msg(_) => panic!(),
        }
        assert!(read_frame::<_, Response>(&mut cur).unwrap().is_none());
    }

    #[test]
    fn a_truncated_or_absurd_frame_is_an_error() {
        let mut buf = Vec::new();
        write_data(&mut buf, b"hello world").unwrap();
        buf.truncate(buf.len() - 3);
        assert!(read_frame::<_, Response>(&mut Cursor::new(buf)).is_err());

        let huge = (u32::MAX).to_le_bytes().to_vec();
        assert!(read_frame::<_, Response>(&mut Cursor::new(huge)).is_err());
        let zero = 0u32.to_le_bytes().to_vec();
        assert!(read_frame::<_, Response>(&mut Cursor::new(zero)).is_err());
    }

    #[test]
    fn a_path_from_the_wire_is_not_trusted_until_validated() {
        // Deserialization does not validate; whoever receives a path must.
        let evil: RelPath =
            postcard::from_bytes(&postcard::to_stdvec(&b"../../etc".to_vec()).unwrap()).unwrap();
        assert!(evil.validated().is_err());
    }

    #[test]
    fn greeting_is_found_after_shell_noise() {
        let mut stream = b"Welcome to box!\nLast login: yesterday\n".to_vec();
        stream.extend_from_slice(GREETING);
        stream.extend_from_slice(b"rest");
        let mut cur = Cursor::new(stream);
        assert_eq!(await_greeting(&mut cur).unwrap(), Greeting::Ready);
        let mut rest = Vec::new();
        cur.read_to_end(&mut rest).unwrap();
        assert_eq!(rest, b"rest");

        let err = await_greeting(&mut Cursor::new(
            b"bash: brclone: command not found\n".to_vec(),
        ))
        .unwrap_err();
        assert!(err.msg.contains("command not found"), "{err}");
        assert!(err.msg.contains("did not start"), "{err}");
    }

    #[test]
    fn a_missing_program_is_told_apart_from_a_running_server() {
        let greet = |text: &[u8]| await_greeting(&mut Cursor::new(text.to_vec())).unwrap();
        assert_eq!(
            greet(b"Last login: yesterday\n\nbrclone-not-installed\n"),
            Greeting::NotInstalled(None)
        );
        assert_eq!(
            greet(b"\nbrclone-not-installed Linux aarch64\n"),
            Greeting::NotInstalled(Some("Linux aarch64".to_string()))
        );
        // Only at the start of a line.
        assert_eq!(
            greet(b"say brclone-not-installed x\n\nbrclone-serve-ready\n"),
            Greeting::Ready
        );
    }
}

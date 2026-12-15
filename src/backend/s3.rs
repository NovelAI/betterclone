//! S3 and S3-compatible object stores.
//!
//! Integrity on upload rests on the store itself, where the store can be trusted
//! with it: every `PutObject` and every part of a multipart upload carries its
//! CRC32, multipart uploads are completed with the CRC32 of the whole object, and
//! the store refuses data that does not match. A `HeadObject` afterwards confirms
//! the size and checksum it recorded.
//!
//! Whether a store can be trusted is tested, not assumed. Some S3-compatible servers
//! accept a wrong checksum without complaint and then report that same wrong value
//! back, which would make the scheme above verify nothing. So before the first
//! upload the destination is sent a small object with a deliberately wrong CRC32.
//! Only a store that refuses it is treated as validating. Every other store gets an
//! MD5 per request, and each object is downloaded again and hashed.
//!
//! An object store has no directories, no symlinks and no rename, so there is no
//! temporary name: an upload either replaces the object atomically or does nothing.
//!
//! The engine is synchronous; this backend owns a tokio runtime and blocks on it.

use super::{
    Backend, BadEntry, Caps, Committed, Entry, Kind, Listing, MTime, Meta, Pending, ReadEnd,
    ReadStream, SetMeta, WriteStream,
};
use crate::error::{ErrKind, Error, Result};
use crate::hash::{Digest, Hasher, Hashes};
use crate::md5::{self, Md5};
use crate::relpath::RelPath;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::{
    BehaviorVersion, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, ChecksumType, CompletedMultipartUpload, CompletedPart,
    ServerSideEncryption,
};
use base64::Engine as _;
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;
use tokio::runtime::Runtime;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

/// Object metadata keys. `mtime` is the key rclone uses, in the same format, so
/// objects written by either tool compare as up to date for the other.
const META_MTIME: &str = "mtime";
const META_MODE: &str = "brclone-mode";
const META_XXH3: &str = "brclone-xxh3";
const META_CRC32: &str = "brclone-crc32";

/// S3 allows at most this many parts in one upload.
const MAX_PARTS: u64 = 10_000;
const MIB: u64 = 1024 * 1024;

#[derive(Debug, Clone)]
/// An access key pair, with the session token of temporary ones.
pub struct Keys {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

pub struct S3Cfg {
    pub bucket: String,
    /// Key prefix without leading or trailing slash; empty for the whole bucket.
    pub prefix: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub profile: Option<String>,
    pub path_style: bool,
    /// Keys to sign with, in place of whatever the AWS environment variables and
    /// config files would give. This is how two stores are used in one run.
    pub keys: Option<Keys>,
    /// Multipart part size in bytes.
    pub part_size: u64,
    /// Always verify uploads by downloading the object again.
    pub verify_download: bool,
    /// Transfers running at once, used to size the pool of part uploads.
    pub concurrency: usize,
}

/// Whether the store validates CRC32 checksums on upload. `CK_UNKNOWN` until the
/// probe has run (a destination is always probed before the first upload).
const CK_UNKNOWN: u8 = 0;
const CK_VALIDATES: u8 = 1;
const CK_NO: u8 = 2;

struct Inner {
    rt: Runtime,
    client: Client,
    bucket: String,
    prefix: String,
    part_size: u64,
    verify_download: bool,
    checksums: AtomicU8,
    /// Bounds how many part buffers are in memory at once across all uploads.
    part_slots: Arc<Semaphore>,
}

pub struct S3Backend {
    inner: Arc<Inner>,
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn crc_b64(crc: u32) -> String {
    b64(&crc.to_be_bytes())
}

/// Decode a full-object CRC32 as S3 reports it. A composite checksum (`value-N`,
/// computed over part checksums) says nothing about the bytes as a whole.
fn parse_crc(value: Option<&str>, kind: Option<&ChecksumType>) -> Option<u32> {
    let value = value?;
    if value.contains('-') || matches!(kind, Some(ChecksumType::Composite)) {
        return None;
    }
    let raw = base64::engine::general_purpose::STANDARD
        .decode(value)
        .ok()?;
    let bytes: [u8; 4] = raw.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

/// An ETag is the MD5 of the content only for objects uploaded in one request and
/// not encrypted with a KMS or customer key.
fn parse_etag_md5(etag: Option<&str>, sse: Option<&ServerSideEncryption>) -> Option<[u8; 16]> {
    if matches!(
        sse,
        Some(ServerSideEncryption::AwsKms) | Some(ServerSideEncryption::AwsKmsDsse)
    ) {
        return None;
    }
    md5::from_hex(etag?.trim_matches('"'))
}

fn classify(code: Option<&str>, status: Option<u16>) -> ErrKind {
    match code {
        Some("NoSuchKey") | Some("NotFound") | Some("NoSuchBucket") | Some("NoSuchUpload") => {
            return ErrKind::NotFound;
        }
        Some("AccessDenied")
        | Some("InvalidAccessKeyId")
        | Some("SignatureDoesNotMatch")
        | Some("ExpiredToken")
        | Some("AllAccessDisabled") => return ErrKind::PermissionDenied,
        Some("BadDigest")
        | Some("InvalidDigest")
        | Some("XAmzContentChecksumMismatch")
        | Some("XAmzContentSHA256Mismatch") => return ErrKind::Verify,
        Some("NotImplemented") | Some("InvalidObjectState") | Some("MethodNotAllowed") => {
            return ErrKind::Unsupported;
        }
        Some("EntityTooLarge") | Some("QuotaExceeded") | Some("ServiceQuotaExceeded") => {
            return ErrKind::NoSpace;
        }
        Some("KeyTooLongError") | Some("InvalidObjectName") => return ErrKind::InvalidName,
        _ => {}
    }
    match status {
        Some(404) => ErrKind::NotFound,
        Some(401) | Some(403) => ErrKind::PermissionDenied,
        Some(501) => ErrKind::Unsupported,
        Some(507) => ErrKind::NoSpace,
        Some(s) if s >= 500 || s == 429 || s == 408 => ErrKind::Io,
        Some(_) => ErrKind::Other,
        // No HTTP response at all: the connection failed or timed out.
        None => ErrKind::Remote,
    }
}

fn s3_err<E>(e: SdkError<E>, what: &str, key: &str) -> Error
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    let status = e.raw_response().map(|r| r.status().as_u16());
    let kind = classify(e.code(), status);
    Error::new(
        kind,
        format!("{what} s3 object {key:?}: {}", DisplayErrorContext(&e)),
    )
}

/// An error while reading an object's body. The SDK checks the stream against the
/// recorded checksum when one was requested and reports a mismatch here, as the
/// cause of a "streaming error".
fn body_err(e: aws_sdk_s3::primitives::ByteStreamError, key: &str) -> Error {
    let text = DisplayErrorContext(&e).to_string();
    let kind = if text.to_ascii_lowercase().contains("checksum") {
        ErrKind::Verify
    } else {
        ErrKind::Remote
    };
    Error::new(kind, format!("download s3 object {key:?}: {text}"))
}

/// Whether an upload was refused because the store does not understand the
/// additional-checksum headers at all (as opposed to the checksum being wrong).
fn checksum_unsupported(e: &Error) -> bool {
    if e.kind == ErrKind::Verify {
        return false;
    }
    let msg = e.msg.to_ascii_lowercase();
    e.kind == ErrKind::Unsupported
        || (msg.contains("checksum") && !msg.contains("mismatch"))
        || msg.contains("x-amz-sdk-checksum-algorithm")
        || msg.contains("x-amz-checksum")
}

impl Inner {
    fn block<F: Future>(&self, f: F) -> F::Output {
        self.rt.block_on(f)
    }

    fn key(&self, path: &RelPath) -> Result<String> {
        let rel = path.as_str().ok_or_else(|| {
            Error::new(
                ErrKind::InvalidName,
                format!("{path}: S3 keys must be valid UTF-8"),
            )
        })?;
        Ok(match (self.prefix.is_empty(), rel.is_empty()) {
            (true, _) => rel.to_string(),
            (false, true) => self.prefix.clone(),
            (false, false) => format!("{}/{rel}", self.prefix),
        })
    }

    /// The key prefix that everything directly inside `dir` starts with.
    fn dir_prefix(&self, dir: &RelPath) -> Result<String> {
        let key = self.key(dir)?;
        Ok(if key.is_empty() {
            key
        } else {
            format!("{key}/")
        })
    }

    fn checksums(&self) -> u8 {
        self.checksums.load(Ordering::Relaxed)
    }

    fn no_checksums(&self, why: &str) {
        if self.checksums.swap(CK_NO, Ordering::Relaxed) != CK_NO {
            eprintln!(
                "brclone: s3://{} cannot be relied on to validate CRC32 checksums ({why}); \
                 uploads are sent with an MD5 per request and verified by downloading each \
                 object again",
                self.bucket
            );
        }
    }

    /// Find out whether the store validates CRC32 on upload by sending it an object
    /// whose checksum is wrong on purpose.
    fn probe_checksums(&self) -> Result<()> {
        if self.checksums() != CK_UNKNOWN {
            return Ok(());
        }
        let key = format!(
            "{}.brclone-probe-{:08x}",
            self.dir_prefix(&RelPath::root())?,
            super::random_u32()
        );
        let body: &'static [u8] = b"brclone checksum probe\n";
        let wrong = crc32fast::hash(body) ^ 0xffff_ffff;
        let res = self.block(
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(&key)
                .content_length(body.len() as i64)
                .checksum_crc32(crc_b64(wrong))
                .body(ByteStream::from_static(body))
                .send(),
        );
        match res {
            Err(e) => {
                let err = s3_err(e, "probe", &key);
                match err.kind {
                    // Refused because the checksum does not match: this store
                    // checks what it is given.
                    ErrKind::Verify => {
                        self.checksums.store(CK_VALIDATES, Ordering::Relaxed);
                        Ok(())
                    }
                    // Not allowed to write, bucket missing, or no answer at all:
                    // nothing can be uploaded, and saying so now beats failing
                    // every file.
                    ErrKind::PermissionDenied
                    | ErrKind::NotFound
                    | ErrKind::Io
                    | ErrKind::Remote
                    | ErrKind::NoSpace => Err(Error::new(
                        err.kind,
                        format!("cannot write to s3://{}: {}", self.bucket, err.msg),
                    )),
                    // Refused for another reason: the header itself is not
                    // understood.
                    _ => {
                        self.no_checksums("the checksum header was refused");
                        Ok(())
                    }
                }
            }
            Ok(_) => {
                self.no_checksums("an upload with a deliberately wrong CRC32 was accepted");
                // The probe object exists only on stores that accepted it. It is
                // this run's own object; remove it.
                let del = self.block(
                    self.client
                        .delete_object()
                        .bucket(&self.bucket)
                        .key(&key)
                        .send(),
                );
                if let Err(e) = del {
                    eprintln!(
                        "brclone: could not remove the probe object s3://{}/{key} ({}); \
                         it is {} bytes and safe to delete",
                        self.bucket,
                        DisplayErrorContext(&e),
                        body.len()
                    );
                }
                Ok(())
            }
        }
    }

    fn head(&self, key: &str) -> Result<Option<Head>> {
        let res = self.block(
            self.client
                .head_object()
                .bucket(&self.bucket)
                .key(key)
                .checksum_mode(ChecksumMode::Enabled)
                .send(),
        );
        match res {
            Ok(out) => Ok(Some(Head {
                size: out.content_length().unwrap_or(0).max(0) as u64,
                crc32: parse_crc(out.checksum_crc32(), out.checksum_type()),
                md5: parse_etag_md5(out.e_tag(), out.server_side_encryption()),
                last_modified: out.last_modified().map(|t| MTime {
                    sec: t.secs(),
                    nsec: t.subsec_nanos(),
                }),
                metadata: out.metadata().cloned().unwrap_or_default(),
            })),
            Err(e) => {
                let err = s3_err(e, "head", key);
                if err.kind == ErrKind::NotFound {
                    Ok(None)
                } else {
                    Err(err)
                }
            }
        }
    }

    /// Download an object and hash it.
    fn download_digest(&self, key: &str, want_md5: bool) -> Result<(Digest, Option<[u8; 16]>)> {
        self.block(async {
            let out = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|e| s3_err(e, "download", key))?;
            let mut body = out.body;
            let mut h = Hasher::new();
            let mut m = want_md5.then(Md5::new);
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|e| body_err(e, key))?;
                h.update(&chunk);
                if let Some(m) = m.as_mut() {
                    m.update(&chunk);
                }
            }
            Ok((h.finish(), m.map(|m| m.finish())))
        })
    }
}

struct Head {
    size: u64,
    crc32: Option<u32>,
    md5: Option<[u8; 16]>,
    last_modified: Option<MTime>,
    metadata: HashMap<String, String>,
}

impl Head {
    fn meta(&self) -> Meta {
        Meta {
            kind: Kind::File,
            size: self.size,
            mtime: self
                .metadata
                .get(META_MTIME)
                .and_then(|s| MTime::from_decimal(s))
                .or(self.last_modified),
            mode: self
                .metadata
                .get(META_MODE)
                .and_then(|s| u32::from_str_radix(s, 8).ok())
                .map(|m| m & 0o7777),
            id: None,
            xattrs: None,
        }
    }
}

fn dir_meta() -> Meta {
    Meta {
        kind: Kind::Dir,
        size: 0,
        mtime: None,
        mode: None,
        id: None,
        xattrs: None,
    }
}

impl S3Backend {
    pub fn connect(cfg: S3Cfg) -> Result<S3Backend> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .thread_name("brclone-s3")
            .build()
            .map_err(|e| Error::other(format!("cannot start the S3 runtime: {e}")))?;
        let client = rt.block_on(async {
            let mut loader = aws_config::defaults(BehaviorVersion::latest());
            if let Some(profile) = &cfg.profile {
                loader = loader.profile_name(profile);
            }
            if let Some(region) = &cfg.region {
                loader = loader.region(Region::new(region.clone()));
            }
            if let Some(endpoint) = &cfg.endpoint {
                loader = loader.endpoint_url(endpoint);
            }
            if let Some(keys) = &cfg.keys {
                loader = loader.credentials_provider(aws_sdk_s3::config::Credentials::new(
                    keys.access_key_id.clone(),
                    keys.secret_access_key.clone(),
                    keys.session_token.clone(),
                    None,
                    "brclone-environment",
                ));
            }
            let sdk = loader.load().await;
            let mut b = aws_sdk_s3::config::Builder::from(&sdk)
                // This backend sends its own CRC32; the SDK must not add another
                // checksum, least of all when the store turns out not to take any.
                .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
                // Downloads are compared here, against the digest of what was sent
                // or against the checksum the store recorded, with errors that say
                // which. The SDK only checks on its own where a request asks for the
                // recorded checksum.
                .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
            if sdk.region().is_none() {
                // Stores other than AWS mostly ignore the region, but the request
                // signature needs one.
                b = b.region(Region::new("us-east-1"));
            }
            if cfg.path_style {
                b = b.force_path_style(true);
            }
            Client::from_conf(b.build())
        });
        let part_size = cfg.part_size.max(5 * MIB);
        Ok(S3Backend {
            inner: Arc::new(Inner {
                rt,
                client,
                bucket: cfg.bucket,
                prefix: cfg.prefix.trim_matches('/').to_string(),
                part_size,
                verify_download: cfg.verify_download,
                checksums: AtomicU8::new(CK_UNKNOWN),
                part_slots: Arc::new(Semaphore::new(cfg.concurrency.max(1) + 4)),
            }),
        })
    }

    /// One cheap request that fails early on wrong credentials, a missing bucket or
    /// an unreachable endpoint.
    fn probe(&self) -> Result<()> {
        let i = &self.inner;
        i.block(
            i.client
                .list_objects_v2()
                .bucket(&i.bucket)
                .max_keys(1)
                .send(),
        )
        .map(|_| ())
        .map_err(|e| {
            let status = e.raw_response().map(|r| r.status().as_u16());
            Error::new(
                classify(e.code(), status),
                format!("cannot list s3://{}: {}", i.bucket, DisplayErrorContext(&e)),
            )
        })
    }
}

struct S3Read {
    inner: Arc<Inner>,
    key: String,
    body: ByteStream,
    meta: Meta,
    crc: crc32fast::Hasher,
    md5: Option<Md5>,
    want_crc: Option<u32>,
    want_md5: Option<[u8; 16]>,
    received: u64,
    chunk: Bytes,
    done: bool,
}

impl ReadStream for S3Read {
    fn meta(&self) -> &Meta {
        &self.meta
    }

    fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        loop {
            if !self.chunk.is_empty() {
                let n = self.chunk.len().min(buf.len());
                buf[..n].copy_from_slice(&self.chunk[..n]);
                self.chunk = self.chunk.slice(n..);
                return Ok(n);
            }
            if self.done {
                return Ok(0);
            }
            match self.inner.rt.block_on(self.body.next()) {
                None => self.done = true,
                Some(Ok(chunk)) => {
                    self.received += chunk.len() as u64;
                    self.crc.update(&chunk);
                    if let Some(m) = self.md5.as_mut() {
                        m.update(&chunk);
                    }
                    self.chunk = chunk;
                }
                Some(Err(e)) => return Err(body_err(e, &self.key)),
            }
        }
    }

    fn finish(self: Box<Self>) -> Result<ReadEnd> {
        if self.received != self.meta.size {
            return Err(Error::new(
                ErrKind::Remote,
                format!(
                    "s3 object {:?}: received {} of {} bytes",
                    self.key, self.received, self.meta.size
                ),
            ));
        }
        let mut source_check = None;
        if let Some(want) = self.want_crc {
            let got = self.crc.finalize();
            if got != want {
                return Err(Error::verify(format!(
                    "s3 object {:?}: downloaded data has crc32 {got:08x}, the store recorded {want:08x}",
                    self.key
                )));
            }
            source_check = Some("s3-crc32".to_string());
        } else if let (Some(want), Some(m)) = (self.want_md5, self.md5) {
            let got = m.finish();
            if got != want {
                return Err(Error::verify(format!(
                    "s3 object {:?}: downloaded data has md5 {}, the ETag says {}",
                    self.key,
                    md5::to_hex(&got),
                    md5::to_hex(&want)
                )));
            }
            source_check = Some("s3-etag-md5".to_string());
        }
        // A GET returns one version of the object from start to end; it cannot
        // change under the reader the way a file can.
        Ok(ReadEnd {
            meta_after: self.meta,
            source_check,
        })
    }
}

struct Multipart {
    upload_id: String,
    parts: Vec<JoinHandle<Result<CompletedPart>>>,
    /// Set by any part that fails, so the rest of the file is not uploaded in vain.
    failed: Arc<AtomicBool>,
}

struct S3Write {
    inner: Arc<Inner>,
    path: RelPath,
    key: String,
    meta: SetMeta,
    replace: bool,
    part_size: usize,
    buf: Vec<u8>,
    mpu: Option<Multipart>,
    /// Whether this upload carries CRC32 checksums (decided before the first byte).
    with_crc: bool,
    finished: bool,
}

impl S3Write {
    fn metadata(&self, expected: Option<&Digest>) -> HashMap<String, String> {
        let mut m = HashMap::new();
        if let Some(mt) = self.meta.mtime {
            m.insert(META_MTIME.to_string(), mt.to_decimal());
        }
        if let Some(mode) = self.meta.mode {
            m.insert(META_MODE.to_string(), format!("{:o}", mode & 0o7777));
        }
        if let Some(d) = expected {
            m.insert(META_XXH3.to_string(), d.xxh3_hex());
            m.insert(META_CRC32.to_string(), d.crc32_hex());
        }
        m
    }

    fn start_multipart(&mut self) -> Result<()> {
        let i = &self.inner;
        // The digest of the whole file is not known yet, so a multipart object
        // carries mtime and mode but not the recorded xxh3.
        let mut req = i
            .client
            .create_multipart_upload()
            .bucket(&i.bucket)
            .key(&self.key)
            .set_metadata(Some(self.metadata(None)));
        if self.with_crc {
            req = req
                .checksum_algorithm(ChecksumAlgorithm::Crc32)
                .checksum_type(ChecksumType::FullObject);
        }
        let out = i
            .block(req.send())
            .map_err(|e| s3_err(e, "start multipart upload of", &self.key))?;
        let upload_id = out
            .upload_id()
            .ok_or_else(|| Error::protocol("the store returned no upload id"))?
            .to_string();
        self.mpu = Some(Multipart {
            upload_id,
            parts: Vec::new(),
            failed: Arc::new(AtomicBool::new(false)),
        });
        Ok(())
    }

    /// Hand one full part to the runtime for upload.
    fn start_part(&mut self, data: Vec<u8>) -> Result<()> {
        if self.mpu.is_none() {
            match self.start_multipart() {
                Ok(()) => {}
                Err(e) if self.with_crc && checksum_unsupported(&e) => {
                    self.inner.no_checksums("multipart checksums were refused");
                    self.with_crc = false;
                    self.start_multipart()?;
                }
                Err(e) => return Err(e),
            }
        }
        let inner = self.inner.clone();
        let mpu = self.mpu.as_mut().expect("multipart upload started");
        if mpu.failed.load(Ordering::Relaxed) {
            return Err(Error::new(
                ErrKind::Remote,
                format!("an earlier part of {:?} failed to upload", self.key),
            ));
        }
        let part_number = mpu.parts.len() as i32 + 1;
        // Waiting here is what bounds memory: no more part buffers exist than
        // there are slots.
        let permit = inner
            .block(inner.part_slots.clone().acquire_owned())
            .map_err(|_| Error::other("the S3 runtime is shutting down"))?;
        let with_crc = self.with_crc;
        let key = self.key.clone();
        let upload_id = mpu.upload_id.clone();
        let failed = mpu.failed.clone();
        let task_inner = inner.clone();
        let handle = inner.rt.spawn(async move {
            let _permit = permit;
            let i = &task_inner;
            let crc = crc32fast::hash(&data);
            let mut req = i
                .client
                .upload_part()
                .bucket(&i.bucket)
                .key(&key)
                .upload_id(&upload_id)
                .part_number(part_number)
                .content_length(data.len() as i64);
            if with_crc {
                req = req.checksum_crc32(crc_b64(crc));
            } else {
                let mut m = Md5::new();
                m.update(&data);
                req = req.content_md5(b64(&m.finish()));
            }
            let res = req.body(ByteStream::from(Bytes::from(data))).send().await;
            match res {
                Ok(out) => {
                    let mut part = CompletedPart::builder()
                        .part_number(part_number)
                        .set_e_tag(out.e_tag().map(str::to_string));
                    if with_crc {
                        part = part.checksum_crc32(crc_b64(crc));
                    }
                    Ok(part.build())
                }
                Err(e) => {
                    failed.store(true, Ordering::Relaxed);
                    Err(s3_err(e, &format!("upload part {part_number} of"), &key))
                }
            }
        });
        mpu.parts.push(handle);
        Ok(())
    }

    fn abort_multipart(&mut self) {
        let Some(mpu) = self.mpu.take() else { return };
        let i = &self.inner;
        for part in &mpu.parts {
            part.abort();
        }
        let res = i.block(
            i.client
                .abort_multipart_upload()
                .bucket(&i.bucket)
                .key(&self.key)
                .upload_id(&mpu.upload_id)
                .send(),
        );
        if let Err(e) = res {
            eprintln!(
                "brclone: could not abort the multipart upload {} of s3://{}/{} ({}); \
                 its parts stay in the bucket until it is aborted",
                mpu.upload_id,
                i.bucket,
                self.key,
                DisplayErrorContext(&e)
            );
        }
    }

    fn put_single(&self, expected: &Digest, with_crc: bool) -> Result<()> {
        let i = &self.inner;
        let mut req = i
            .client
            .put_object()
            .bucket(&i.bucket)
            .key(&self.key)
            .content_length(self.buf.len() as i64)
            .set_metadata(Some(self.metadata(Some(expected))));
        if with_crc {
            req = req.checksum_crc32(crc_b64(expected.crc32));
        } else {
            let mut m = Md5::new();
            m.update(&self.buf);
            req = req.content_md5(b64(&m.finish()));
        }
        let body = ByteStream::from(Bytes::copy_from_slice(&self.buf));
        i.block(req.body(body).send())
            .map(|_| ())
            .map_err(|e| s3_err(e, "upload", &self.key))
    }

    fn complete_multipart(&mut self, expected: &Digest) -> Result<()> {
        let inner = self.inner.clone();
        let mpu = self.mpu.as_mut().expect("multipart upload started");
        let handles = std::mem::take(&mut mpu.parts);
        let mut parts = Vec::with_capacity(handles.len());
        let mut first_err = None;
        for handle in handles {
            match inner.block(handle) {
                Ok(Ok(part)) => parts.push(part),
                Ok(Err(e)) => {
                    first_err.get_or_insert(e);
                }
                Err(e) => {
                    first_err.get_or_insert(Error::other(format!("part upload task failed: {e}")));
                }
            }
        }
        if let Some(e) = first_err {
            return Err(e);
        }
        let mut req = inner
            .client
            .complete_multipart_upload()
            .bucket(&inner.bucket)
            .key(&self.key)
            .upload_id(&mpu.upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            );
        if self.with_crc {
            req = req
                .checksum_crc32(crc_b64(expected.crc32))
                .checksum_type(ChecksumType::FullObject)
                .mpu_object_size(expected.size as i64);
        }
        inner
            .block(req.send())
            .map(|_| ())
            .map_err(|e| s3_err(e, "complete multipart upload of", &self.key))?;
        // Completed: there is nothing left to abort.
        self.mpu = None;
        Ok(())
    }

    /// Confirm what the store now holds under the key.
    fn verify(&self, expected: &Digest) -> Result<Committed> {
        let i = &self.inner;
        let head = i.head(&self.key)?.ok_or_else(|| {
            Error::verify(format!(
                "s3 object {:?} is not there right after it was uploaded",
                self.key
            ))
        })?;
        if head.size != expected.size {
            return Err(Error::verify(format!(
                "s3 object {:?}: the store holds {} bytes, {} were sent",
                self.key, head.size, expected.size
            )));
        }
        let mut methods = Vec::new();
        if self.with_crc {
            match head.crc32 {
                Some(crc) if crc == expected.crc32 => methods.push("s3-crc32"),
                Some(crc) => {
                    return Err(Error::verify(format!(
                        "s3 object {:?}: the store recorded crc32 {crc:08x}, {:08x} was sent",
                        self.key, expected.crc32
                    )));
                }
                // It validated the upload but reports no full-object checksum for
                // it; fall through to downloading the object.
                None => {}
            }
        }
        if methods.is_empty() || i.verify_download {
            let (got, _) = i.download_digest(&self.key, false)?;
            if got != *expected {
                return Err(Error::verify(format!(
                    "s3 object {:?}: downloaded again, it differs from what was sent ({}); \
                     the object in the bucket is NOT a good copy",
                    self.key,
                    got.diff(expected)
                )));
            }
            methods.push("s3-download");
        }
        Ok(Committed {
            verify: methods.join("+"),
            media_confirmed: None,
            warnings: Vec::new(),
            read_back: None,
        })
    }
}

impl WriteStream for S3Write {
    fn write(&mut self, mut data: &[u8]) -> Result<()> {
        while !data.is_empty() {
            let room = self.part_size - self.buf.len();
            let n = room.min(data.len());
            self.buf.extend_from_slice(&data[..n]);
            data = &data[n..];
            // A buffer that is exactly full is only sent once more data arrives, so
            // a file of exactly one part still goes up as a single PutObject.
            if self.buf.len() == self.part_size && !data.is_empty() {
                let full = std::mem::replace(&mut self.buf, Vec::with_capacity(self.part_size));
                self.start_part(full)?;
            }
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>, expected: &Digest) -> Result<Pending> {
        if self.mpu.is_none() {
            let with_crc = self.with_crc;
            match self.put_single(expected, with_crc) {
                Ok(()) => {}
                Err(e) if with_crc && checksum_unsupported(&e) => {
                    self.inner.no_checksums("the checksum header was refused");
                    self.with_crc = false;
                    self.put_single(expected, false)?;
                }
                Err(e) => return Err(e),
            }
        } else {
            let last = std::mem::take(&mut self.buf);
            if !last.is_empty() {
                self.start_part(last)?;
            }
            if let Err(e) = self.complete_multipart(expected) {
                self.abort_multipart();
                return Err(e);
            }
        }
        self.finished = true;
        let done = self.verify(expected)?;
        Ok(Pending {
            path: self.path.clone(),
            token: Vec::new(),
            expected: *expected,
            pieces: None,
            meta: self.meta.clone(),
            replace: self.replace,
            dev: 0,
            done: Some(done),
        })
    }

    fn abort(mut self: Box<Self>) {
        self.abort_multipart();
        self.finished = true;
    }
}

impl Drop for S3Write {
    fn drop(&mut self) {
        if !self.finished {
            self.abort_multipart();
        }
    }
}

impl Backend for S3Backend {
    fn describe(&self) -> String {
        if self.inner.prefix.is_empty() {
            format!("s3://{}", self.inner.bucket)
        } else {
            format!("s3://{}/{}", self.inner.bucket, self.inner.prefix)
        }
    }

    fn caps(&self) -> Caps {
        Caps {
            symlinks: false,
            dirs: false,
            set_meta: false,
            utf8_names: true,
            mtime_window: Duration::ZERO,
            batch_reads: false,
            lazy_dirs: false,
            // An object has no extended attributes.
            xattrs: false,
            // Large objects are already uploaded in parts, by this backend itself.
            range_reads: false,
            split_writes: false,
        }
    }

    fn prepare_dest(&self) -> Result<()> {
        self.probe()?;
        self.inner.probe_checksums()
    }

    fn list(&self, dir: &RelPath) -> Result<Listing> {
        let i = &self.inner;
        let prefix = i.dir_prefix(dir)?;
        let mut listing = Listing::default();
        let mut dirs: HashSet<Vec<u8>> = HashSet::new();
        let mut token: Option<String> = None;
        loop {
            let out = i
                .block(
                    i.client
                        .list_objects_v2()
                        .bucket(&i.bucket)
                        .prefix(&prefix)
                        .delimiter("/")
                        .set_continuation_token(token.take())
                        .send(),
                )
                .map_err(|e| s3_err(e, "list", &prefix))?;
            for cp in out.common_prefixes() {
                let Some(full) = cp.prefix() else { continue };
                let name = full
                    .strip_prefix(prefix.as_str())
                    .unwrap_or(full)
                    .trim_end_matches('/');
                dirs.insert(name.as_bytes().to_vec());
                listing.entries.push(Entry {
                    name: name.as_bytes().to_vec(),
                    meta: dir_meta(),
                    link: None,
                });
            }
            for obj in out.contents() {
                let Some(key) = obj.key() else { continue };
                let name = key.strip_prefix(prefix.as_str()).unwrap_or(key);
                let size = obj.size().unwrap_or(0).max(0) as u64;
                if name.is_empty() {
                    // An object named like the directory itself. Empty, it is the
                    // marker some tools create for a "folder"; with content, it is
                    // data that has no name a file could have.
                    if size > 0 {
                        listing.bad.push(BadEntry {
                            name: Vec::new(),
                            error: Error::unsupported(format!(
                                "s3 object {key:?} ends in '/' but has content; it has no \
                                 file name"
                            )),
                        });
                    }
                    continue;
                }
                listing.entries.push(Entry {
                    name: name.as_bytes().to_vec(),
                    meta: Meta {
                        kind: Kind::File,
                        size,
                        // Stored in the object's metadata, which a listing does
                        // not return; `stat` fetches it when it is needed.
                        mtime: None,
                        mode: None,
                        id: None,
                        xattrs: None,
                    },
                    link: None,
                });
            }
            if out.is_truncated() == Some(true) {
                token = out.next_continuation_token().map(str::to_string);
                if token.is_none() {
                    return Err(Error::protocol(format!(
                        "listing of s3 prefix {prefix:?} was cut short without a way to continue"
                    )));
                }
            } else {
                break;
            }
        }
        // `a` the object and `a/` the prefix can both exist in a bucket but not in
        // a directory. Keep the prefix as the directory and report the object.
        let mut entries = Vec::with_capacity(listing.entries.len());
        for e in listing.entries {
            if e.meta.kind == Kind::File && dirs.contains(&e.name) {
                listing.bad.push(BadEntry {
                    error: Error::new(
                        ErrKind::Conflict,
                        format!(
                            "s3 object {:?} shares its name with a key prefix; only one of \
                             them can exist in a directory",
                            String::from_utf8_lossy(&e.name)
                        ),
                    ),
                    name: e.name,
                });
            } else {
                entries.push(e);
            }
        }
        listing.entries = entries;
        Ok(listing)
    }

    fn stat(&self, path: &RelPath) -> Result<Option<Meta>> {
        let i = &self.inner;
        if path.is_root() {
            // The location may name a single object rather than a prefix.
            // An error here is not final: without list permission a missing key is
            // reported as forbidden, and the probe below gives the real answer.
            if !i.prefix.is_empty()
                && let Ok(Some(head)) = i.head(&i.prefix)
            {
                return Ok(Some(head.meta()));
            }
            self.probe()?;
            return Ok(Some(dir_meta()));
        }
        let key = i.key(path)?;
        Ok(i.head(&key)?.map(|h| h.meta()))
    }

    fn open_read(&self, path: &RelPath) -> Result<Box<dyn ReadStream>> {
        let i = &self.inner;
        let key = i.key(path)?;
        let out = i
            .block(
                i.client
                    .get_object()
                    .bucket(&i.bucket)
                    .key(&key)
                    .checksum_mode(ChecksumMode::Enabled)
                    .send(),
            )
            .map_err(|e| s3_err(e, "download", &key))?;
        let head = Head {
            size: out.content_length().unwrap_or(0).max(0) as u64,
            crc32: parse_crc(out.checksum_crc32(), out.checksum_type()),
            md5: parse_etag_md5(out.e_tag(), out.server_side_encryption()),
            last_modified: out.last_modified().map(|t| MTime {
                sec: t.secs(),
                nsec: t.subsec_nanos(),
            }),
            metadata: out.metadata().cloned().unwrap_or_default(),
        };
        // MD5 is only worth computing when the object has nothing better.
        let want_md5 = if head.crc32.is_none() { head.md5 } else { None };
        Ok(Box::new(S3Read {
            inner: i.clone(),
            key,
            meta: head.meta(),
            body: out.body,
            crc: crc32fast::Hasher::new(),
            md5: want_md5.map(|_| Md5::new()),
            want_crc: head.crc32,
            want_md5,
            received: 0,
            chunk: Bytes::new(),
            done: false,
        }))
    }

    fn readlink(&self, path: &RelPath) -> Result<Vec<u8>> {
        Err(Error::unsupported(format!(
            "{path}: an object store has no symbolic links"
        )))
    }

    fn hash(&self, path: &RelPath, want_md5: bool) -> Result<Hashes> {
        let i = &self.inner;
        let key = i.key(path)?;
        if i.verify_download {
            let (d, md5) = i.download_digest(&key, want_md5)?;
            let mut h = Hashes::from_digest(&d);
            h.md5 = md5;
            return Ok(h);
        }
        let head = i.head(&key)?.ok_or_else(|| {
            Error::new(
                ErrKind::NotFound,
                format!("s3 object {key:?} does not exist"),
            )
        })?;
        // The checksum the store validated wins; the copy this program wrote into
        // the metadata is the fallback for stores that keep no checksums.
        let recorded_crc = head
            .metadata
            .get(META_CRC32)
            .and_then(|s| u32::from_str_radix(s, 16).ok());
        Ok(Hashes {
            size: head.size,
            crc32: head.crc32.or(recorded_crc),
            xxh3: head
                .metadata
                .get(META_XXH3)
                .and_then(|s| u128::from_str_radix(s, 16).ok()),
            md5: head.md5,
            computed: false,
        })
    }

    fn mkdir(&self, _path: &RelPath, _mode: Option<u32>) -> Result<()> {
        Ok(())
    }

    fn create(
        &self,
        path: &RelPath,
        size_hint: u64,
        meta: &SetMeta,
        replace: bool,
    ) -> Result<Box<dyn WriteStream>> {
        let i = &self.inner;
        let key = i.key(path)?;
        // Grow the part size for files that would otherwise need too many parts.
        let needed = size_hint.div_ceil(MAX_PARTS - 100).div_ceil(MIB) * MIB;
        let part_size = i.part_size.max(needed) as usize;
        Ok(Box::new(S3Write {
            inner: i.clone(),
            path: path.clone(),
            key,
            meta: meta.clone(),
            replace,
            part_size,
            buf: Vec::with_capacity((size_hint as usize).min(part_size)),
            mpu: None,
            // Only a store that proved it validates is sent checksums to rely on.
            with_crc: i.checksums() == CK_VALIDATES,
            finished: false,
        }))
    }

    fn commit_batch(&self, items: Vec<Pending>) -> Vec<Result<Committed>> {
        // Uploads are verified and visible as soon as they finish.
        items
            .into_iter()
            .map(|item| {
                item.done
                    .ok_or_else(|| Error::other("an S3 upload was queued without being finished"))
            })
            .collect()
    }

    fn discard(&self, _item: &Pending) {}

    fn symlink(
        &self,
        path: &RelPath,
        _target: &[u8],
        _mtime: Option<MTime>,
        _replace: bool,
    ) -> Result<()> {
        Err(Error::unsupported(format!(
            "{path}: an object store cannot hold symbolic links"
        )))
    }

    fn set_meta(&self, path: &RelPath, _meta: &SetMeta) -> Result<()> {
        Err(Error::unsupported(format!(
            "{path}: object metadata cannot be changed without uploading the object again"
        )))
    }

    fn remove_temp(&self, path: &RelPath) -> Result<()> {
        Err(Error::unsupported(format!(
            "{path}: there are no temporary files on an object store"
        )))
    }

    fn finish(&self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_encoding_matches_s3() {
        // S3 documents the header value as the base64 of the big-endian checksum.
        // CRC32("123456789") = 0xcbf43926.
        assert_eq!(crc_b64(0xcbf4_3926), "y/Q5Jg==");
        assert_eq!(parse_crc(Some("y/Q5Jg=="), None), Some(0xcbf4_3926));
        assert_eq!(
            parse_crc(Some("y/Q5Jg=="), Some(&ChecksumType::FullObject)),
            Some(0xcbf4_3926)
        );
        // Composite checksums are not the checksum of the object's bytes.
        assert_eq!(parse_crc(Some("y/Q5Jg==-3"), None), None);
        assert_eq!(
            parse_crc(Some("y/Q5Jg=="), Some(&ChecksumType::Composite)),
            None
        );
        assert_eq!(parse_crc(Some("garbage!"), None), None);
        assert_eq!(parse_crc(None, None), None);
    }

    #[test]
    fn etag_is_md5_only_for_plain_single_part_objects() {
        let hex = "900150983cd24fb0d6963f7d28e17f72";
        assert!(parse_etag_md5(Some(&format!("\"{hex}\"")), None).is_some());
        assert!(parse_etag_md5(Some(&format!("\"{hex}-4\"")), None).is_none());
        assert!(parse_etag_md5(Some(hex), Some(&ServerSideEncryption::AwsKms)).is_none());
        assert!(parse_etag_md5(Some(hex), Some(&ServerSideEncryption::Aes256)).is_some());
    }

    #[test]
    fn error_classification() {
        assert_eq!(classify(Some("NoSuchKey"), Some(404)), ErrKind::NotFound);
        assert_eq!(
            classify(Some("AccessDenied"), Some(403)),
            ErrKind::PermissionDenied
        );
        assert_eq!(classify(Some("BadDigest"), Some(400)), ErrKind::Verify);
        assert_eq!(classify(Some("SlowDown"), Some(503)), ErrKind::Io);
        assert_eq!(classify(None, None), ErrKind::Remote);
        assert!(ErrKind::Io.retryable() && ErrKind::Remote.retryable());
        assert!(!ErrKind::PermissionDenied.retryable());
    }

    #[test]
    fn refused_checksum_headers_are_told_apart_from_wrong_checksums() {
        let unsupported = Error::new(
            ErrKind::Other,
            "InvalidArgument: unsupported header x-amz-checksum-crc32",
        );
        assert!(checksum_unsupported(&unsupported));
        assert!(checksum_unsupported(&Error::unsupported("NotImplemented")));
        assert!(!checksum_unsupported(&Error::verify(
            "BadDigest: checksum mismatch"
        )));
        assert!(!checksum_unsupported(&Error::new(
            ErrKind::PermissionDenied,
            "AccessDenied"
        )));
    }
}

//! S3 to S3 against a real S3 server written by other people (versitygw, started in
//! a container for each test). The objects in the source are put there the ways
//! brclone and other tools upload them, and what arrives is read back with the AWS
//! SDK, not with brclone.
//!
//! See `common/local_s3.rs` for what this needs and when it is skipped.

#![cfg(feature = "s3")]

mod common;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload, CompletedPart};
use common::local_s3::LocalS3;
use common::{Outcome, Rng, Sandbox, bin};
use serde_json::Value;
use std::process::Command;

const MIB: usize = 1 << 20;

/// CRC-32C (Castagnoli), table-driven, as S3 and minio-go compute it.
fn crc32c(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, slot) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    (c >> 1) ^ 0x82f6_3b78
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    });
    let mut crc = 0xffff_ffffu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

fn b64_be(crc: u32) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes())
}

/// The AWS SDK, as another tool would use it against the same server.
struct Sdk {
    rt: tokio::runtime::Runtime,
    client: Client,
}

/// How another tool might have uploaded an object.
#[derive(Clone, Copy)]
enum Upload {
    /// One request, no checksum: the store has only the MD5 ETag.
    Plain,
    /// One request with a CRC32C, as recent tools send.
    Crc32c,
    /// In 5 MiB parts, no checksum: the ETag is not an MD5 of the content.
    Parts,
    /// In 5 MiB parts with a full-object CRC32C, as the minio-go copy tool does.
    PartsCrc32c,
}

impl Sdk {
    fn new(s3: &LocalS3) -> Sdk {
        let conf = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(&s3.endpoint)
            .region(Region::new("us-east-1"))
            .force_path_style(true)
            .credentials_provider(Credentials::new(&s3.key, &s3.secret, None, None, "test"))
            // Send exactly the checksums each upload below asks for, and nothing else.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
            .build();
        Sdk {
            rt: tokio::runtime::Runtime::new().unwrap(),
            client: Client::from_conf(conf),
        }
    }

    fn put(&self, bucket: &str, key: &str, data: &[u8], how: Upload) {
        self.rt.block_on(async {
            let c = &self.client;
            match how {
                Upload::Plain | Upload::Crc32c => {
                    let mut req = c
                        .put_object()
                        .bucket(bucket)
                        .key(key)
                        .body(ByteStream::from(data.to_vec()));
                    if let Upload::Crc32c = how {
                        req = req.checksum_crc32_c(b64_be(crc32c(data)));
                    }
                    req.send()
                        .await
                        .unwrap_or_else(|e| panic!("put {key}: {e:?}"));
                }
                Upload::Parts | Upload::PartsCrc32c => {
                    let with_crc = matches!(how, Upload::PartsCrc32c);
                    let mut create = c.create_multipart_upload().bucket(bucket).key(key);
                    if with_crc {
                        create = create
                            .checksum_algorithm(ChecksumAlgorithm::Crc32C)
                            .checksum_type(ChecksumType::FullObject);
                    }
                    let id = create
                        .send()
                        .await
                        .unwrap_or_else(|e| panic!("start {key}: {e:?}"))
                        .upload_id()
                        .unwrap()
                        .to_string();
                    let mut parts = Vec::new();
                    for (i, chunk) in data.chunks(5 * MIB).enumerate() {
                        let n = i as i32 + 1;
                        let mut req = c
                            .upload_part()
                            .bucket(bucket)
                            .key(key)
                            .upload_id(&id)
                            .part_number(n)
                            .body(ByteStream::from(chunk.to_vec()));
                        if with_crc {
                            req = req.checksum_crc32_c(b64_be(crc32c(chunk)));
                        }
                        let out = req
                            .send()
                            .await
                            .unwrap_or_else(|e| panic!("part {n} of {key}: {e:?}"));
                        let mut part = CompletedPart::builder()
                            .part_number(n)
                            .set_e_tag(out.e_tag().map(str::to_string));
                        if with_crc {
                            part = part.checksum_crc32_c(b64_be(crc32c(chunk)));
                        }
                        parts.push(part.build());
                    }
                    let mut complete = c
                        .complete_multipart_upload()
                        .bucket(bucket)
                        .key(key)
                        .upload_id(&id)
                        .multipart_upload(
                            CompletedMultipartUpload::builder()
                                .set_parts(Some(parts))
                                .build(),
                        );
                    if with_crc {
                        complete = complete
                            .checksum_crc32_c(b64_be(crc32c(data)))
                            .checksum_type(ChecksumType::FullObject);
                    }
                    complete
                        .send()
                        .await
                        .unwrap_or_else(|e| panic!("complete {key}: {e:?}"));
                }
            }
        });
    }

    fn get(&self, bucket: &str, key: &str) -> Vec<u8> {
        self.rt.block_on(async {
            let out = self
                .client
                .get_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .unwrap_or_else(|e| panic!("get {key}: {e:?}"));
            out.body.collect().await.unwrap().into_bytes().to_vec()
        })
    }

    /// The ETag and whether the store reports a CRC32 for the object.
    fn head(&self, bucket: &str, key: &str) -> (String, Option<String>) {
        self.rt.block_on(async {
            let out = self
                .client
                .head_object()
                .bucket(bucket)
                .key(key)
                .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
                .send()
                .await
                .unwrap_or_else(|e| panic!("head {key}: {e:?}"));
            (
                out.e_tag().unwrap_or_default().to_string(),
                out.checksum_crc32().map(str::to_string),
            )
        })
    }
}

/// Run brclone with each S3 side at its own server, with that server's key.
fn run(
    sb: &Sandbox,
    sub: &str,
    (src, src_s3): (&str, Option<&LocalS3>),
    (dst, dst_s3): (&str, Option<&LocalS3>),
    extra: &[&str],
) -> Outcome {
    let report = sb.next_report();
    let mut cmd = Command::new(bin());
    cmd.args([sub, src, dst])
        .arg("--report-dir")
        .arg(&report)
        .args(extra)
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_SESSION_TOKEN");
    for (side, s3) in [("src", src_s3), ("dst", dst_s3)] {
        let Some(s3) = s3 else { continue };
        cmd.arg(format!("--{side}-s3-endpoint"))
            .arg(&s3.endpoint)
            .args([&format!("--{side}-s3-region"), "us-east-1"])
            .arg(format!("--{side}-s3-path-style"));
        let side = side.to_uppercase();
        cmd.env(format!("BRCLONE_{side}_S3_ACCESS_KEY_ID"), &s3.key)
            .env(format!("BRCLONE_{side}_S3_SECRET_ACCESS_KEY"), &s3.secret);
    }
    Outcome::from(cmd, report)
}

fn file_lines(out: &Outcome) -> Vec<Value> {
    out.manifest()
        .into_iter()
        .filter(|l| l["kind"] == "file")
        .collect()
}

/// A bucket at one store copied into a prefix at another, each with its own key.
/// The source holds what brclone uploaded and what other tools uploaded in four
/// ways. Everything arrives intact, a second run copies nothing, a rewritten object
/// is copied again, and `check` says which objects only a download can confirm.
#[test]
fn a_bucket_goes_from_one_real_store_to_another_and_stays_up_to_date() {
    let sb = Sandbox::new("local-s3-to-s3");
    let Some(old) = LocalS3::start(&sb, "old", "old-key", &["photos"]) else {
        return;
    };
    let Some(new) = LocalS3::start(&sb, "new", "new-key", &["archive"]) else {
        return;
    };
    let src = ("s3://photos", Some(&old));
    let dst = ("s3://archive/copies/photos", Some(&new));
    let parts = ["--s3-part-size", "5"];

    // brclone's own uploads: a small file with a time and mode, a big one in parts.
    sb.write("ours/a.txt", b"hello\n");
    common::set_mtime(&sb.src().join("ours/a.txt"), 1_577_923_445, 123_456_789);
    sb.write("ours/big.bin", &Rng::new(81).bytes(11 * MIB));
    let local = sb.src();
    let seed = run(
        &sb,
        "copy",
        (local.to_str().unwrap(), None),
        ("s3://photos", Some(&old)),
        &parts,
    );
    seed.expect_code(0).expect_consistent();
    assert!(
        !seed.stderr.contains("cannot be relied on"),
        "{}",
        seed.stderr
    );

    // Other tools' uploads.
    let sdk_old = Sdk::new(&old);
    let small = b"from another tool".to_vec();
    let big = Rng::new(82).bytes(11 * MIB);
    let theirs: [(&str, &[u8], Upload); 4] = [
        ("theirs/plain.txt", &small, Upload::Plain),
        ("theirs/crc32c.txt", &small, Upload::Crc32c),
        ("theirs/parts.bin", &big, Upload::Parts),
        ("theirs/parts-crc32c.bin", &big, Upload::PartsCrc32c),
    ];
    for (key, data, how) in theirs {
        sdk_old.put("photos", key, data, how);
    }
    // What those look like at the store: only the uploads in parts have an ETag that
    // is not an MD5, and none of them has a CRC32.
    for (key, _, how) in theirs {
        let (etag, crc32) = sdk_old.head("photos", key);
        let in_parts = matches!(how, Upload::Parts | Upload::PartsCrc32c);
        assert_eq!(etag.contains('-'), in_parts, "{key}: {etag}");
        assert_eq!(crc32, None, "{key}");
    }

    let first = run(&sb, "copy", src, dst, &parts);
    first.expect_code(0).expect_consistent();
    assert!(
        !first.stderr.contains("cannot be relied on"),
        "{}",
        first.stderr
    );
    let lines = file_lines(&first);
    assert_eq!(lines.len(), 6);
    for l in &lines {
        assert_eq!(l["outcome"], "copied", "{l}");
        assert_eq!(l["verify"], "s3-crc32", "{l}");
        let source_check = match l["path"].as_str().unwrap() {
            "ours/a.txt" | "ours/big.bin" => "s3-crc32".into(),
            // A CRC32C is not read; the MD5 ETag is what checks these.
            "theirs/plain.txt" | "theirs/crc32c.txt" => "s3-etag-md5".into(),
            // Nothing about the content is known but its size.
            _ => Value::Null,
        };
        assert_eq!(l["source_check"], source_check, "{l}");
    }

    // Read back with the SDK: the same bytes, and a CRC32 recorded for each.
    let sdk_new = Sdk::new(&new);
    let mut want: Vec<(String, Vec<u8>)> = theirs
        .iter()
        .map(|(k, d, _)| (k.to_string(), d.to_vec()))
        .collect();
    for name in ["ours/a.txt", "ours/big.bin"] {
        want.push((
            name.to_string(),
            std::fs::read(sb.src().join(name)).unwrap(),
        ));
    }
    for (name, data) in &want {
        let key = format!("copies/photos/{name}");
        assert!(sdk_new.get("archive", &key) == *data, "{name} differs");
        assert!(
            sdk_new.head("archive", &key).1.is_some(),
            "{name}: no CRC32"
        );
    }

    // Again: nothing to do, decided by size and time.
    let second = run(&sb, "copy", src, dst, &parts);
    second.expect_code(0).expect_consistent();
    assert_eq!(second.count("copied"), 0);
    for l in file_lines(&second) {
        assert_eq!(l["matched_by"], "size+mtime", "{l}");
    }

    // An object rewritten at the same size is copied again. The store's times are
    // whole seconds, so the rewrite has to come in a later one.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    let changed = b"FROM ANOTHER TOOL".to_vec();
    sdk_old.put("photos", "theirs/plain.txt", &changed, Upload::Plain);
    let third = run(&sb, "copy", src, dst, &parts);
    third.expect_code(0).expect_consistent();
    let copied: Vec<_> = file_lines(&third)
        .into_iter()
        .filter(|l| l["outcome"] == "copied")
        .map(|l| l["path"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(copied, ["theirs/plain.txt"]);
    assert_eq!(
        sdk_new.get("archive", "copies/photos/theirs/plain.txt"),
        changed
    );

    // `check` compares checksums. The two uploads in parts share none with their
    // copies, so only downloading both sides confirms them.
    let check = run(&sb, "check", src, dst, &[]);
    check.expect_code(1);
    assert_eq!(check.summary()["unverifiable"], 2);
    let check = run(&sb, "check", src, dst, &["--s3-verify-download"]);
    check.expect_code(0);
    assert_eq!(
        check.summary()["matched"],
        check.summary()["source_entries"]
    );
}

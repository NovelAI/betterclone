# Copying from one S3 store to another with brclone

Instructions for an agent. Follow the steps in order. Each command shown is
complete; replace only the values in `<angle brackets>`.

brclone copies every object under a source address to a destination address,
checks each one, and writes a report of what it did. It never deletes anything at
the destination. Running the same command again copies only what is new or changed.

## 1. Get the program

Version 0.2.1, from https://github.com/NovelAI/betterclone. If the person you work
for has given you a brclone binary, use that one and skip this step.

**As a file** (Linux x86_64 with glibc 2.34 or newer, for example Ubuntu 22.04 and
later; it does not start on Alpine):

```sh
mkdir -p ~/brclone && cd ~/brclone
base=https://github.com/NovelAI/betterclone/releases/download/v0.2.1
curl -LO $base/brclone-v0.2.1-linux-x86_64.tar.gz -LO $base/brclone-v0.2.1-linux-x86_64.tar.gz.sha256
sha256sum -c brclone-v0.2.1-linux-x86_64.tar.gz.sha256
tar xzf brclone-v0.2.1-linux-x86_64.tar.gz
./brclone --version        # first line: brclone 0.2.1
```

**As a container image** (anywhere Docker or Kubernetes runs; Ubuntu with CA
certificates inside):

```sh
docker pull ghcr.io/novelai/betterclone:v0.2.1
```

The command inside the image is `brclone`, on the `PATH`.

## 2. Know the addresses

An S3 location is `s3://<bucket>` or `s3://<bucket>/<prefix>`.

`brclone copy SRC DST` puts the object `SRC/<rest of key>` at `DST/<rest of key>`.
Example: with `SRC = s3://old-bucket/data` and `DST = s3://new-bucket/archive/data`,
the object `old-bucket/data/a/b.txt` is copied to `new-bucket/archive/data/a/b.txt`.

If SRC names one object exactly, only that object is copied, into DST under its own
name.

## 3. Give each side its settings and keys

The two sides can be different stores. Give each side its own settings:

| Option | Meaning |
|---|---|
| `--src-s3-endpoint <URL>` | The source store's address, for example `https://object.example.com`. Leave out for AWS. |
| `--src-s3-region <REGION>` | The source's region. Without one, `us-east-1` is used to sign requests. |
| `--src-s3-path-style` | Address the source as `endpoint/bucket` instead of `bucket.endpoint`. Many stores that are not AWS need this. |
| `--src-s3-profile <NAME>` | Take the source's keys and settings from this profile in the AWS config files. |
| `--dst-s3-...` | The same four for the destination. |
| `--s3-endpoint`, `--s3-region`, `--s3-path-style`, `--s3-profile` | One setting for both sides. A `--src-` or `--dst-` option replaces it for its side. |

Give the keys in the environment, never on the command line:

```sh
export BRCLONE_SRC_S3_ACCESS_KEY_ID=<source key id>
export BRCLONE_SRC_S3_SECRET_ACCESS_KEY=<source secret>
export BRCLONE_DST_S3_ACCESS_KEY_ID=<destination key id>
export BRCLONE_DST_S3_SECRET_ACCESS_KEY=<destination secret>
# Only for temporary credentials:
# export BRCLONE_SRC_S3_SESSION_TOKEN=<token>   (and/or BRCLONE_DST_...)
```

Each key id needs its secret; one without the other stops the run with exit code 2.
A side without its own keys uses the usual AWS variables (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`) and AWS config files.

Permissions needed:

- Source: list the bucket, read objects (`ListBucket`, `GetObject`, `HeadObject`).
- Destination: list the bucket, read object details, write objects, multipart
  uploads (`ListBucket`, `HeadObject`, `PutObject`, and the multipart actions).
  Also `DeleteObject`, which brclone uses only for its own test object (see step 6).

## 4. Try it without writing

```sh
brclone copy s3://<src-bucket>/<prefix> s3://<dst-bucket>/<prefix> \
    --src-s3-endpoint <URL> --src-s3-path-style \
    --dst-s3-endpoint <URL> --dst-s3-region <REGION> \
    --dry-run
```

A dry run lists, compares and reports what it would copy. It writes nothing, not
even the test object. It confirms that both stores can be reached and listed with
their keys; it does not confirm that the destination can be written.

## 5. Copy

The same command without `--dry-run`. Add `--report-dir` so you know where the
report goes, and `--json` to get the summary on stdout:

```sh
brclone copy s3://<src-bucket>/<prefix> s3://<dst-bucket>/<prefix> \
    --src-s3-endpoint <URL> --src-s3-path-style \
    --dst-s3-endpoint <URL> --dst-s3-region <REGION> \
    --report-dir ./reports/copy-1 --json
```

In a container, mount a directory for the reports and pass the keys through:

```sh
docker run --rm \
    -e BRCLONE_SRC_S3_ACCESS_KEY_ID -e BRCLONE_SRC_S3_SECRET_ACCESS_KEY \
    -e BRCLONE_DST_S3_ACCESS_KEY_ID -e BRCLONE_DST_S3_SECRET_ACCESS_KEY \
    -v "$PWD/reports:/reports" \
    ghcr.io/novelai/betterclone:v0.2.1 \
    brclone copy s3://<src-bucket>/<prefix> s3://<dst-bucket>/<prefix> \
        --src-s3-endpoint <URL> --src-s3-path-style \
        --dst-s3-endpoint <URL> --dst-s3-region <REGION> \
        --report-dir /reports/copy-1
```

What to expect while it runs:

- All data passes through the machine brclone runs on: each object is downloaded
  from the source and uploaded to the destination. There is no copy inside a store,
  even when both sides are the same store. Run it close to both stores; you pay for
  the traffic out of the source.
- Nothing is stored on local disk. Memory: at most (`--transfers` + 4) ×
  `--s3-part-size` MiB of object data at once; with the defaults on an 8-core
  machine, 192 MiB.
- Without a terminal (a container log, a pipe), a progress line is printed every
  30 seconds (`--stats 5m` changes that, `--stats 0` turns it off).
- If it seems stuck, send it `SIGUSR1` (`kill -USR1 <pid>`): it prints what every
  thread is waiting for and carries on. `-v` logs every operation that takes 10
  seconds or more.
- To stop it, send SIGINT or SIGTERM once and wait: it stops cleanly, aborts its
  unfinished multipart uploads and exits with 130. Run the same command again to go
  on. A second signal, or SIGKILL, ends it at once and can leave unfinished
  multipart uploads at the destination; the store keeps them, and charges for them,
  until they are aborted or a lifecycle rule removes them.

Useful options:

| Option | Effect |
|---|---|
| `--transfers N` | Objects copied at once (default: the number of CPU cores, between 4 and 16). More helps with many small objects. |
| `--checkers N` | Prefixes listed at once (default 8). |
| `--s3-part-size MIB` | Size of the parts of large uploads (default 16, minimum 5). Raised automatically for very large objects. |
| `--retries N` | Extra attempts for an object that failed a check or an I/O error (default 3). |
| `--exclude PATTERN` | Leave out matching keys (repeatable). `*.tmp` matches a name at any depth, `/logs/` a prefix from the root. Excluded keys are listed in `excluded.jsonl`. |
| `--s3-verify-download` | Download every uploaded object again and hash it, instead of trusting the CRC32 the destination checked. Slower; doubles the traffic at the destination. |
| `--checksum` | Compare content even when size and time match (see step 8). |

## 6. Read the result

**Exit code:**

| Code | Meaning | What to do |
|---|---|---|
| 0 | Every object is at the destination and was checked. | Go to step 7. |
| 1 | Some objects were not copied. | Read `skipped.jsonl`, fix what you can, run the same command again. |
| 2 | The run could not start: wrong arguments, missing or half keys, a store that cannot be reached or refuses access. | Read the `brclone:` line on stderr. |
| 3 | brclone found its own records inconsistent. | Stop and report it with the report directory. Do not retry blindly. |
| 130 | Interrupted. | Run the same command again. |

**Report directory** (the `--report-dir`, otherwise
`~/.local/state/brclone/runs/<time>-<pid>/`):

- `summary.json`: totals. `counts.copied`, `counts.up_to_date`, `counts.skipped`,
  `counts.failed`, `counts.bytes_copied`, `counts.retries`; `problems` (must be
  empty); `audit` (a second listing of both sides at the end; `audit.mismatches`
  must be 0).
- `manifest.jsonl`: one line per object copied or found already there. For a copied
  object:
  - `outcome`: `copied`, or `up_to_date` with `matched_by` saying how that was known.
  - `source_check`: how the downloaded bytes were checked against the source store.
    `s3-crc32` (the CRC32 the source store recorded), `s3-etag-md5` (the ETag is an
    MD5), or absent: the source had nothing to check against, only the size was
    checked (see Limits).
  - `verify`: how the upload was checked. `s3-crc32` (the destination store checked
    the CRC32 brclone sent, and brclone read it back) or `s3-download` (downloaded
    again and hashed).
- `skipped.jsonl`: every object not copied, with `outcome` (`skipped` or `failed`),
  `reason` and `detail`. This file is the list of what is missing.
- `excluded.jsonl`: every key left out by `--exclude`.

**The test object.** Before its first upload brclone writes a tiny object named
`.brclone-probe-...` under the destination prefix, with a deliberately wrong CRC32.
A store that refuses it checks uploads, and brclone relies on that. A store that
accepts it does not; brclone then deletes the object, says on stderr that the store
"cannot be relied on", and checks every upload by downloading it again
(`verify: s3-download`). Either way nothing of it is left behind.

## 7. Run again until nothing is left

Run the same `copy` command again. Objects already at the destination with the same
size and time are passed over without being downloaded (`matched_by: size+mtime`).
Only new and changed objects, and those that failed before, are copied.

Repeat while the exit code is 1 and `skipped.jsonl` shows failures that can go away
(network errors, `changed_during_copy`). Reasons that do not go away by repeating
are in Limits below.

## 8. Confirm the copy

```sh
brclone check s3://<src-bucket>/<prefix> s3://<dst-bucket>/<prefix> \
    <the same --src-s3-... and --dst-s3-... options> \
    --report-dir ./reports/check-1 --json
```

`check` changes nothing. It compares every object by size and by the checksums the
two stores have recorded, without downloading. Exit code 0 means everything
matches. Exit code 1 means something differs, is missing or could not be compared;
`check.jsonl` has one line per such object, with `difference` set to one of
`missing`, `size_differs`, `content_differs`, `unverifiable`, `source_error`,
`destination_error`, `not_copyable`, `name_conflict`. Objects only at the
destination have lines with `extra` and are counted in `extra_at_destination`;
they do not change the exit code.

`unverifiable` means the two sides have no checksum in common. That is normal for
objects that another tool uploaded to the source in parts (see Limits). To confirm
them, download and hash both sides:

```sh
brclone check ... --s3-verify-download
```

This reads every object on both sides in full: as much traffic as the copy and
more. `--size-only` compares only names and sizes, for a fast first look.

If `check --s3-verify-download` reports `content_differs`, copy again with content
comparison, then check again:

```sh
brclone copy ... --checksum
```

## What is copied and what is not

Copied: the bytes of each object, and as object metadata the time (`mtime`, in
rclone's format: the source's `mtime` metadata if it has one, otherwise its
Last-Modified) and, where known, a file mode and an XXH3 checksum.

Not copied: Content-Type (the destination store's default applies), Cache-Control
and other headers, the source's own user metadata, tags, ACLs, storage class,
object lock settings, and versions other than the current one.

## Limits

- **No deletions.** An object removed from the source stays at the destination.
  brclone is not a mirror.
- **Objects with nothing to check against.** An object another tool uploaded in
  parts has an ETag that is not an MD5, and usually no CRC32. Downloading it is
  checked by its size only (`source_check` absent in the manifest), so damage on
  the way out of the source store would go into the copy. `check
  --s3-verify-download` finds such damage; `copy --checksum` copies it again.
- **CRC32C, SHA and CRC64NVME checksums are not read.** Only CRC32, an MD5 ETag and
  brclone's own XXH3 are. An object with only another kind counts as having none.
- **A copy another tool made earlier.** On the first brclone run over it, objects
  with an MD5 ETag on both sides are compared by it and left alone
  (`matched_by: size+checksum`). Objects uploaded in parts are copied once more,
  because nothing shows they are the same; after that brclone's recorded time is
  enough.
- **Keys that cannot be a file path are not copied** and are listed in
  `skipped.jsonl`: a key with an empty part (`a//b`, reason `invalid_name`), an
  object whose name is also a prefix of other keys (`a` next to `a/b`, reason
  `name_conflict`; the keys under `a/` are copied), and an object whose key ends
  in `/` but has content. Empty objects ending in `/` (folder markers) are passed
  over without a note.
- **Tested against** an in-process server that behaves as AWS documents and
  versitygw. Not yet run against AWS S3 itself.

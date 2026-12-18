# betterclone (brclone)

**Copy files between disks, SSH servers and S3, and know for certain that every
file made it.**

brclone is a copy tool in the family of `rsync` and `rclone`. It is built for
copies where a missing or damaged file is far worse than a slow one: backups,
moving an archive to new storage, moving a bucket to another provider.

```sh
brclone copy  ~/photos /mnt/backup/photos    # copy
brclone check ~/photos /mnt/backup/photos    # confirm, without changing anything
```

It runs on Linux and macOS and is written in Rust.

- [Why brclone](#why-brclone)
- [A quick look](#a-quick-look)
- [Install](#install)
- [Using brclone](#using-brclone)
- [Reading the result](#reading-the-result)
- [Over SSH](#over-ssh)
- [S3](#s3)
- [Running in Docker or Kubernetes](#running-in-docker-or-kubernetes)
- [When something goes wrong](#when-something-goes-wrong)
- [Good to know](#good-to-know)
- [Performance](#performance)
- [Working on brclone](#working-on-brclone)
- [License](#license)

## Why brclone

Most copy tools print an error when a file fails and carry on. In a long log
that line is easy to miss, and the file is gone from the copy without anyone
knowing. brclone is built so that cannot happen.

- **Nothing goes missing silently.** brclone counts every file and folder it
  finds. Each one has to end up as copied, already there, excluded by you, or
  written down as not copied, with the reason. If the counts don't add up, the
  run fails. At the end, brclone lists both sides again to make sure.
- **Every copy is checked.** Each file is compared with what was read from the
  source, by its size and two checksums (CRC32 and XXH3-128). On a local disk,
  brclone flushes the file, drops it from the memory cache and reads it back from
  the disk itself, so a bad write cannot hide in memory.
- **Nothing is deleted.** brclone adds files and replaces them with the source's
  version, and that is all. It is not a mirror: a file you delete from the source
  stays in the copy.
- **No half-written files.** On disks and SSH servers, a file gets its real name
  only after it has been checked. Stop a run at any point, run the same command
  again, and it carries on from where it was.
- **Nothing to install on the server.** For SSH, brclone brings a small helper
  program to the other machine by itself.

It is also quick. On the machine it was measured on, it copied 100,000 small
files in less than half the time `rsync -a` took, while reading every file back
([numbers below](#performance)).

## A quick look

Copying a folder in which one file cannot be read:

```console
$ brclone copy ~/photos /mnt/backup/photos
skipped: 2026/locked.jpg: unreadable: open /home/me/photos/2026/locked.jpg: Permission denied (os error 13)
copied 68 entries, 65 files, 17.95 MiB in 0.20 s (88.80 MiB/s)
up to date 1 | excluded 0 | skipped 1 | failed 0
read back from the device: 65 confirmed, 0 served from cache, 0 unknown
audit: 68 source entries, 0 lost, 0 changed during the run, 0 only at the destination
1 entries were NOT copied; they are listed in /home/me/.local/state/brclone/runs/20261215-091502-48213/skipped.jsonl
report: /home/me/.local/state/brclone/runs/20261215-091502-48213
$ echo $?
1
```

The 65 other files were copied and read back from the disk. The one that failed
is named on the first line, written to `skipped.jsonl`, and the exit code is 1.
Fix the problem and run the same command again. Only the missing file is copied:

```console
$ chmod 644 ~/photos/2026/locked.jpg
$ brclone copy ~/photos /mnt/backup/photos
copied 1 entries, 1 files, 7 B in 0.21 s (32 B/s)
up to date 69 | excluded 0 | skipped 0 | failed 0
read back from the device: 1 confirmed, 0 served from cache, 0 unknown
audit: 69 source entries, 0 lost, 0 changed during the run, 0 only at the destination
report: /home/me/.local/state/brclone/runs/20261215-091640-48390
$ echo $?
0
```

## Install

### Download a release (Linux x86_64)

Each [release](https://github.com/NovelAI/betterclone/releases) has a
ready-made build, with its SHA-256 next to it:

```sh
v=0.2.1
base=https://github.com/NovelAI/betterclone/releases/download/v$v
curl -LO $base/brclone-v$v-linux-x86_64.tar.gz -LO $base/brclone-v$v-linux-x86_64.tar.gz.sha256
sha256sum -c brclone-v$v-linux-x86_64.tar.gz.sha256
tar xzf brclone-v$v-linux-x86_64.tar.gz
./brclone --version
```

It runs on Linux with glibc 2.34 or newer, which means Ubuntu 22.04, Debian 12
or anything later. It does not start on Alpine; use the Docker image there, or
build it yourself. (It can still copy to and from Alpine servers over SSH.)

### Docker image

```sh
docker pull ghcr.io/novelai/betterclone:v0.2.1
```

Each release has an image tagged with its version. Every commit also gets one,
tagged with the first seven characters of the commit.

The image is Ubuntu 26.04 with brclone, bash, the SSH client and CA
certificates. See [Running in Docker or Kubernetes](#running-in-docker-or-kubernetes).

### Build it yourself

```sh
cargo build --release                          # target/release/brclone
cargo build --release --no-default-features    # the same without S3, a much smaller build
```

A plain build like this cannot install itself on SSH servers, so the server needs
brclone already. To build one that can, see
[Building with the SSH helpers](#building-with-the-ssh-helpers). The releases and
the Docker image are built that way.

## Using brclone

### Two commands

| Command | What it does |
|---|---|
| `brclone copy SRC DST` | Copies everything in SRC into DST. Never deletes anything. |
| `brclone check SRC DST` | Compares the two by content and reports differences. Changes nothing. |

`copy` copies the **contents** of SRC: `~/photos/2026/a.jpg` ends up at
`/mnt/backup/photos/2026/a.jpg`. DST is created if it does not exist. SRC can
also be a single file.

### Where files can be

| You write | It means |
|---|---|
| `/data/photos`, `photos` | A folder on this machine. |
| `nas:backup/photos` | A folder on an SSH server, as with `scp`. A relative path starts in your home folder. |
| `ssh://me@nas:2222/srv/photos` | The same, with a user name and port. |
| `s3://my-bucket/photos` | A bucket, or a prefix in a bucket, on S3 or an S3-compatible store. |

Any combination works, including server to server or bucket to bucket. The data
then passes through the machine brclone runs on.

### Examples

```sh
brclone copy ~/photos /mnt/backup/photos
brclone copy ~/photos nas:backup/photos
brclone copy ~/photos s3://my-bucket/photos --s3-region eu-central-1
brclone copy s3://my-bucket/photos /mnt/restore --exclude '*.tmp'
brclone copy ~/photos nas:backup/photos --dry-run
brclone check ~/photos nas:backup/photos
```

### Options you are likely to want

`brclone copy --help` lists all of them.

| Option | What it does |
|---|---|
| `-n`, `--dry-run` | Show what would be copied. Writes nothing at all. |
| `--exclude PATTERN` | Leave out matching entries. `*.o` matches a name in any folder, `/build/out` a path from the top, and a trailing `/` matches only folders. Can be given many times. |
| `--exclude-from FILE` | Read patterns from a file, one per line. |
| `--checksum` | Compare contents even when size and modification time match (see below). |
| `--report-dir DIR` | Where to write this run's report. |
| `--json` | Also print the summary as JSON on stdout. |
| `-v`, `-q` | Say more, or only print problems. |
| `--transfers N` | Files copied at once. Default: the number of CPU cores, between 4 and 16. |
| `--checkers N` | Folders listed at once. Default 8. |
| `--retries N` | Extra attempts for a file that failed or changed while being read. Default 3. |
| `--copy-links` | Copy what symlinks point to, instead of the links. |
| `--xattrs` | Also copy extended attributes and ACLs (Linux only). |
| `--verify cache` | Read written files back from memory instead of from the disk. Faster, proves less. |

### When does a file count as already copied?

- **Same size and same modification time:** trusted, not read.
- **Same size, different time:** both sides are read and compared. If the contents
  are equal, only the time is corrected.
- **`--checksum`:** contents are always compared.
- **`brclone check`** always compares contents.

### Large files

A file of 256 MiB or more is copied in 64 MiB pieces, four at a time (`--streams`,
or `--streams 1` to turn it off). Each piece is checked on arrival, and the whole
file is checked again at the end. If anything goes wrong, the whole file is
copied again. This is used when the destination is a local disk and the source is
a local disk or an SSH server; from an SSH server, each piece comes over its own
connection, so one big file is not limited to the speed of a single connection.

## Reading the result

### Exit codes

| Code | Meaning | What to do |
|---|---|---|
| 0 | Everything is copied or was already there, and the final check found nothing wrong. | Nothing. |
| 1 | Finished, but some entries were not copied. | Read `skipped.jsonl`, fix what you can, run the same command again. |
| 2 | Could not start: bad arguments, or the source or destination cannot be reached. | Read the error message. |
| 3 | brclone's own counts don't add up, or the final check found a file that was reported as copied but is not there. | This is a bug, or something else changed the destination during the run. Keep the report folder and report it. |
| 130 | Interrupted. | Run the same command again. |

For `check`, 0 means everything matches and 1 means something is different,
missing or could not be compared.

### The report folder

Every run writes a report folder and prints its path at the end. By default it is
`~/.local/state/brclone/runs/<date>-<time>-<process id>/`; `--report-dir` puts it
somewhere else. If the folder cannot be created, brclone copies nothing.

| File | What is in it |
|---|---|
| `skipped.jsonl` | Every entry that was not copied, with the reason. **This is the file to read when the exit code is 1.** |
| `manifest.jsonl` | Every entry copied or already there: size, checksums, modification time, and how it was checked. |
| `excluded.jsonl` | What your `--exclude` patterns left out. |
| `summary.json` | Counts, timings and the result of the final check. |
| `check.jsonl` | From `check` only: one line per difference. |

Each line is one JSON object, for example:

```json
{"path":"2026/locked.jpg","kind":"file","outcome":"skipped","reason":"unreadable","detail":"open /home/me/photos/2026/locked.jpg: Permission denied (os error 13)","attempts":1}
```

File names that are not valid UTF-8 are copied exactly as they are; the reports
store them base64-encoded in `path_b64`.

### What gets skipped, and noted

- Sockets, FIFOs and device files.
- Files and folders that cannot be read, disappear, or keep changing while they
  are copied.
- Names the destination cannot hold, such as names that are not valid UTF-8 on S3
  or on a Mac.
- A file where the destination has a folder of that name, or the other way round.
  brclone never removes anything to make room.
- Two names that differ only in case, on a destination that ignores case (macOS
  does by default). The second one is reported, not written over the first.
- brclone's own temporary files, if any are in the source.

### While it runs

A progress line shows which stage the run is in, how many entries it has seen,
how many were up to date or copied, and which files are being copied right now,
with the speed. A file counts as copied only once it has been checked, so a big
file stays under "in transfer" until then.

On a terminal the line updates in place. Elsewhere, such as in a container log,
it is printed every 30 seconds; `--stats 5m` changes that and `--stats 0` turns
it off.

## Over SSH

brclone starts a copy of itself on the other machine and talks to it through your
normal `ssh` command. Your keys, your agent and your `~/.ssh/config` all work as
usual; `--ssh-cmd` changes the command or adds options.

Having its own program on the other side is what lets brclone check files on that
machine's disk without sending them back over the network.

### Nothing to install on the server

The first time brclone connects to a server, it asks what kind of machine it is
(`uname -sm`), uploads a matching helper of about 3 MB to
`~/.cache/brclone/` over the same login, and prints a note saying so. Later runs
find it there and upload nothing.

| Server | Helper |
|---|---|
| Linux, x86_64 or arm64 | Statically linked, so it runs on any Linux, Alpine included. |
| macOS, Apple silicon or Intel | Uses only the system libraries every Mac has. |

Each version of brclone installs its own helper next to any older ones. The old
ones can be deleted at any time.

The server needs:

- **A normal shell login.** An account that only allows SFTP does not work.
- **A home folder that programs may run from.** If it is mounted `noexec`, or the
  server is some other kind of machine, brclone falls back to a `brclone` on the
  server's `PATH`, and otherwise stops and says what it found.

`--remote-bin PATH` uses a brclone already on the server and installs nothing.
`BRCLONE_HELPER=FILE[:FILE...]` offers your own helper files instead of the
built-in ones.

### Over the network

- brclone opens up to 6 connections and uses them side by side
  (`--ssh-connections`). With password logins that means several password
  prompts; use keys or an agent.
- It does not wait for a reply after each file. Small files are sent one after
  another and confirmed in bulk, and many folders are listed at once. On a link
  with some latency, this is what keeps a tree of small files from taking minutes.
- It sends a keepalive every 15 seconds (`--ssh-keepalive`, 0 to leave it to
  ssh), so idle connections are not dropped and a dead one is noticed within about
  a minute.
- **If a connection drops,** its work moves to another connection and is retried.
  If the server cannot be reached at all, brclone keeps trying for about 30
  seconds, then gives up on it. What was left is listed as not copied, and running
  the same command again continues from there.
- **If you press Ctrl-C,** brclone tells the other side to delete the files it had
  not finished checking. If brclone is killed, the other side notices the closed
  connection and cleans up by itself.

## S3

brclone works with AWS S3 and S3-compatible stores. Credentials come from the
usual places: the `AWS_*` environment variables, `~/.aws/config` and
`~/.aws/credentials`, or a profile with `--s3-profile`.

For a store that is not AWS, give its address, and usually path-style addressing:

```sh
brclone copy ~/photos s3://my-bucket/photos \
    --s3-endpoint https://s3.example.com --s3-path-style --s3-region us-east-1
```

### How uploads are checked

Every upload carries a CRC32 checksum, and the store refuses the upload if the
data does not match. brclone then asks the store for the object's size and
checksum to confirm.

Not every S3-compatible store really checks. Some accept a wrong checksum without
complaint (older versions of `rclone serve s3` did). So before its first upload, brclone sends
the store a tiny test object, `.brclone-probe-...`, with a deliberately wrong
checksum:

- If the store refuses it, the store checks uploads, and brclone relies on that.
- If the store accepts it, brclone deletes the test object, prints a warning, and
  from then on downloads every object it uploads again to check it.

`--s3-verify-download` always downloads and checks, whatever the store does.

S3 has no temporary names, so an upload is in place as soon as it is written. On
a store that does not check uploads, an object that fails brclone's download
check is already there; it is reported as failed but not removed.

Downloads are checked against the object's CRC32, or its MD5 ETag if that is all
it has.

### Between two different stores

Each side can have its own address and keys, for example to copy a bucket to
another provider. Keys go in the environment, never on the command line, where
other users of the machine could read them:

```sh
export BRCLONE_SRC_S3_ACCESS_KEY_ID=...  BRCLONE_SRC_S3_SECRET_ACCESS_KEY=...
export BRCLONE_DST_S3_ACCESS_KEY_ID=...  BRCLONE_DST_S3_SECRET_ACCESS_KEY=...

brclone copy s3://old-bucket s3://archive/old-bucket \
    --src-s3-endpoint https://old.example.com --src-s3-path-style \
    --dst-s3-endpoint https://new.example.com --dst-s3-region REGION
```

`--src-s3-endpoint`, `--src-s3-region`, `--src-s3-profile` and
`--src-s3-path-style`, and the same with `--dst-`, set one side only. A side
without its own keys uses the usual AWS variables and files.

There is a step-by-step guide for this in [docs/s3-to-s3.md](docs/s3-to-s3.md).

### What an S3 copy keeps

- **Kept:** the content; the modification time, as object metadata in rclone's
  format; the file mode; and, for objects uploaded in one piece, brclone's XXH3
  checksum.
- **Not kept:** Content-Type and other headers, the source's own metadata, tags,
  ACLs, storage class, and older versions.
- **Not possible on S3:** symlinks and empty folders. They are noted as skipped.

Large files are uploaded in 16 MiB parts (`--s3-part-size`); at most
`--transfers` + 4 parts are held in memory at once.

## Running in Docker or Kubernetes

```sh
docker run --rm \
    -v /data:/data:ro -v /backup:/backup -v "$PWD/reports:/reports" \
    ghcr.io/novelai/betterclone:v0.2.1 \
    brclone copy /data /backup --report-dir /reports
```

- **Reports:** mount a folder and point `--report-dir` at it. Otherwise the report
  is written inside the container and disappears with it.
- **SSH:** mount what `ssh` needs, for example your agent
  (`-v "$SSH_AUTH_SOCK:/agent" -e SSH_AUTH_SOCK=/agent`) and a `known_hosts` file
  at `/root/.ssh/known_hosts`.
- **S3:** pass the keys as environment variables (`-e AWS_ACCESS_KEY_ID ...`).
- **File owner:** the container runs as root, so files it creates on mounted
  folders belong to root unless you add `--user "$(id -u):$(id -g)"`.

`docker build -t brclone .` builds the image yourself;
`--build-arg UBUNTU_VERSION=...` picks another Ubuntu release.

## When something goes wrong

### It seems stuck

A run that isn't moving is waiting for something, and brclone tells you what:

- After 10 seconds, the progress line says what it is waiting for, for example
  `for 95 s: waiting for nas to list photos/2025`.
- Press **Ctrl-\\**, or run `kill -USR1 <pid>` from another shell, to print what
  every thread is doing right now and for how long. The run carries on.
- `-v` logs each stage as it starts, each SSH connection opened or lost, and
  everything that took 10 seconds or more.

This is what the machine running brclone can see. When it is waiting on an SSH
server, it tells you which file or folder it asked about, not why that server is
slow.

### Stopping and starting again

Press Ctrl-C once and wait. brclone stops cleanly, removes its unfinished files
(on S3, it cancels its unfinished uploads) and exits with code 130. Run the same
command again to continue.

A second Ctrl-C, or `kill -9`, stops it at once and can leave temporary files
behind, named `.brclone-*.tmp`. `--clean-stale-temps` removes them on the next
run. On S3, unfinished multipart uploads stay in the store, and are charged for,
until they are cancelled or a lifecycle rule removes them.

### Exit code 3

This means brclone's own records disagree with each other. It is either a bug in
brclone or something else writing to the destination during the run. Do not just
run it again: keep the report folder and report the problem.

## Good to know

### What is not copied

- **Deletions.** brclone is not a mirror. Files deleted from the source stay at
  the destination.
- **Hard links** are copied as separate files.
- **Owner and group** are not copied. Files belong to whoever runs brclone.
- **Sparse files** arrive in full.
- **Extended attributes and ACLs** only with `--xattrs` (see below).

The content is always complete. Modes and modification times are kept.

### Symlinks

- **Inside the folder being copied,** a symlink is copied as a symlink. Where it
  points is copied exactly as it is, not followed or changed. A link to an
  absolute path, or one that climbs out with `..`, points wherever that path
  leads on the destination machine.
- **`--copy-links`** copies what links point to instead, even outside the source
  folder. A link that leads nowhere is noted as `dangling_symlink`; a link to one
  of its own parent folders is noted as `directory_loop`.
- **A symlink given as SRC** is followed.
- **At the destination,** brclone never writes through a symlink. A link where a
  file belongs is replaced by the file. A link where a folder is needed is
  reported as a `type_conflict` and left alone.
- **S3** has no symlinks; they are skipped unless you use `--copy-links`.

That last-but-one rule holds for what the destination contains when brclone looks
at it. If someone replaces a folder with a symlink during the run, brclone will
follow it. Don't copy into a folder that someone you don't trust can change
while the copy runs.

### Extended attributes and ACLs

`--xattrs` copies extended attributes along with the files. On Linux, ACLs are
stored as extended attributes, so they come along too.

- **Copied:** `user.*`, `trusted.*` (needs root), file capabilities, and ACLs.
  Attributes that describe the machine rather than the file, such as SELinux
  labels, are left alone.
- **Files already at the destination** get their attributes without being copied
  again, so you can add `--xattrs` to an earlier copy by running it again.
- **Linux only,** on local disks and SSH servers. On S3 or macOS, brclone says so
  once and copies everything else.
- **An attribute that cannot be set** (for example on a filesystem without ACLs)
  is noted in `manifest.jsonl`. The file itself is still copied.
- ACLs name users and groups by number and arrive unchanged.
- `check` does not compare extended attributes.

### Limits

- **SFTP-only servers** cannot be used. brclone has to run its own program on the
  server.
- **AWS S3 itself has not been tested yet.** The tests use an S3 server written
  for testing and versitygw, a real S3-compatible server.
- **Some S3 objects have no checksum brclone can read.** Objects that other tools
  uploaded in parts usually have neither a CRC32 nor an MD5 ETag, and brclone does
  not read CRC32C, SHA or CRC64NVME checksums. Such objects are checked only by
  size when downloaded, and `check` reports them as `unverifiable`.
  `check --s3-verify-download` downloads and compares both sides in full.
- **A bucket is treated as a tree of files.** Empty "folder marker" objects (keys
  ending in `/`) are passed over, and keys that cannot be file paths (such as
  `a//b`, or `a` next to `a/b`) are reported and not copied.
- **Reading back from the disk** does not mean much on network filesystems or
  tmpfs, where there is no local disk to read from.
- **`rclone serve s3`** cannot take multipart uploads from brclone. Raise
  `--s3-part-size` above your largest file.
- **With `--remote-bin`, or a build without helpers,** both ends must be the same
  version of brclone.
- **What has been tested where:** SSH between two real machines has been tried
  once by hand (Linux and an Apple silicon Mac); everything else over SSH ran
  against a server on the same machine. The Intel Mac helper has never run on an
  Intel Mac, and the Linux arm64 helper only in an emulator.

## Performance

Measured on one machine: 8 cores, btrfs on an encrypted NVMe SSD, rsync 3.5.2,
rclone 1.75.2. Each number is the median of three runs, in seconds; lower is
better. Every run started with an empty destination and nothing cached, and the
time includes flushing the destination to disk.

**Local disk to local disk:**

| | 100,000 files in 1,100 folders (977 MB) | 4 files of 2 GiB | 100,000 files in 20,000 folders (584 MB) |
|---|---|---|---|
| `rsync -a` | 11.7 | 6.5 | 9.2 |
| `rsync -a`, then `rsync -c` to verify | 17.6 | 11.4 | 14.3 |
| `rclone copy` | 8.2 | 6.3 | 8.2 |
| `rclone copy --transfers 16` | 7.4 | 6.8 | 9.2 |
| `brclone copy` | **5.1** | **4.6** | **6.2** |
| `brclone copy --verify cache` | 4.9 | 4.3 | 6.7 |

**Over SSH, to a server on the same machine:**

| | 100,000 files in 1,100 folders | 4 files of 2 GiB | 100,000 files in 20,000 folders |
|---|---|---|---|
| `rsync -a -e ssh` | 12.0 | 15.1 | 9.0 |
| `brclone copy` | **8.7** | 15.4 | **7.2** |
| `brclone copy --verify cache` | 9.2 | 10.5 | 9.1 |

With 10 ms of delay added to every round trip, brclone took 8.9 s against
rsync's 11.1 s on the first set, and 9.1 s against 9.2 s on the third.

Keep in mind:

- Timings on this machine varied by up to 30% from one session to the next.
  Differences of a few percent mean nothing.
- Over SSH, both ends shared the same 8 cores. Two real machines over a real
  network have not been measured.
- On a single spinning disk, reading everything back costs a second pass, so
  expect brclone to be slower than `rsync -a` there (which does not read back what
  it wrote).
- Nothing has been measured with S3.

`bench/run.sh [small|large|dirs|all] [runs]` runs these benchmarks again. The
comments at the top of the script say how to point it at an SSH server.

## Working on brclone

### Building with the SSH helpers

brclone carries a helper for each kind of server (see [Over SSH](#over-ssh)). The
helpers are themselves builds of brclone, without S3, and get built into the main
program when it is compiled.

```sh
rustup target add x86_64-unknown-linux-musl aarch64-unknown-linux-musl
./build-helpers.sh target/helpers
BRCLONE_EMBED_HELPER="$(ls -d "$PWD"/target/helpers/* | paste -sd: -)" cargo build --release
```

That gives the two Linux helpers. The two macOS helpers have to be built on a Mac
([prebuilt-helpers/README.md](prebuilt-helpers/README.md)); add their files to the
list to have all four. `brclone --version` shows which helpers a build carries.

### How the code is laid out

| Path | What is there |
|---|---|
| `src/cli.rs` | The command line: reads the options, opens both sides, prints the summary. |
| `src/engine/` | The copy itself. `scan.rs` walks both sides together and decides what to do with each entry, `transfer.rs` moves file contents, `record.rs` keeps the counts that must add up, `compare.rs` is `check` and the final audit, `status.rs` is the progress line. |
| `src/backend/` | The three kinds of place files can be: `local.rs`, `ssh.rs`, `s3.rs`, behind one interface in `mod.rs`. |
| `src/serve.rs`, `src/proto.rs` | The program on the other end of an SSH connection, and the messages the two ends exchange. |
| `src/helper.rs`, `src/helper_file.rs`, `build.rs` | The helpers brclone carries for SSH servers. |
| `src/platform.rs` | Linux and macOS system calls Rust's standard library does not offer, such as dropping a file from the memory cache. |
| `src/hash.rs`, `src/md5.rs` | Checksums. |
| `src/activity.rs` | What every thread is doing, for when a run seems stuck. |
| `tests/` | Integration tests (below). |
| `bench/` | Benchmark scripts. |

### Tests

```sh
cargo test                          # everything this machine can run
cargo test --no-default-features    # without S3, as CI does on macOS
```

| File | What it tests |
|---|---|
| `tests/fault.rs` | Every way a copy can go wrong: corrupted and short writes, damage on disk after writing, folders that cannot be listed, files that vanish or change, and a destination that claims to have saved a file it didn't. Each one must end up written down in the report, with nothing damaged left under a real file name. |
| `tests/cli.rs` | The real program on real folders: odd names, unreadable entries, read-only destinations, Ctrl-C and `kill -9` in the middle of a run, a file growing while it is copied, symlinks everywhere, random trees. Also that "read back from the disk" really reads from the disk. |
| `tests/ssh.rs` | SSH copies through a fake `ssh` command that runs the other end on the same machine, and the helper being installed and reused. |
| `tests/ssh_real.rs` | The same through a real OpenSSH client and server. The test starts its own `sshd` on localhost. |
| `tests/s3.rs` | S3 against a small S3 server inside the test, which can be told to misbehave. Also against `rclone serve s3` if rclone is installed. |
| `tests/s3_local.rs` | Bucket to bucket between two versitygw servers in containers, including objects uploaded the way other tools upload them. |
| `tests/alpine-remote.sh IMAGE` | The Docker image against an Alpine server that has nothing but `sshd`. Needs Docker; not part of `cargo test`. `ALPINE_PLATFORM=linux/arm64` tests an emulated arm64 server. |

Some tests skip themselves, with a message, when the machine lacks what they
need:

- `tests/ssh_real.rs` needs `sshd` installed. Set `BRCLONE_REQUIRE_REAL_SSH=1` to
  fail instead of skipping.
- `tests/s3_local.rs` needs podman or docker. Set `BRCLONE_REQUIRE_LOCAL_S3=1` to
  fail instead of skipping.

### CI and releases

[`.github/workflows/brclone.yaml`](.github/workflows/brclone.yaml) runs on every
push to any branch, and on pull requests from forks (steps 1 and 2 only):

1. **On a macOS runner:** the tests without S3, and a build of the two macOS
   helpers.
2. **On Linux, at the same time:** formatting, clippy, all the tests, and the real
   SSH and real S3 tests with skipping turned off.
3. **When both have passed:** builds the Docker image with all four helpers, tries
   it out, tests it against an Alpine server on x86_64 and on arm64, and publishes
   it as `ghcr.io/novelai/betterclone:<first 7 characters of the commit>`. The
   brclone from the image is attached to the run as a download.

To make a release, set the new version in `Cargo.toml`, commit, and push a tag
with that version:

```sh
git tag v0.2.2 && git push origin v0.2.2
```

CI then publishes a GitHub release with `brclone-v0.2.2-linux-x86_64.tar.gz` and
its SHA-256, and tags the image `ghcr.io/novelai/betterclone:v0.2.2`. It refuses
if the tag and the version in `Cargo.toml` differ.

## License

brclone is free software: you can redistribute it and change it under the terms
of the GNU General Public License, version 3 or (at your option) any later
version. See [LICENSE](LICENSE).

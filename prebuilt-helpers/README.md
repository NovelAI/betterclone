# Helpers built somewhere else

brclone carries helpers for remote hosts (see "Over ssh" in the main README). The
Docker build makes the Linux ones itself. The macOS ones are built on a Mac, so they
are built first and put here, and the Docker build picks up whatever
`brclone-helper-*` files it finds in this directory. CI does this on every push,
on a macOS runner.

The directory is empty in the repository. An image built without the macOS helpers
works; it only cannot install itself on a Mac.

To make one by hand, on a Mac:

```sh
cargo build --release --no-default-features
cp target/release/brclone prebuilt-helpers/brclone-helper-$(uname -m)-darwin
```

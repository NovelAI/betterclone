#!/usr/bin/env bash
# Benchmark brclone against rsync and rclone on this machine's disk.
#
#   bench/run.sh [small|large|dirs|all] [runs]
#
# To measure copying over ssh instead (to this same machine, so it measures the
# tools and the ssh cipher, not a network), set
#
#   BENCH_SSH_CMD   the ssh command with its options, e.g. "ssh" or "ssh -F cfg"
#   BENCH_SSH_HOST  the host to log in to, e.g. localhost
#
# For a link with latency, run bench/delay_proxy.py in front of the ssh server and
# point BENCH_SSH_HOST at it.
#
# Datasets are generated under target/bench (bench/gen.py) if missing. Every run
# starts with an empty destination and a cold source cache, and the time includes a
# final sync of the destination filesystem, so tools that leave data in the page
# cache are not credited for work they have not done. The median of the runs is
# reported.
set -u
cd "$(dirname "$0")/.."

WHAT=${1:-all}
RUNS=${2:-3}
D=target/bench
B=target/release/brclone
mkdir -p "$D"

[ -x "$B" ] || cargo build --release || exit 1
need() { [ -d "$D/$1" ] || python3 bench/gen.py "$1" "$D/$1" || exit 1; }
case "$WHAT" in
small | large | dirs) need "$WHAT" ;;
all)
    need small
    need large
    need dirs
    ;;
esac

median() { sort -n | awk '{a[NR]=$1} END {print a[int((NR+1)/2)]}'; }

# one NAME SRC CMD... ; the command gets $SRC and $OUT substituted by the caller
bench() {
    local name=$1 src=$2
    shift 2
    local times=() rc=0
    for _ in $(seq "$RUNS"); do
        rm -rf "$D/out"
        sync -f "$D"
        sleep 2 # let the filesystem finish cleaning up the deleted tree
        python3 bench/evict.py "$src" >/dev/null 2>&1
        local t0 t1
        t0=$(date +%s.%N)
        "$@" >/dev/null 2>"$D/err.txt" || rc=$?
        sync -f "$D"
        t1=$(date +%s.%N)
        times+=("$(echo "$t1 - $t0" | bc)")
    done
    local med
    med=$(printf '%s\n' "${times[@]}" | median)
    printf '%-44s median %7.2fs   runs: %s   rc=%s\n' "$name" "$med" "${times[*]}" "$rc"
}

suite() {
    local label=$1 src=$2
    echo "== $label =="
    bench "rsync -a" "$src" rsync -a "$src/" "$D/out/"
    bench "rsync -a, then rsync -c to verify" "$src" \
        sh -c "rsync -a '$src/' '$D/out/' && sync -f '$D' && python3 bench/evict.py '$D/out' && rsync -acn --itemize-changes '$src/' '$D/out/'"
    bench "rclone copy" "$src" rclone copy "$src" "$D/out"
    bench "rclone copy --transfers 16" "$src" rclone copy --transfers 16 "$src" "$D/out"
    bench "brclone copy (verify media, default)" "$src" \
        "$B" copy "$src" "$D/out" --report-dir "$D/rep" -q
    bench "brclone copy --verify cache" "$src" \
        "$B" copy "$src" "$D/out" --report-dir "$D/rep" -q --verify cache
    echo
}

# The same, with the destination reached through ssh.
ssh_suite() {
    local label=$1 src=$2
    local out="$PWD/$D/out"
    echo "== over ssh to $BENCH_SSH_HOST: $label =="
    bench "rsync -a -e ssh" "$src" rsync -a -e "$BENCH_SSH_CMD" "$src/" "$BENCH_SSH_HOST:$out/"
    bench "brclone copy (verify media, default)" "$src" \
        "$B" copy "$src" "$BENCH_SSH_HOST:$out" --ssh-cmd "$BENCH_SSH_CMD" \
        --remote-bin "$PWD/$B" --report-dir "$D/rep" -q
    bench "brclone copy --verify cache" "$src" \
        "$B" copy "$src" "$BENCH_SSH_HOST:$out" --ssh-cmd "$BENCH_SSH_CMD" \
        --remote-bin "$PWD/$B" --report-dir "$D/rep" -q --verify cache
    echo
}

if [ -n "${BENCH_SSH_CMD:-}" ] && [ -n "${BENCH_SSH_HOST:-}" ]; then
    suite() { ssh_suite "$@"; }
fi

echo "host: $(nproc) cores, $(findmnt -no FSTYPE -T "$D") on $(findmnt -no SOURCE -T "$D")"
echo "rsync $(rsync --version | head -1 | awk '{print $3}'), $(rclone --version | head -1), brclone $("$B" --version | awk '{print $2}')"
echo

run_small() { suite "100,000 small files in 1,100 directories, $(du -sh "$D/small" | cut -f1)" "$D/small"; }
run_large() { suite "4 files of 2 GiB" "$D/large"; }
run_dirs() { suite "100,000 small files in 20,000 directories, $(du -sh "$D/dirs" | cut -f1)" "$D/dirs"; }

case "$WHAT" in
small) run_small ;;
large) run_large ;;
dirs) run_dirs ;;
all)
    run_small
    run_large
    run_dirs
    ;;
*)
    echo "usage: bench/run.sh [small|large|dirs|all] [runs]" >&2
    exit 2
    ;;
esac
rm -rf "$D/out"

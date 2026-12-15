#!/usr/bin/env python3
"""Generate benchmark datasets: many small files, a few large ones, many directories."""
import os, sys, random

def small(root, files=100_000, seed=1):
    rnd = random.Random(seed)
    blob = os.urandom(1 << 20)
    n = 0
    for a in range(100):
        for b in range(10):
            d = os.path.join(root, f"d{a:03d}", f"s{b:02d}")
            os.makedirs(d, exist_ok=True)
            for c in range(files // 1000):
                size = rnd.randint(1, 16 * 1024)
                off = rnd.randint(0, len(blob) - size)
                with open(os.path.join(d, f"f{c:04d}.dat"), "wb") as f:
                    f.write(blob[off:off + size])
                n += 1
    return n

def dirs(root, count=20_000, per_dir=5, seed=6):
    """Many directories with a few small files each."""
    rnd = random.Random(seed)
    blob = os.urandom(1 << 20)
    for i in range(count):
        d = os.path.join(root, f"a{i % 50:02d}", f"b{i % 500:03d}", f"c{i:05d}")
        os.makedirs(d)
        for j in range(per_dir):
            size = rnd.randint(100, 8000)
            off = rnd.randint(0, len(blob) - size)
            with open(os.path.join(d, f"f{j}.dat"), "wb") as f:
                f.write(blob[off:off + size])
    return count * per_dir

def large(root, count=4, gib=2):
    os.makedirs(root, exist_ok=True)
    for i in range(count):
        with open(os.path.join(root, f"big{i}.bin"), "wb") as f:
            for _ in range(gib * 16):
                f.write(os.urandom(64 << 20))

if __name__ == "__main__":
    kind, root = sys.argv[1], sys.argv[2]
    if kind == "small":
        print(small(root), "files")
    elif kind == "large":
        large(root)
    elif kind == "dirs":
        print(dirs(root), "files")
    else:
        sys.exit("usage: gen.py small|large|dirs DIR")

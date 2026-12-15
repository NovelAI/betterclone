#!/usr/bin/env python3
"""Drop the page cache for every file under the given directories (no root needed)."""
import os, sys
for root in sys.argv[1:]:
    for d, _, files in os.walk(root):
        for name in files:
            try:
                fd = os.open(os.path.join(d, name), os.O_RDONLY)
            except OSError:
                continue
            try:
                os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            finally:
                os.close(fd)

"""Copies stdin to a file, one arrival time per line."""
import sys
import time

with open(sys.argv[1], "a", buffering=1) as out:
    for line in sys.stdin.buffer:
        out.write(f"{time.time():.3f}\t{line.decode(errors='replace')}")

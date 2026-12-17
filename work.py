#!/usr/bin/env python3
"""
CPU workload script (Batch 2 WIP)
WIP BUG: uses time.monotonic() instead of time.process_time(), so SIGSTOP time counts as elapsed!
"""

import os
import sys
import time


def burn_cpu(duration: float) -> int:
    end = time.monotonic() + duration
    count = 0
    n = 3
    while time.monotonic() < end:
        for _ in range(200):
            is_prime = True
            d = 3
            while d * d <= n:
                if n % d == 0:
                    is_prime = False
                    break
                d += 2
            if is_prime:
                count += 1
            n += 2
    return count


if __name__ == "__main__":
    secs = float(sys.argv[1]) if len(sys.argv) >= 2 else 0.5
    label = sys.argv[2] if len(sys.argv) >= 3 else "job"
    t0 = time.monotonic()
    primes = burn_cpu(secs)
    print(f"[{label}] pid={os.getpid()} primes={primes} wall={time.monotonic()-t0:.2f}s")

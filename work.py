#!/usr/bin/env python3
import os
import sys
import time


def burn_cpu(cpu_seconds: float) -> int:
    # burns real process CPU time counting primes; pauses cleanly on SIGSTOP
    start_cpu = time.process_time()
    count = 0
    n = 3
    while (time.process_time() - start_cpu) < cpu_seconds:
        for _ in range(250):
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
    c0 = time.process_time()
    primes = burn_cpu(secs)
    wall = time.monotonic() - t0
    cpu = time.process_time() - c0
    print(f"[{label}] pid={os.getpid()} primes={primes} cpu={cpu:.2f}s wall={wall:.2f}s")

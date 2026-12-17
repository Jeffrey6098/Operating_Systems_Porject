#!/usr/bin/env python3
"""
HW4 - Concurrency Primitives & OS Pipelines (Batch 2 WIP)
Working BoundedBuffer + SharedJobQueue + multi-stage pipeline.
Known WIP limitations:
- Doesn't track pipeline stages in MemoryAllocator yet
- Consumer exits immediately on BrokenPipeError without draining producer (can hang on large pipes)
"""

import heapq
import os
import signal
import threading
from collections import deque
from typing import Any, Dict, List, Optional


class BoundedBuffer:
    def __init__(self, capacity: int = 8) -> None:
        self.capacity = capacity
        self._buf: deque = deque()
        self._cond = threading.Condition()
        self.produced = 0
        self.consumed = 0
        self.bytes_transferred = 0

    def put(self, item: Any) -> None:
        with self._cond:
            while len(self._buf) >= self.capacity:
                self._cond.wait()
            self._buf.append(item)
            if item is not None:
                self.produced += 1
                if isinstance(item, (bytes, bytearray)):
                    self.bytes_transferred += len(item)
            self._cond.notify_all()

    def get(self) -> Any:
        with self._cond:
            while len(self._buf) == 0:
                self._cond.wait()
            item = self._buf.popleft()
            if item is not None:
                self.consumed += 1
            self._cond.notify_all()
            return item

    def stats(self) -> Dict[str, int]:
        with self._cond:
            return {
                "produced": self.produced,
                "consumed": self.consumed,
                "bytes_transferred": self.bytes_transferred,
            }


class SharedJobQueue:
    def __init__(self, capacity: int = 64) -> None:
        self.capacity = capacity
        self._cond = threading.Condition()
        self._items: List[Any] = []

    def push(self, job: Any) -> bool:
        with self._cond:
            while len(self._items) >= self.capacity:
                self._cond.wait()
            self._items.append(job)
            self._cond.notify_all()
            return True

    def pop_next(self, policy: str = "fcfs") -> Optional[Any]:
        with self._cond:
            if not self._items:
                return None
            if policy == "priority":
                best_i = min(range(len(self._items)), key=lambda i: (self._items[i].priority, self._items[i].seq))
                job = self._items.pop(best_i)
            else:
                job = self._items.pop(0)
            self._cond.notify_all()
            return job

    def drain(self, policy: str = "fcfs") -> List[Any]:
        with self._cond:
            if policy == "priority":
                heap = [(j.priority, j.seq, j) for j in self._items]
                heapq.heapify(heap)
                out = [heapq.heappop(heap)[2] for _ in range(len(heap))]
            else:
                out = list(self._items)
            self._items.clear()
            self._cond.notify_all()
            return out

    def snapshot(self) -> List[Any]:
        with self._cond:
            return list(self._items)

    def size(self) -> int:
        with self._cond:
            return len(self._items)


def run_pipeline(stages_argv: List[List[str]], buffer_capacity: int = 8) -> Dict[str, Any]:
    # forks real OS pipeline stages bridged via BoundedBuffer threads
    num_stages = len(stages_argv)
    num_links = num_stages - 1
    prod_pipes = [os.pipe() for _ in range(num_links)]
    cons_pipes = [os.pipe() for _ in range(num_links)]
    final_r, final_w = os.pipe()

    all_fds = [fd for pair in prod_pipes + cons_pipes for fd in pair] + [final_r, final_w]
    pids: List[int] = []

    for i, argv in enumerate(stages_argv):
        in_fd = cons_pipes[i - 1][0] if i > 0 else None
        out_fd = prod_pipes[i][1] if i < num_links else final_w
        pid = os.fork()
        if pid == 0:
            try:
                signal.signal(signal.SIGPIPE, signal.SIG_DFL)
                if in_fd is not None:
                    os.dup2(in_fd, 0)
                if out_fd is not None:
                    os.dup2(out_fd, 1)
                for fd in all_fds:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                os.execvp(argv[0], argv)
            except OSError:
                os._exit(127)
        pids.append(pid)

    for r, w in prod_pipes:
        os.close(w)
    for r, w in cons_pipes:
        os.close(r)
    os.close(final_w)

    buffers = [BoundedBuffer(capacity=buffer_capacity) for _ in range(num_links)]
    threads: List[threading.Thread] = []

    def _prod(fd: int, buf: BoundedBuffer) -> None:
        try:
            while True:
                data = os.read(fd, 1024)
                if not data:
                    break
                buf.put(data)
        finally:
            buf.put(None)
            os.close(fd)

    def _cons(fd: int, buf: BoundedBuffer) -> None:
        try:
            while True:
                chunk = buf.get()
                if chunk is None:
                    break
                os.write(fd, chunk)  # WIP BUG: BrokenPipeError breaks out early w/o draining buf
        except OSError:
            pass
        finally:
            os.close(fd)

    for idx in range(num_links):
        t1 = threading.Thread(target=_prod, args=(prod_pipes[idx][0], buffers[idx]), daemon=True)
        t2 = threading.Thread(target=_cons, args=(cons_pipes[idx][1], buffers[idx]), daemon=True)
        threads.extend([t1, t2])
        t1.start()
        t2.start()

    out_chunks = []
    while True:
        chunk = os.read(final_r, 4096)
        if not chunk:
            break
        out_chunks.append(chunk)
    os.close(final_r)

    for t in threads:
        t.join()

    exit_codes = []
    for pid in pids:
        _, st = os.waitpid(pid, 0)
        exit_codes.append(os.WEXITSTATUS(st) if os.WIFEXITED(st) else 1)

    return {
        "pids": pids,
        "exit_codes": exit_codes,
        "output": b"".join(out_chunks).decode("utf-8", errors="replace"),
        "buffer_stats": [b.stats() for b in buffers],
    }

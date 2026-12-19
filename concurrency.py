#!/usr/bin/env python3


import heapq
import os
import signal
import threading
from collections import deque
from typing import Any, Dict, List, Optional, Tuple


class BoundedBuffer:
    """Thread-safe bounded buffer using a threading.Condition (HW4 pattern)."""

    def __init__(self, capacity: int = 8) -> None:
        # init bounded deque, cond var, and transfer metrics
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        self.capacity = capacity
        self._buf: deque = deque()
        self._cond = threading.Condition()
        self.produced = 0
        self.consumed = 0
        self.full_waits = 0
        self.empty_waits = 0
        self.bytes_transferred = 0

    def put(self, item: Any) -> None:
        # blocks while full, pushes item (None = poison pill), wakes consumers
        with self._cond:
            while len(self._buf) >= self.capacity:
                self.full_waits += 1
                self._cond.wait()
            self._buf.append(item)
            if item is not None:
                self.produced += 1
                if isinstance(item, (bytes, bytearray)):
                    self.bytes_transferred += len(item)
            self._cond.notify_all()

    def get(self) -> Any:
        # blocks while empty, pops oldest item, wakes producers
        with self._cond:
            while len(self._buf) == 0:
                self.empty_waits += 1
                self._cond.wait()
            item = self._buf.popleft()
            if item is not None:
                self.consumed += 1
            self._cond.notify_all()
            return item

    def stats(self) -> Dict[str, int]:
        # returns locked snapshot of buffer activity counters
        with self._cond:
            return {
                "capacity": self.capacity,
                "buffered": len(self._buf),
                "produced": self.produced,
                "consumed": self.consumed,
                "full_waits": self.full_waits,
                "empty_waits": self.empty_waits,
                "bytes_transferred": self.bytes_transferred,
            }


class SharedJobQueue:
    """Locked shared queue coordinating shell submit (producer) & workers (consumers)."""

    def __init__(self, capacity: int = 64) -> None:
        # init condition-guarded queue storage + FIFO/priority helpers
        self.capacity = capacity
        self._cond = threading.Condition()
        self._items: List[Any] = []
        self._closed = False

    def push(self, job: Any) -> bool:
        # blocks if queue full, inserts job, notifies waiting workers
        with self._cond:
            while len(self._items) >= self.capacity and not self._closed:
                self._cond.wait()
            if self._closed:
                return False
            self._items.append(job)
            self._cond.notify_all()
            return True

    def pop_next(self, policy: str = "fcfs", block: bool = False) -> Optional[Any]:
        # pops next job by policy (fcfs=FIFO, priority=min(prio, seq))
        with self._cond:
            while len(self._items) == 0:
                if not block or self._closed:
                    return None
                self._cond.wait()
            if policy == "priority":
                # heap-select lowest (priority, seq) cleanly
                best_idx = 0
                best_key = (self._items[0].priority, self._items[0].seq)
                for i in range(1, len(self._items)):
                    k = (self._items[i].priority, self._items[i].seq)
                    if k < best_key:
                        best_key = k
                        best_idx = i
                job = self._items.pop(best_idx)
            else:
                job = self._items.pop(0)
            self._cond.notify_all()
            return job

    def drain(self, policy: str = "fcfs") -> List[Any]:
        # atomically drains all queued jobs ordered by active policy
        with self._cond:
            if policy == "priority":
                heap = [(j.priority, j.seq, j) for j in self._items]
                heapq.heapify(heap)
                ordered = [heapq.heappop(heap)[2] for _ in range(len(heap))]
            else:
                ordered = list(self._items)
            self._items.clear()
            self._cond.notify_all()
            return ordered

    def snapshot(self) -> List[Any]:
        # returns shallow copy of pending jobs under lock
        with self._cond:
            return list(self._items)

    def size(self) -> int:
        # returns current pending job count under lock
        with self._cond:
            return len(self._items)

    def close(self) -> None:
        # marks queue closed & wakes all blocked threads
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    def reopen(self) -> None:
        # re-enables queue for subsequent schedule runs
        with self._cond:
            self._closed = False
            self._cond.notify_all()


def _fork_stage(argv: List[str], stdin_fd: Optional[int], stdout_fd: Optional[int], close_fds: List[int]) -> int:
    # forks single pipeline stage w/ async-signal-safe child setup & execvp
    pid = os.fork()
    if pid == 0:
        try:
            signal.signal(signal.SIGINT, signal.SIG_DFL)
            signal.signal(signal.SIGTSTP, signal.SIG_DFL)
            signal.signal(signal.SIGPIPE, signal.SIG_DFL)
            signal.signal(signal.SIGCHLD, signal.SIG_DFL)
            try:
                os.setpgid(0, 0)
            except OSError:
                pass
            if stdin_fd is not None:
                os.dup2(stdin_fd, 0)
            if stdout_fd is not None:
                os.dup2(stdout_fd, 1)
            for fd in close_fds:
                try:
                    os.close(fd)
                except OSError:
                    pass
            os.execvp(argv[0], argv)
        except OSError as e:
            os.write(2, f"pysh: {argv[0]}: {e.strerror or e}\n".encode("utf-8", errors="replace"))
        os._exit(127)
    return pid


def run_pipeline(
    stages_argv: List[List[str]],
    mem_allocator: Any = None,
    mem_per_stage: int = 64,
    buffer_capacity: int = 8,
    chunk_size: int = 1024,
    capture_final: bool = True,
) -> Dict[str, Any]:
    """
    Runs a real multi-stage OS pipeline (cmd1 | cmd2 [| ...]) bridged by
    HW4 BoundedBuffer producer/consumer threads and tracked in MemoryAllocator.
    """
    # validate at least 2 stages
    if len(stages_argv) < 2:
        raise ValueError("Pipeline requires at least 2 commands")

    num_stages = len(stages_argv)
    num_links = num_stages - 1

    # allocate real MemoryAllocator blocks for each stage process
    alloc_names: List[str] = []
    if mem_allocator is not None:
        tag = f"pipe{os.getpid()}_{threading.get_ident() % 10000}"
        for i in range(num_stages):
            blk_name = f"{tag}_s{i + 1}"
            ok, _, _ = mem_allocator.alloc(blk_name, mem_per_stage)
            if ok:
                alloc_names.append(blk_name)

    # create OS pipes: each link has a producer-out pipe & consumer-in pipe bridged by BoundedBuffer
    prod_pipes = [os.pipe() for _ in range(num_links)]  # (r, w) <- stage i writes w, prod thread reads r
    cons_pipes = [os.pipe() for _ in range(num_links)]  # (r, w) <- cons thread writes w, stage i+1 reads r
    final_pipe = os.pipe() if capture_final else None

    all_fds: List[int] = []
    for r, w in prod_pipes + cons_pipes:
        all_fds.extend([r, w])
    if final_pipe:
        all_fds.extend([final_pipe[0], final_pipe[1]])

    pids: List[int] = []
    try:
        for i, argv in enumerate(stages_argv):
            in_fd = cons_pipes[i - 1][0] if i > 0 else None
            if i < num_links:
                out_fd = prod_pipes[i][1]
            else:
                out_fd = final_pipe[1] if final_pipe else None
            pid = _fork_stage(argv, in_fd, out_fd, all_fds)
            pids.append(pid)

        # parent closes child-only ends immediately so EOF propagates properly
        for r, w in prod_pipes:
            os.close(w)
        for r, w in cons_pipes:
            os.close(r)
        if final_pipe:
            os.close(final_pipe[1])

        buffers = [BoundedBuffer(capacity=buffer_capacity) for _ in range(num_links)]
        threads: List[threading.Thread] = []

        def _producer_worker(read_fd: int, buf: BoundedBuffer) -> None:
            # reads real stdout chunks from stage i into BoundedBuffer
            try:
                while True:
                    chunk = os.read(read_fd, chunk_size)
                    if not chunk:
                        break
                    buf.put(chunk)
            except OSError:
                pass
            finally:
                buf.put(None)  # poison pill
                try:
                    os.close(read_fd)
                except OSError:
                    pass

        def _consumer_worker(write_fd: int, buf: BoundedBuffer) -> None:
            # drains BoundedBuffer chunks into stage i+1 stdin
            broken = False
            try:
                while True:
                    chunk = buf.get()
                    if chunk is None:
                        break
                    if broken:
                        continue  # keep draining so producer never deadlocks on full buf
                    view = memoryview(chunk)
                    written = 0
                    while written < len(chunk):
                        try:
                            n = os.write(write_fd, view[written:])
                            if n <= 0:
                                broken = True
                                break
                            written += n
                        except (BrokenPipeError, OSError):
                            broken = True
                            break
            finally:
                try:
                    os.close(write_fd)
                except OSError:
                    pass

        for idx in range(num_links):
            pt = threading.Thread(target=_producer_worker, args=(prod_pipes[idx][0], buffers[idx]), daemon=True)
            ct = threading.Thread(target=_consumer_worker, args=(cons_pipes[idx][1], buffers[idx]), daemon=True)
            threads.extend([pt, ct])
            pt.start()
            ct.start()

        final_chunks: List[bytes] = []
        if final_pipe:
            try:
                while True:
                    data = os.read(final_pipe[0], 4096)
                    if not data:
                        break
                    final_chunks.append(data)
            finally:
                os.close(final_pipe[0])

        for t in threads:
            t.join()

        exit_codes: List[int] = []
        for pid in pids:
            _, status = os.waitpid(pid, 0)
            if os.WIFEXITED(status):
                exit_codes.append(os.WEXITSTATUS(status))
            elif os.WIFSIGNALED(status):
                exit_codes.append(128 + os.WTERMSIG(status))
            else:
                exit_codes.append(0)

        return {
            "pids": pids,
            "exit_codes": exit_codes,
            "output": b"".join(final_chunks).decode("utf-8", errors="replace"),
            "buffer_stats": [b.stats() for b in buffers],
        }
    finally:
        # free all MemoryAllocator blocks allocated for pipeline stages
        if mem_allocator is not None:
            for blk_name in alloc_names:
                mem_allocator.free(blk_name)

#!/usr/bin/env python3
"""
HW3 - Real OS Job Scheduler (Batch 2 WIP)
Working FCFS, Priority, and early Round Robin draft.
Known WIP issues:
- RR signals pid directly instead of killpg()
- _next_id resets to 1 after restart (overwrites old /logs/job_1.log)
- Single worker only; no log rotation when ToyFS gets full
"""

import os
import signal
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple

from concurrency import SharedJobQueue
from memory_allocator import MemoryAllocator
from toy_file_system import FSError, ToyFS

VALID_SCHED_POLICIES = ("fcfs", "priority", "rr")


@dataclass
class ScheduledJob:
    job_id: int
    seq: int
    argv: List[str]
    cmd_str: str
    priority: int = 0
    mem_size: int = 128
    submit_time: float = field(default_factory=time.monotonic)
    start_time: Optional[float] = None
    end_time: Optional[float] = None
    pid: Optional[int] = None
    exit_code: Optional[int] = None
    output: str = ""
    log_path: str = ""
    quanta_used: int = 0

    @property
    def wait_time(self) -> float:
        return max(0.0, self.start_time - self.submit_time) if self.start_time else 0.0

    @property
    def turnaround_time(self) -> float:
        return max(0.0, self.end_time - self.submit_time) if self.end_time else 0.0


class JobScheduler:
    def __init__(
        self,
        job_queue: SharedJobQueue,
        mem_allocator: MemoryAllocator,
        fs: ToyFS,
        save_fs_cb: Optional[Callable[[], None]] = None,
        policy: str = "fcfs",
        quantum: float = 0.5,
    ) -> None:
        self.job_queue = job_queue
        self.mem_allocator = mem_allocator
        self.fs = fs
        self.save_fs_cb = save_fs_cb
        self.policy = policy
        self.quantum = quantum
        self._lock = threading.Lock()
        self._next_id = 1  # WIP BUG: resets to 1 across restarts
        self._seq = 0

    def set_policy(self, policy: str) -> Tuple[bool, str]:
        p = policy.strip().lower()
        if p not in VALID_SCHED_POLICIES:
            return False, f"Invalid policy '{policy}'"
        with self._lock:
            self.policy = p
        return True, f"scheduler policy: {p}"

    def set_quantum(self, q: float) -> Tuple[bool, str]:
        if q <= 0:
            return False, "quantum must be > 0"
        with self._lock:
            self.quantum = q
        return True, f"RR quantum: {q:.2f}s"

    def submit(self, argv: List[str], priority: int = 0, mem_size: int = 128) -> ScheduledJob:
        with self._lock:
            jid = self._next_id
            self._next_id += 1
            self._seq += 1
            seq = self._seq
        job = ScheduledJob(jid, seq, list(argv), " ".join(argv), priority, mem_size)
        self.job_queue.push(job)
        return job

    def _fork_job(self, argv: List[str]) -> Tuple[int, int]:
        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            try:
                os.dup2(w_fd, 1)
                os.dup2(w_fd, 2)
                os.close(r_fd)
                os.close(w_fd)
                os.execvp(argv[0], argv)
            except OSError:
                os._exit(127)
        os.close(w_fd)
        return pid, r_fd

    def _write_log(self, job: ScheduledJob) -> None:
        # writes job log to ToyFS /logs/
        path = f"/logs/job_{job.job_id}.log"
        content = (
            f"job_id: {job.job_id}\ncmd: {job.cmd_str}\npolicy: {self.policy}\n"
            f"wait: {job.wait_time:.3f}s\nturnaround: {job.turnaround_time:.3f}s\n"
            f"--- output ---\n{job.output[:2000]}"
        )
        try:
            self.fs.write(path, content.encode("utf-8"))
            job.log_path = path
        except FSError:
            job.log_path = "(fs error)"

    def _run_blocking(self, job: ScheduledJob) -> ScheduledJob:
        blk_name = f"sjob_{job.job_id}"
        ok, _, _ = self.mem_allocator.alloc(blk_name, job.mem_size)
        if not ok:
            job.start_time = job.end_time = time.monotonic()
            job.exit_code = -1
            return job
        try:
            job.start_time = time.monotonic()
            pid, r_fd = self._fork_job(job.argv)
            job.pid = pid
            chunks = []
            while True:
                d = os.read(r_fd, 4096)
                if not d:
                    break
                chunks.append(d)
            os.close(r_fd)
            _, st = os.waitpid(pid, 0)
            job.end_time = time.monotonic()
            job.exit_code = os.WEXITSTATUS(st) if os.WIFEXITED(st) else 1
            job.quanta_used = 1
            job.output = b"".join(chunks).decode("utf-8", errors="replace")
        finally:
            self.mem_allocator.free(blk_name)
        self._write_log(job)
        return job

    def _run_rr(self, jobs: List[ScheduledJob]) -> List[ScheduledJob]:
        # early WIP Round Robin draft using SIGSTOP/SIGCONT
        ready = deque(jobs)
        procs: Dict[int, Dict[str, Any]] = {}
        finished: List[ScheduledJob] = []

        while ready:
            job = ready.popleft()
            st = procs.get(job.job_id)
            if st is None:
                blk = f"sjob_{job.job_id}"
                self.mem_allocator.alloc(blk, job.mem_size)
                job.start_time = time.monotonic()
                pid, r_fd = self._fork_job(job.argv)
                job.pid = pid
                st = {"pid": pid, "r_fd": r_fd, "blk": blk}
                procs[job.job_id] = st
            else:
                try:
                    os.kill(st["pid"], signal.SIGCONT)  # WIP: should use killpg
                except ProcessLookupError:
                    pass

            job.quanta_used += 1
            end_t = time.monotonic() + self.quantum
            exited = False
            status = 0
            while time.monotonic() < end_t:
                wpid, status = os.waitpid(st["pid"], os.WNOHANG)
                if wpid == st["pid"]:
                    exited = True
                    break
                time.sleep(0.01)

            if exited:
                job.end_time = time.monotonic()
                job.exit_code = os.WEXITSTATUS(status) if os.WIFEXITED(status) else 1
                try:
                    job.output = os.read(st["r_fd"], 4096).decode("utf-8", errors="replace")
                    os.close(st["r_fd"])
                except OSError:
                    pass
                self.mem_allocator.free(st["blk"])
                procs.pop(job.job_id, None)
                self._write_log(job)
                finished.append(job)
            else:
                try:
                    os.kill(st["pid"], signal.SIGSTOP)
                except ProcessLookupError:
                    pass
                ready.append(job)
        return finished

    def run_all(self) -> List[ScheduledJob]:
        if self.job_queue.size() == 0:
            return []
        if self.policy == "rr":
            done = self._run_rr(self.job_queue.drain("fcfs"))
        else:
            done = []
            while True:
                job = self.job_queue.pop_next(self.policy)
                if job is None:
                    break
                done.append(self._run_blocking(job))
        if self.save_fs_cb:
            self.save_fs_cb()
        return done


def format_schedule_report(jobs: List[ScheduledJob], policy: str) -> str:
    if not jobs:
        return "No jobs queued."
    lines = [f"=== Schedule Results [{policy}] ==="]
    for j in jobs:
        lines.append(f"#{j.job_id} pid={j.pid} prio={j.priority} wait={j.wait_time:.2f}s turnaround={j.turnaround_time:.2f}s  {j.cmd_str}")
    return "\n".join(lines)

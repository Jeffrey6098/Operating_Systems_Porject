#!/usr/bin/env python3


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
MAX_LOG_BYTES = 3500  # keep per-job logs compact inside 64KB ToyFS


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
    status: str = "queued"
    quanta_used: int = 0

    @property
    def wait_time(self) -> float:
        # wall-clock wait before 1st CPU dispatch
        if self.start_time is None:
            return 0.0
        return max(0.0, self.start_time - self.submit_time)

    @property
    def turnaround_time(self) -> float:
        # total elapsed wall-clock time from submit to completion
        if self.end_time is None:
            return 0.0
        return max(0.0, self.end_time - self.submit_time)

    @property
    def run_time(self) -> float:
        # elapsed time from 1st dispatch to completion
        if self.start_time is None or self.end_time is None:
            return 0.0
        return max(0.0, self.end_time - self.start_time)


class JobScheduler:
    """Dispatches real OS jobs with FCFS, Priority, or SIGSTOP/SIGCONT Round Robin."""

    def __init__(
        self,
        job_queue: SharedJobQueue,
        mem_allocator: MemoryAllocator,
        fs: ToyFS,
        save_fs_cb: Optional[Callable[[], None]] = None,
        policy: str = "fcfs",
        quantum: float = 0.5,
        num_workers: int = 1,
    ) -> None:
        # wire together HW3 scheduler w/ HW4 queue, HW5 allocator, and HW6 ToyFS
        self.job_queue = job_queue
        self.mem_allocator = mem_allocator
        self.fs = fs
        self.save_fs_cb = save_fs_cb
        self.policy = policy
        self.quantum = quantum
        self.num_workers = num_workers

        self._state_lock = threading.Lock()
        self._mem_cond = threading.Condition()
        self._next_id = self._detect_next_job_id()
        self._seq = 0
        self.active_jobs: Dict[int, ScheduledJob] = {}  # pid -> ScheduledJob (visible to memstat)
        self.completed_jobs: List[ScheduledJob] = []

    def _detect_next_job_id(self) -> int:
        # resumes job ID numbering after existing /logs/job_<n>.log across restarts
        max_id = 0
        try:
            for name, _ in self.fs.ls("/logs"):
                if name.startswith("job_") and name.endswith(".log"):
                    num_part = name[4:-4]
                    if num_part.isdigit():
                        max_id = max(max_id, int(num_part))
        except FSError:
            pass
        return max_id + 1

    def set_policy(self, policy: str) -> Tuple[bool, str]:
        # switches scheduling policy (fcfs, priority, rr)
        p = policy.strip().lower()
        if p not in VALID_SCHED_POLICIES:
            return False, f"Invalid scheduler policy '{policy}'. Choose: fcfs, priority, rr"
        with self._state_lock:
            self.policy = p
        return True, f"scheduler policy: {p}"

    def set_quantum(self, quantum: float) -> Tuple[bool, str]:
        # sets RR time slice in seconds
        if quantum <= 0:
            return False, "quantum must be > 0 seconds"
        with self._state_lock:
            self.quantum = quantum
        return True, f"RR quantum: {quantum:.2f}s"

    def set_workers(self, n: int) -> Tuple[bool, str]:
        # sets worker thread pool size for concurrent FCFS/Priority execution
        if n < 1 or n > 16:
            return False, "workers must be between 1 and 16"
        with self._state_lock:
            self.num_workers = n
        return True, f"scheduler workers: {n}"

    def submit(self, argv: List[str], priority: int = 0, mem_size: int = 128) -> ScheduledJob:
        # creates real job descriptor & pushes into locked SharedJobQueue
        with self._state_lock:
            jid = self._next_id
            self._next_id += 1
            self._seq += 1
            seq = self._seq
        job = ScheduledJob(
            job_id=jid,
            seq=seq,
            argv=list(argv),
            cmd_str=" ".join(argv),
            priority=priority,
            mem_size=mem_size,
            submit_time=time.monotonic(),
        )
        self.job_queue.push(job)
        return job

    def get_active_jobs(self) -> List[ScheduledJob]:
        # returns snapshot of currently running scheduled jobs for memstat
        with self._state_lock:
            return list(self.active_jobs.values())

    def _acquire_mem(self, job: ScheduledJob, timeout: float = 15.0) -> Tuple[bool, str]:
        # allocates job slot from HW5 MemoryAllocator; waits on cond if pool busy
        blk_name = f"sjob_{job.job_id}"
        if job.mem_size > self.mem_allocator.pool_size:
            return False, f"Requested {job.mem_size}B exceeds pool {self.mem_allocator.pool_size}B"
        deadline = time.monotonic() + timeout
        with self._mem_cond:
            while True:
                ok, _, msg = self.mem_allocator.alloc(blk_name, job.mem_size)
                if ok:
                    return True, blk_name
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return False, msg
                self._mem_cond.wait(timeout=min(0.2, rem))

    def _release_mem(self, blk_name: str) -> None:
        # frees job memory block & wakes any worker waiting for space
        with self._mem_cond:
            self.mem_allocator.free(blk_name)
            self._mem_cond.notify_all()

    def _fork_job_process(self, argv: List[str]) -> Tuple[int, int]:
        # forks real OS child w/ pipe capturing merged stdout+stderr; returns (pid, read_fd)
        r_fd, w_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            try:
                signal.signal(signal.SIGINT, signal.SIG_DFL)
                signal.signal(signal.SIGTSTP, signal.SIG_DFL)
                signal.signal(signal.SIGCHLD, signal.SIG_DFL)
                try:
                    os.setpgid(0, 0)
                except OSError:
                    pass
                os.dup2(w_fd, 1)
                os.dup2(w_fd, 2)
                os.close(r_fd)
                os.close(w_fd)
                os.execvp(argv[0], argv)
            except OSError as e:
                os.write(2, f"pysh: {argv[0]}: {e.strerror or e}\n".encode("utf-8", errors="replace"))
            os._exit(127)
        os.close(w_fd)
        return pid, r_fd

    def _rotate_logs_if_needed(self) -> None:
        # keeps ToyFS healthy under heavy stress tests by pruning oldest /logs entries when tight
        st = self.fs.fsstat()
        while (st["inodes_total"] - st["inodes_used"] < 5) or (st["blocks_free"] < 24):
            try:
                entries = self.fs.ls("/logs")
            except FSError:
                break
            log_files = sorted(name for name, _ in entries if not name.endswith("/"))
            if not log_files:
                break
            try:
                self.fs.rm(f"/logs/{log_files[0]}")
            except FSError:
                break
            st = self.fs.fsstat()

    def _persist_job_log(self, job: ScheduledJob) -> None:
        # writes job metadata, measured times, and captured output into ToyFS /logs/
        path = f"/logs/job_{job.job_id}.log"
        header = (
            f"job_id: {job.job_id}\n"
            f"cmd: {job.cmd_str}\n"
            f"policy: {self.policy}\n"
            f"priority: {job.priority}\n"
            f"pid: {job.pid}\n"
            f"exit_code: {job.exit_code}\n"
            f"mem_alloc: {job.mem_size}B\n"
            f"wait: {job.wait_time:.3f}s\n"
            f"turnaround: {job.turnaround_time:.3f}s\n"
            f"--- output ---\n"
        )
        body = job.output
        max_body = max(0, MAX_LOG_BYTES - len(header.encode("utf-8")))
        body_bytes = body.encode("utf-8", errors="replace")
        if len(body_bytes) > max_body:
            body_bytes = body_bytes[:max_body] + b"\n...[truncated]\n"
        payload = header.encode("utf-8") + body_bytes

        try:
            if not self.fs.exists("/logs"):
                self.fs.mkdir("/logs")
            self._rotate_logs_if_needed()
            self.fs.write(path, payload)
            job.log_path = path
        except FSError:
            job.log_path = "(fs full)"

    def _run_single_job_blocking(self, job: ScheduledJob) -> ScheduledJob:
        # runs 1 job end-to-end (alloc mem -> fork/exec -> capture -> waitpid -> free mem -> log)
        ok, blk_or_err = self._acquire_mem(job)
        if not ok:
            job.start_time = time.monotonic()
            job.end_time = job.start_time
            job.exit_code = -1
            job.status = "oom"
            job.output = f"Memory allocation failed: {blk_or_err}\n"
            self._persist_job_log(job)
            return job

        blk_name = blk_or_err
        try:
            job.start_time = time.monotonic()
            job.status = "running"
            pid, r_fd = self._fork_job_process(job.argv)
            job.pid = pid
            with self._state_lock:
                self.active_jobs[pid] = job

            chunks: List[bytes] = []
            try:
                while True:
                    data = os.read(r_fd, 4096)
                    if not data:
                        break
                    chunks.append(data)
            finally:
                os.close(r_fd)

            _, status = os.waitpid(pid, 0)
            job.end_time = time.monotonic()
            if os.WIFEXITED(status):
                job.exit_code = os.WEXITSTATUS(status)
            elif os.WIFSIGNALED(status):
                job.exit_code = 128 + os.WTERMSIG(status)
            else:
                job.exit_code = 0
            job.status = "done"
            job.quanta_used = 1
            job.output = b"".join(chunks).decode("utf-8", errors="replace")
        finally:
            if job.pid is not None:
                with self._state_lock:
                    self.active_jobs.pop(job.pid, None)
            self._release_mem(blk_name)

        self._persist_job_log(job)
        return job

    def _run_round_robin(self, jobs: List[ScheduledJob]) -> List[ScheduledJob]:
        # real preemptive RR using SIGSTOP/SIGCONT time-slicing across queued jobs
        quantum = self.quantum
        ready: deque = deque(jobs)
        # per-job runtime state: pid, blk_name, output chunks, reader thread
        procs: Dict[int, Dict[str, Any]] = {}
        finished: List[ScheduledJob] = []

        def _drain_pipe(fd: int, bucket: List[bytes]) -> None:
            # async reader prevents child stdout pipe from blocking during quantum
            try:
                while True:
                    data = os.read(fd, 4096)
                    if not data:
                        break
                    bucket.append(data)
            except OSError:
                pass
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

        try:
            while ready:
                job = ready.popleft()
                state = procs.get(job.job_id)

                if state is None:
                    # first dispatch: alloc memory & fork real process
                    ok, blk_or_err = self._acquire_mem(job, timeout=2.0)
                    if not ok:
                        # if another RR job holds pool & we can't fit right now, requeue if others active
                        if procs:
                            ready.append(job)
                            time.sleep(0.02)
                            continue
                        job.start_time = time.monotonic()
                        job.end_time = job.start_time
                        job.exit_code = -1
                        job.status = "oom"
                        job.output = f"Memory allocation failed: {blk_or_err}\n"
                        self._persist_job_log(job)
                        finished.append(job)
                        continue

                    job.start_time = time.monotonic()
                    job.status = "running"
                    pid, r_fd = self._fork_job_process(job.argv)
                    job.pid = pid
                    bucket: List[bytes] = []
                    rt = threading.Thread(target=_drain_pipe, args=(r_fd, bucket), daemon=True)
                    rt.start()
                    state = {"pid": pid, "blk": blk_or_err, "chunks": bucket, "reader": rt}
                    procs[job.job_id] = state
                    with self._state_lock:
                        self.active_jobs[pid] = job
                else:
                    # resume previously preempted process group via SIGCONT
                    try:
                        os.killpg(state["pid"], signal.SIGCONT)
                    except ProcessLookupError:
                        pass

                job.quanta_used += 1
                slice_end = time.monotonic() + quantum
                exited = False
                exit_status = 0

                while time.monotonic() < slice_end:
                    try:
                        wpid, status = os.waitpid(state["pid"], os.WNOHANG)
                    except ChildProcessError:
                        wpid, status = state["pid"], 0
                    if wpid == state["pid"]:
                        exited = True
                        exit_status = status
                        break
                    time.sleep(min(0.01, max(0.0, slice_end - time.monotonic())))

                if not exited:
                    # double-check before stopping
                    try:
                        wpid, status = os.waitpid(state["pid"], os.WNOHANG)
                    except ChildProcessError:
                        wpid, status = state["pid"], 0
                    if wpid == state["pid"]:
                        exited = True
                        exit_status = status

                if exited:
                    job.end_time = time.monotonic()
                    state["reader"].join(timeout=2.0)
                    if os.WIFEXITED(exit_status):
                        job.exit_code = os.WEXITSTATUS(exit_status)
                    elif os.WIFSIGNALED(exit_status):
                        job.exit_code = 128 + os.WTERMSIG(exit_status)
                    else:
                        job.exit_code = 0
                    job.status = "done"
                    job.output = b"".join(state["chunks"]).decode("utf-8", errors="replace")
                    with self._state_lock:
                        self.active_jobs.pop(state["pid"], None)
                    self._release_mem(state["blk"])
                    procs.pop(job.job_id, None)
                    self._persist_job_log(job)
                    finished.append(job)
                else:
                    # quantum expired -> preempt real process group w/ SIGSTOP
                    try:
                        os.killpg(state["pid"], signal.SIGSTOP)
                    except ProcessLookupError:
                        pass
                    ready.append(job)
        finally:
            # safety cleanup in case of interrupt: kill & reap any leftover RR procs
            for jid, st in list(procs.items()):
                try:
                    os.killpg(st["pid"], signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    os.waitpid(st["pid"], 0)
                except ChildProcessError:
                    pass
                with self._state_lock:
                    self.active_jobs.pop(st["pid"], None)
                self._release_mem(st["blk"])

        return finished

    def run_all(self) -> List[ScheduledJob]:
        # dispatches all currently queued jobs using active policy & worker pool
        with self._state_lock:
            policy = self.policy
            workers = self.num_workers

        if self.job_queue.size() == 0:
            return []

        if policy == "rr":
            batch = self.job_queue.drain(policy="fcfs")
            results = self._run_round_robin(batch)
        else:
            # FCFS / Priority: pull directly from locked SharedJobQueue via worker thread(s)
            results = []
            res_lock = threading.Lock()
            worker_count = min(workers, max(1, self.job_queue.size()))

            def _worker_loop() -> None:
                # consumes real jobs from SharedJobQueue until empty
                while True:
                    job = self.job_queue.pop_next(policy=policy, block=False)
                    if job is None:
                        break
                    done_job = self._run_single_job_blocking(job)
                    with res_lock:
                        results.append(done_job)

            if worker_count == 1:
                _worker_loop()
            else:
                threads = [threading.Thread(target=_worker_loop) for _ in range(worker_count)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join()

        with self._state_lock:
            self.completed_jobs.extend(results)

        if self.save_fs_cb is not None:
            self.save_fs_cb()

        return results


def format_schedule_report(jobs: List[ScheduledJob], policy: str, quantum: float, workers: int) -> str:
    # formats real measured wait & turnaround table matching term project slide
    if not jobs:
        return "No jobs queued. Use: submit [-p PRIO] [-m MEM] <command...>"

    mode = f"{policy} (quantum={quantum:.2f}s)" if policy == "rr" else f"{policy} (workers={workers})"
    lines = [
        f"=== Schedule Results [{mode}] ===",
        f"{'ID':<4} {'PID':<7} {'PRIO':<5} {'EXIT':<5} {'WAIT':>8} {'TURNARND':>10} {'QUANTA':>6}  {'CMD / LOG'}",
    ]
    for j in jobs:
        pid_s = str(j.pid) if j.pid is not None else "-"
        lines.append(
            f"{j.job_id:<4} {pid_s:<7} {j.priority:<5} {str(j.exit_code):<5} "
            f"{j.wait_time:>7.2f}s {j.turnaround_time:>9.2f}s {j.quanta_used:>6}  "
            f"{j.cmd_str}  [{j.log_path}]"
        )
    avg_wait = sum(j.wait_time for j in jobs) / len(jobs)
    avg_turn = sum(j.turnaround_time for j in jobs) / len(jobs)
    lines.append(f"Average: wait {avg_wait:.2f}s   turnaround {avg_turn:.2f}s   ({len(jobs)} jobs)")
    return "\n".join(lines)

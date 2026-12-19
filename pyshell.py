#!/usr/bin/env python3

import argparse
import os
import select
import shlex
import signal
import sys
import threading
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from concurrency import SharedJobQueue, run_pipeline
from memory_allocator import MemoryAllocator, format_map, format_stats, read_proc_memory
from scheduler import JobScheduler, format_schedule_report
from toy_file_system import FSError, MAX_FILE_SIZE, ToyFS

DEFAULT_DISK_IMAGE = "pyshell.img"
DEFAULT_POOL_SIZE = 1024
DEFAULT_JOB_MEM = 128
HISTORY_PATH = "/etc/history"
ALIASES_PATH = "/etc/aliases"
LOGS_DIR = "/logs"


@dataclass
class ShellJob:
    job_id: int
    pid: int
    pgid: int
    cmd_str: str
    status: str = "Running"   # Running | Stopped | Done
    in_foreground: bool = False
    mem_name: Optional[str] = None
    mem_size: int = DEFAULT_JOB_MEM
    exit_code: Optional[int] = None


class PyShellOS:
    def __init__(
        self,
        disk_image: str = DEFAULT_DISK_IMAGE,
        pool_size: int = DEFAULT_POOL_SIZE,
        mem_policy: str = "first",
        sched_policy: str = "fcfs",
        quantum: float = 0.5,
        workers: int = 1,
    ) -> None:
        # init all 5 subsystems + self-pipe SIGCHLD reaper & TTY state
        self.disk_image = disk_image
        self.interactive = sys.stdin.isatty()
        self.tty_fd = sys.stdin.fileno() if self.interactive else None
        self.shell_pgid = os.getpgrp()

        # HW6: ToyFS (auto-loads existing disk img or formats fresh w/ /etc and /logs)
        self.fs = ToyFS(disk_image if os.path.exists(disk_image) else None)
        self._init_fs_dirs()

        # HW5: MemoryAllocator (serves real slots for shell, pipeline & scheduled jobs)
        self.mem_allocator = MemoryAllocator(pool_size=pool_size, policy=mem_policy)

        # HW4: Locked shared job queue
        self.job_queue = SharedJobQueue(capacity=64)

        # HW3: Real job scheduler wired to queue, allocator, and ToyFS
        self.scheduler = JobScheduler(
            job_queue=self.job_queue,
            mem_allocator=self.mem_allocator,
            fs=self.fs,
            save_fs_cb=self.save_fs,
            policy=sched_policy,
            quantum=quantum,
            num_workers=workers,
        )

        # HW2: Job table + locks + notification buffer
        self._jobs_lock = threading.Lock()
        self.jobs: Dict[int, ShellJob] = {}
        self._next_job_id = 1
        self._notices: List[str] = []
        self._pipe_log_id = 1

        # Persisted aliases loaded from ToyFS
        self.aliases: Dict[str, str] = {}
        self._load_aliases()

        # Async-signal-safe self-pipe for zero-zombie SIGCHLD reaping w/o signal lock deadlocks
        self._sig_r, self._sig_w = os.pipe()
        os.set_blocking(self._sig_r, False)
        os.set_blocking(self._sig_w, False)
        self._stop_reaper = threading.Event()
        self._reaper_thread = threading.Thread(target=self._reaper_loop, name="sigchld-reaper", daemon=True)
        self._reaper_thread.start()

        self._setup_signals()

    # ==========================================================
    # initialization & ToyFS persistence (HW6)
    # ==========================================================

    def _init_fs_dirs(self) -> None:
        # ensures /etc, /logs, /etc/history, /etc/aliases exist in ToyFS
        for d in ("/etc", LOGS_DIR):
            if not self.fs.exists(d):
                self.fs.mkdir(d)
        if not self.fs.exists(HISTORY_PATH):
            self.fs.write(HISTORY_PATH, b"")
        if not self.fs.exists(ALIASES_PATH):
            self.fs.write(ALIASES_PATH, b"")
        self.save_fs()

    def save_fs(self) -> None:
        # atomically flushes ToyFS to host disk img if dirty
        try:
            self.fs.save(self.disk_image)
        except FSError as e:
            print(f"pysh: warning: fs save failed: {e}", file=sys.stderr)

    def _load_aliases(self) -> None:
        # restores persisted aliases from ToyFS /etc/aliases on startup
        self.aliases.clear()
        try:
            raw = self.fs.read(ALIASES_PATH).decode("utf-8", errors="replace")
        except FSError:
            return
        for line in raw.splitlines():
            line = line.strip()
            if not line or "=" not in line:
                continue
            name, val = line.split("=", 1)
            name = name.strip()
            if name:
                self.aliases[name] = val.strip()

    def _save_aliases(self) -> None:
        # writes current aliases dict into ToyFS /etc/aliases & flushes img
        lines = [f"{k}={v}" for k, v in sorted(self.aliases.items())]
        payload = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
        try:
            self.fs.write(ALIASES_PATH, payload)
            self.save_fs()
        except FSError as e:
            print(f"pysh: failed to persist aliases: {e}")

    def _record_history(self, raw_line: str) -> None:
        # appends cmd to ToyFS /etc/history using O(delta) append (trims if near max)
        entry = (raw_line + "\n").encode("utf-8")
        try:
            st = self.fs.stat(HISTORY_PATH)
            if st["size"] + len(entry) > MAX_FILE_SIZE - 512:
                # keep newer half when approaching 18.9KB file cap
                old_lines = self.fs.read(HISTORY_PATH).decode("utf-8", errors="replace").splitlines()
                kept = "\n".join(old_lines[len(old_lines) // 2:]) + "\n"
                self.fs.write(HISTORY_PATH, kept.encode("utf-8") + entry)
            else:
                self.fs.append(HISTORY_PATH, entry)
            self.save_fs()
        except FSError:
            pass

    def _expand_aliases(self, line: str) -> str:
        # expands leading alias token (once per alias name to avoid cycles)
        stripped = line.strip()
        if not stripped:
            return stripped
        first = stripped.split(None, 1)[0]
        if first in ("alias", "unalias"):
            return stripped

        seen = set()
        current = stripped
        while True:
            parts = current.split(None, 1)
            cmd = parts[0]
            if cmd in self.aliases and cmd not in seen:
                seen.add(cmd)
                rest = parts[1] if len(parts) > 1 else ""
                current = f"{self.aliases[cmd]} {rest}".strip()
            else:
                break
        return current

    # ==========================================================
    # signals & zero-zombie SIGCHLD reaper (HW2)
    # ==========================================================

    def _setup_signals(self) -> None:
        # installs self-pipe SIGCHLD handler & TTY job-control signal ignores
        if self.interactive:
            try:
                os.setpgid(0, 0)
            except OSError:
                pass
            self.shell_pgid = os.getpgrp()
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            signal.signal(signal.SIGTSTP, signal.SIG_IGN)
            signal.signal(signal.SIGTTIN, signal.SIG_IGN)
            signal.signal(signal.SIGTTOU, signal.SIG_IGN)
        signal.signal(signal.SIGCHLD, self._sigchld_handler)

    def _sigchld_handler(self, signum: int, frame) -> None:
        # async-signal-safe wakeup write; acquires NO Python locks
        try:
            os.write(self._sig_w, b"1")
        except OSError:
            pass

    def _reaper_loop(self) -> None:
        # background daemon thread woken by self-pipe to reap finished bg jobs immediately
        while not self._stop_reaper.is_set():
            try:
                ready, _, _ = select.select([self._sig_r], [], [], 0.2)
            except (OSError, ValueError):
                break
            if ready:
                try:
                    while os.read(self._sig_r, 64):
                        pass
                except OSError:
                    pass
                self.reap_background_jobs()

    def reap_background_jobs(self) -> None:
        # non-blocking waitpid on tracked non-fg shell jobs -> 0 zombies, frees mem slots
        to_free: List[str] = []
        with self._jobs_lock:
            finished_ids: List[int] = []
            for jid, job in list(self.jobs.items()):
                if job.in_foreground or job.status == "Done":
                    continue
                try:
                    wpid, status = os.waitpid(job.pid, os.WNOHANG | os.WUNTRACED | os.WCONTINUED)
                except ChildProcessError:
                    job.status = "Done"
                    finished_ids.append(jid)
                    if job.mem_name:
                        to_free.append(job.mem_name)
                    continue
                if wpid != job.pid:
                    continue
                if os.WIFSTOPPED(status):
                    job.status = "Stopped"
                    self._notices.append(f"[{job.job_id}] Stopped  {job.cmd_str}")
                elif os.WIFCONTINUED(status):
                    job.status = "Running"
                elif os.WIFEXITED(status):
                    job.status = "Done"
                    job.exit_code = os.WEXITSTATUS(status)
                    self._notices.append(f"[{job.job_id}] Done (exit {job.exit_code})  {job.cmd_str}")
                    finished_ids.append(jid)
                    if job.mem_name:
                        to_free.append(job.mem_name)
                elif os.WIFSIGNALED(status):
                    job.status = "Done"
                    sig = os.WTERMSIG(status)
                    job.exit_code = 128 + sig
                    self._notices.append(f"[{job.job_id}] Killed (sig {sig})  {job.cmd_str}")
                    finished_ids.append(jid)
                    if job.mem_name:
                        to_free.append(job.mem_name)
            for jid in finished_ids:
                self.jobs.pop(jid, None)

        for mem_name in to_free:
            self.mem_allocator.free(mem_name)

    def _flush_notices(self) -> None:
        # prints queued background job completion notices cleanly
        with self._jobs_lock:
            notes = list(self._notices)
            self._notices.clear()
        for n in notes:
            print(n)

    def _give_terminal(self, pgid: int) -> None:
        # transfers foreground TTY control when running interactively
        if self.interactive and self.tty_fd is not None:
            try:
                os.tcsetpgrp(self.tty_fd, pgid)
            except OSError:
                pass

    def _wait_foreground_job(self, job: ShellJob) -> None:
        # waits for fg process to exit or stop (Ctrl+Z), restoring TTY & freeing mem on exit
        self._give_terminal(job.pgid)
        try:
            while True:
                try:
                    _, status = os.waitpid(job.pid, os.WUNTRACED)
                    break
                except InterruptedError:
                    continue
                except ChildProcessError:
                    status = 0
                    break
        finally:
            self._give_terminal(self.shell_pgid)

        free_mem_name: Optional[str] = None
        with self._jobs_lock:
            if os.WIFSTOPPED(status):
                job.status = "Stopped"
                job.in_foreground = False
                print(f"\n[{job.job_id}] Stopped  {job.cmd_str}")
            else:
                job.status = "Done"
                job.in_foreground = False
                if os.WIFEXITED(status):
                    job.exit_code = os.WEXITSTATUS(status)
                elif os.WIFSIGNALED(status):
                    job.exit_code = 128 + os.WTERMSIG(status)
                self.jobs.pop(job.job_id, None)
                free_mem_name = job.mem_name

        if free_mem_name:
            self.mem_allocator.free(free_mem_name)

    def _launch_external(self, argv: List[str], background: bool) -> None:
        # forks/execs external cmd, allocates HW5 mem slot, tracks job for fg/bg/jobs
        with self._jobs_lock:
            jid = self._next_job_id
            self._next_job_id += 1

        mem_name = f"job_{jid}"
        ok, _, mem_msg = self.mem_allocator.alloc(mem_name, DEFAULT_JOB_MEM)
        if not ok:
            print(f"pysh: cannot launch '{argv[0]}': {mem_msg}")
            return

        pid = os.fork()
        if pid == 0:
            try:
                signal.signal(signal.SIGINT, signal.SIG_DFL)
                signal.signal(signal.SIGTSTP, signal.SIG_DFL)
                signal.signal(signal.SIGTTIN, signal.SIG_DFL)
                signal.signal(signal.SIGTTOU, signal.SIG_DFL)
                signal.signal(signal.SIGCHLD, signal.SIG_DFL)
                try:
                    os.setpgid(0, 0)
                except OSError:
                    pass
                os.execvp(argv[0], argv)
            except OSError as e:
                os.write(2, f"pysh: {argv[0]}: {e.strerror or e}\n".encode("utf-8", errors="replace"))
            os._exit(127)

        # parent: guarantee child process group is set before proceeding
        try:
            os.setpgid(pid, pid)
        except OSError:
            pass

        cmd_str = " ".join(argv)
        job = ShellJob(
            job_id=jid,
            pid=pid,
            pgid=pid,
            cmd_str=cmd_str,
            status="Running",
            in_foreground=not background,
            mem_name=mem_name,
            mem_size=DEFAULT_JOB_MEM,
        )
        with self._jobs_lock:
            self.jobs[jid] = job

        if background:
            print(f"[{jid}] {pid} {cmd_str}")
        else:
            self._wait_foreground_job(job)

    # ==========================================================
    # pipeline execution (HW4 + HW5 + HW6)
    # ==========================================================

    def _run_pipeline_line(self, line: str) -> None:
        # parses "cmd1 | cmd2 [| ...]" & runs via HW4 BoundedBuffer + logs to ToyFS
        raw_stages = [s.strip() for s in line.split("|")]
        if any(not s for s in raw_stages):
            print("pysh: syntax error near '|'")
            return
        try:
            stages_argv = [shlex.split(s) for s in raw_stages]
        except ValueError as e:
            print(f"pysh: parse error: {e}")
            return

        res = run_pipeline(
            stages_argv,
            mem_allocator=self.mem_allocator,
            mem_per_stage=64,
            buffer_capacity=8,
            chunk_size=1024,
            capture_final=True,
        )
        if res["output"]:
            print(res["output"], end="" if res["output"].endswith("\n") else "\n")

        # persist pipeline log & buffer metrics to ToyFS
        pid_tag = self._pipe_log_id
        self._pipe_log_id += 1
        bstats = res["buffer_stats"][0]
        log_path = f"{LOGS_DIR}/pipe_{pid_tag}.log"
        summary = (
            f"pipeline: {line}\n"
            f"pids: {res['pids']}  exit_codes: {res['exit_codes']}\n"
            f"buffer: chunks={bstats['produced']} bytes={bstats['bytes_transferred']} "
            f"full_waits={bstats['full_waits']} empty_waits={bstats['empty_waits']}\n"
            f"--- output ---\n{res['output'][:2000]}"
        )
        try:
            self.fs.write(log_path, summary.encode("utf-8", errors="replace"))
            self.save_fs()
        except FSError:
            log_path = "(fs full)"

        print(
            f"[pipeline] exit={res['exit_codes']}  "
            f"chunks={bstats['produced']}  bytes={bstats['bytes_transferred']}  "
            f"waits(full={bstats['full_waits']}, empty={bstats['empty_waits']})  log={log_path}"
        )

    # ==========================================================
    # built-in commands across all 5 subsystems
    # ==========================================================

    def _cmd_jobs(self) -> None:
        # prints active bg/stopped shell jobs after reaping
        self.reap_background_jobs()
        with self._jobs_lock:
            items = sorted(self.jobs.values(), key=lambda j: j.job_id)
        if not items:
            print("No active shell jobs.")
            return
        for j in items:
            print(f"[{j.job_id}] {j.pid:<7} {j.status:<9} {j.cmd_str}")

    def _cmd_fg(self, args: List[str]) -> None:
        # brings bg/stopped job to foreground w/ SIGCONT
        self.reap_background_jobs()
        with self._jobs_lock:
            if not self.jobs:
                print("fg: no current job")
                return
            jid = int(args[0].lstrip("%")) if args else max(self.jobs.keys())
            job = self.jobs.get(jid)
            if job is None:
                print(f"fg: job {jid} not found")
                return
            job.in_foreground = True
            job.status = "Running"
        print(job.cmd_str)
        try:
            os.killpg(job.pgid, signal.SIGCONT)
        except ProcessLookupError:
            pass
        self._wait_foreground_job(job)

    def _cmd_bg(self, args: List[str]) -> None:
        # resumes stopped job in background w/ SIGCONT
        self.reap_background_jobs()
        with self._jobs_lock:
            if not self.jobs:
                print("bg: no current job")
                return
            if args:
                jid = int(args[0].lstrip("%"))
                job = self.jobs.get(jid)
            else:
                stopped = [j for j in self.jobs.values() if j.status == "Stopped"]
                job = stopped[-1] if stopped else None
            if job is None:
                print("bg: no matching stopped job")
                return
            job.status = "Running"
            job.in_foreground = False
        try:
            os.killpg(job.pgid, signal.SIGCONT)
        except ProcessLookupError:
            print(f"bg: process {job.pid} no longer exists")
            return
        print(f"[{job.job_id}] {job.pid} {job.cmd_str} &")

    def _cmd_kill(self, args: List[str]) -> None:
        # sends signal (default SIGTERM) to %job_id, job_id, or raw PID
        if not args:
            print("Usage: kill [-SIG] <job_id | %job_id | pid>")
            return
        sig = signal.SIGTERM
        idx = 0
        if args[0].startswith("-"):
            sig_token = args[0][1:].upper()
            if sig_token.isdigit():
                sig = int(sig_token)
            else:
                if not sig_token.startswith("SIG"):
                    sig_token = "SIG" + sig_token
                if not hasattr(signal, sig_token):
                    print(f"kill: unknown signal '{args[0]}'")
                    return
                sig = getattr(signal, sig_token)
            idx = 1

        if idx >= len(args):
            print("Usage: kill [-SIG] <job_id | %job_id | pid>")
            return

        target = args[idx]
        is_job_ref = target.startswith("%")
        try:
            num = int(target.lstrip("%"))
        except ValueError:
            print(f"kill: invalid target '{target}'")
            return

        with self._jobs_lock:
            job = self.jobs.get(num)

        try:
            if job is not None and (is_job_ref or num < 1000):
                os.killpg(job.pgid, sig)
                print(f"sent signal {int(sig)} to job [{job.job_id}] (pgid {job.pgid})")
            else:
                os.kill(num, sig)
                print(f"sent signal {int(sig)} to pid {num}")
        except ProcessLookupError:
            print(f"kill: target {target} not found")
        except PermissionError:
            print(f"kill: permission denied for {target}")

    def _cmd_submit(self, args: List[str]) -> None:
        # queues real cmd into SharedJobQueue: submit [-p PRIO] [-m MEM] <cmd...>
        if not args:
            print("Usage: submit [-p PRIO] [-m MEM] <command ...>")
            return
        prio = 0
        mem_size = DEFAULT_JOB_MEM
        cmd_tokens: List[str] = []
        i = 0
        while i < len(args):
            tok = args[i]
            if tok in ("-p", "--prio") and i + 1 < len(args):
                prio = int(args[i + 1])
                i += 2
            elif tok in ("-m", "--mem") and i + 1 < len(args):
                mem_size = int(args[i + 1])
                i += 2
            elif tok.startswith("prio="):
                prio = int(tok.split("=", 1)[1])
                i += 1
            elif tok.startswith("mem="):
                mem_size = int(tok.split("=", 1)[1])
                i += 1
            elif not cmd_tokens and i == 0 and tok.lstrip("-").isdigit() and len(args) > 1:
                prio = int(tok)
                i += 1
            else:
                cmd_tokens.append(tok)
                i += 1

        if not cmd_tokens:
            print("Usage: submit [-p PRIO] [-m MEM] <command ...>")
            return
        job = self.scheduler.submit(cmd_tokens, priority=prio, mem_size=mem_size)
        print(f"queued job #{job.job_id}: '{job.cmd_str}' (priority={job.priority}, mem={job.mem_size}B)")

    def _cmd_queue(self) -> None:
        # displays pending jobs in locked SharedJobQueue
        snap = self.job_queue.snapshot()
        if not snap:
            print(f"Job queue empty (policy={self.scheduler.policy}, workers={self.scheduler.num_workers}).")
            return
        print(f"Queued jobs ({len(snap)}) [policy={self.scheduler.policy}]:")
        for j in snap:
            print(f"  #{j.job_id:<3} prio={j.priority:<3} mem={j.mem_size}B  {j.cmd_str}")

    def _cmd_memstat(self) -> None:
        # reads real /proc/<pid>/status for shell + live jobs & prints HW5 allocator stats
        self.reap_background_jobs()
        print("=== Process Memory (/proc/<pid>/status) ===")
        self_info = read_proc_memory("self")
        if self_info:
            rss_mb = self_info.get("VmRSS", 0) / 1024.0
            vsz_mb = self_info.get("VmSize", 0) / 1024.0
            print(f"{'shell':<6} {os.getpid():<7} RSS {rss_mb:>6.2f} MB   VSZ {vsz_mb:>7.2f} MB   pysh")
        else:
            print(f"{'shell':<6} {os.getpid():<7} (/proc unavailable on this OS)")

        with self._jobs_lock:
            shell_jobs = sorted(self.jobs.values(), key=lambda j: j.job_id)
        for j in shell_jobs:
            info = read_proc_memory(j.pid)
            if info:
                rss_mb = info.get("VmRSS", 0) / 1024.0
                vsz_mb = info.get("VmSize", 0) / 1024.0
                print(
                    f"{j.job_id:<6} {j.pid:<7} RSS {rss_mb:>6.2f} MB   VSZ {vsz_mb:>7.2f} MB   "
                    f"{j.cmd_str} [alloc {j.mem_name}:{j.mem_size}B]"
                )

        for sj in self.scheduler.get_active_jobs():
            if sj.pid is None:
                continue
            info = read_proc_memory(sj.pid)
            if info:
                rss_mb = info.get("VmRSS", 0) / 1024.0
                vsz_mb = info.get("VmSize", 0) / 1024.0
                print(
                    f"S{sj.job_id:<5} {sj.pid:<7} RSS {rss_mb:>6.2f} MB   VSZ {vsz_mb:>7.2f} MB   "
                    f"{sj.cmd_str} [alloc sjob_{sj.job_id}:{sj.mem_size}B]"
                )

        print("\n=== Toy Heap Allocator (HW5) ===")
        print(format_stats(self.mem_allocator.stats()))

    def _cmd_fsstat(self) -> None:
        # prints ToyFS usage stats matching term project slide
        s = self.fs.fsstat()
        print(
            f"files {s['files']}  dirs {s['dirs']}  "
            f"used {s['blocks_used']}/{s['blocks_total']}  free {s['blocks_free']}  "
            f"inodes {s['inodes_used']}/{s['inodes_total']}  image={self.disk_image}"
        )

    def _cmd_alias(self, raw_rest: str) -> None:
        # lists or creates persisted aliases in ToyFS /etc/aliases
        if not raw_rest:
            if not self.aliases:
                print("No aliases defined.")
            else:
                for k, v in sorted(self.aliases.items()):
                    print(f"alias {k}='{v}'")
            return
        if "=" not in raw_rest:
            val = self.aliases.get(raw_rest.strip())
            print(f"alias {raw_rest.strip()}='{val}'" if val else f"alias: {raw_rest.strip()}: not found")
            return
        name, val = raw_rest.split("=", 1)
        name = name.strip()
        val = val.strip().strip("'\"")
        if not name or not val:
            print("Usage: alias name=command")
            return
        self.aliases[name] = val
        self._save_aliases()
        print(f"alias saved: {name}='{val}'")

    def _cmd_unalias(self, args: List[str]) -> None:
        # removes alias & persists update to ToyFS
        if not args:
            print("Usage: unalias <name>")
            return
        name = args[0]
        if name in self.aliases:
            self.aliases.pop(name)
            self._save_aliases()
            print(f"removed alias '{name}'")
        else:
            print(f"unalias: '{name}' not found")

    def _cmd_history(self) -> None:
        # prints persisted command history directly from ToyFS /etc/history
        try:
            text = self.fs.read(HISTORY_PATH).decode("utf-8", errors="replace")
        except FSError as e:
            print(f"history error: {e}")
            return
        for idx, entry in enumerate(text.splitlines(), 1):
            print(f"{idx:>4}  {entry}")

    def _cmd_joblog(self, args: List[str]) -> None:
        # lists /logs in ToyFS or prints specific job log
        try:
            if not args:
                entries = sorted(self.fs.ls(LOGS_DIR))
                if not entries:
                    print("No job logs recorded yet.")
                    return
                for name, sz in entries:
                    print(f"{name:<20} {sz}B")
                return
            target = args[0]
            if target.isdigit():
                path = f"{LOGS_DIR}/job_{target}.log"
            elif target.startswith("/"):
                path = target
            else:
                path = f"{LOGS_DIR}/{target}"
            print(self.fs.read(path).decode("utf-8", errors="replace"), end="")
        except FSError as e:
            print(f"joblog: {e}")

    def _print_help(self) -> None:
        # prints concise command reference grouped by subsystem
        print(
            "PyShell OS Commands:\n"
            "  [Shell / HW2]      <cmd> [&], jobs, fg [id], bg [id], kill [-SIG] <id|pid>, cd [dir], pwd, exit\n"
            "  [Sched / HW3]      submit [-p PRIO] [-m MEM] <cmd>, queue, policy <fcfs|priority|rr>,\n"
            "                     quantum <sec>, workers <N>, schedule, joblog [id]\n"
            "  [Concur / HW4]     <cmd1> | <cmd2> [| ...]   (real OS pipeline via BoundedBuffer)\n"
            "  [Memory / HW5]     memstat, memmap, mempolicy <first|best|worst>, alloc <name> <B>, free <name>\n"
            "  [ToyFS / HW6]      fsstat, fsls [path], fscat <path>, fswrite <path> <text>,\n"
            "                     fsmkdir <path>, fsrm <path>, fsck, history, alias [k=v], unalias <k>"
        )

    # ==========================================================
    # main command dispatch & REPL
    # ==========================================================

    def execute_line(self, raw_line: str) -> bool:
        # parses, logs to ToyFS history, expands aliases, and dispatches 1 command line
        self.reap_background_jobs()
        self._flush_notices()

        line = raw_line.strip()
        if not line or line.startswith("#"):
            return True

        self._record_history(line)
        expanded = self._expand_aliases(line)

        # check for real OS pipeline (outside quotes)
        if "|" in expanded and not expanded.startswith(("alias ", "fswrite ", "submit ")):
            self._run_pipeline_line(expanded)
            return True

        # handle alias raw syntax before shlex strips quotes awkwardly
        if expanded == "alias" or expanded.startswith("alias "):
            self._cmd_alias(expanded[5:].strip())
            return True

        # handle fswrite raw text easily
        if expanded.startswith("fswrite "):
            parts = expanded.split(None, 2)
            if len(parts) < 3:
                print("Usage: fswrite /path text")
            else:
                try:
                    self.fs.write(parts[1], parts[2].encode("utf-8"))
                    self.save_fs()
                    print(f"wrote {len(parts[2])}B to {parts[1]}")
                except FSError as e:
                    print(f"fswrite: {e}")
            return True

        try:
            tokens = shlex.split(expanded)
        except ValueError as e:
            print(f"pysh: parse error: {e}")
            return True
        if not tokens:
            return True

        background = False
        if tokens[-1] == "&":
            background = True
            tokens = tokens[:-1]
            if not tokens:
                return True

        cmd, args = tokens[0], tokens[1:]

        try:
            if cmd in ("exit", "quit"):
                return False
            elif cmd == "help":
                self._print_help()
            elif cmd == "cd":
                target = os.path.expanduser(args[0]) if args else os.path.expanduser("~")
                os.chdir(target)
            elif cmd == "pwd":
                print(os.getcwd())
            elif cmd == "jobs":
                self._cmd_jobs()
            elif cmd == "fg":
                self._cmd_fg(args)
            elif cmd == "bg":
                self._cmd_bg(args)
            elif cmd == "kill":
                self._cmd_kill(args)
            elif cmd == "submit":
                self._cmd_submit(args)
            elif cmd == "queue":
                self._cmd_queue()
            elif cmd == "policy":
                if len(args) != 1:
                    print(f"Current scheduler policy: {self.scheduler.policy} (options: fcfs, priority, rr)")
                else:
                    _, msg = self.scheduler.set_policy(args[0])
                    print(msg)
            elif cmd == "quantum":
                if len(args) != 1:
                    print(f"Current RR quantum: {self.scheduler.quantum:.2f}s")
                else:
                    _, msg = self.scheduler.set_quantum(float(args[0]))
                    print(msg)
            elif cmd == "workers":
                if len(args) != 1:
                    print(f"Current worker threads: {self.scheduler.num_workers}")
                else:
                    _, msg = self.scheduler.set_workers(int(args[0]))
                    print(msg)
            elif cmd in ("schedule", "runq"):
                done = self.scheduler.run_all()
                print(format_schedule_report(done, self.scheduler.policy, self.scheduler.quantum, self.scheduler.num_workers))
            elif cmd == "joblog":
                self._cmd_joblog(args)
            elif cmd == "memstat":
                self._cmd_memstat()
            elif cmd == "memmap":
                print(format_map(self.mem_allocator.get_map()))
            elif cmd == "mempolicy":
                if len(args) != 1:
                    print(f"Current memory policy: {self.mem_allocator.policy}-fit")
                else:
                    _, msg = self.mem_allocator.set_policy(args[0])
                    print(msg)
            elif cmd == "alloc":
                if len(args) != 2:
                    print("Usage: alloc <name> <size>")
                else:
                    _, _, msg = self.mem_allocator.alloc(args[0], int(args[1]))
                    print(msg)
            elif cmd == "free":
                if len(args) != 1:
                    print("Usage: free <name>")
                else:
                    _, _, msg = self.mem_allocator.free(args[0])
                    print(msg)
            elif cmd == "fsstat":
                self._cmd_fsstat()
            elif cmd == "fsls":
                path = args[0] if args else "/"
                for name, sz in self.fs.ls(path):
                    print(f"{name:<20} {sz}")
            elif cmd == "fscat":
                if not args:
                    print("Usage: fscat /path")
                else:
                    print(self.fs.read(args[0]).decode("utf-8", errors="replace"), end="")
                    if not self.fs.read(args[0]).endswith(b"\n"):
                        print()
            elif cmd == "fsmkdir":
                if not args:
                    print("Usage: fsmkdir /path")
                else:
                    self.fs.mkdir(args[0])
                    self.save_fs()
            elif cmd == "fsrm":
                if not args:
                    print("Usage: fsrm /path")
                else:
                    self.fs.rm(args[0])
                    self.save_fs()
            elif cmd == "fsck":
                errs = self.fs.check_consistency()
                print("ok: ToyFS consistent (0 errors)" if not errs else "\n".join(errs))
            elif cmd == "history":
                self._cmd_history()
            elif cmd == "unalias":
                self._cmd_unalias(args)
            else:
                self._launch_external(tokens, background=background)
        except (ValueError, OSError, FSError) as e:
            print(f"pysh: {cmd}: {e}")

        return True

    def shutdown(self) -> None:
        # cleanly terminates reaper, flushes ToyFS, and avoids leaving zombies
        self.reap_background_jobs()
        self.save_fs()
        self._stop_reaper.set()
        try:
            os.write(self._sig_w, b"q")
        except OSError:
            pass
        self._reaper_thread.join(timeout=1.0)
        for fd in (self._sig_r, self._sig_w):
            try:
                os.close(fd)
            except OSError:
                pass

    def run(self) -> None:
        # interactive / piped pysh> main loop
        if self.interactive:
            print("PyShell OS (CISC 3320) — type 'help' for commands, 'exit' to quit.")
        try:
            while True:
                self.reap_background_jobs()
                self._flush_notices()
                try:
                    if self.interactive:
                        line = input("pysh> ")
                    else:
                        line = sys.stdin.readline()
                        if line == "":
                            break
                except EOFError:
                    if self.interactive:
                        print()
                    break
                except KeyboardInterrupt:
                    if self.interactive:
                        print()
                    continue

                if not self.execute_line(line):
                    break
        finally:
            self.shutdown()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    # parses startup flags for disk img, mem pool, policy, quantum, workers
    p = argparse.ArgumentParser(description="PyShell OS - CISC 3320 Term Project")
    p.add_argument("--disk", default=DEFAULT_DISK_IMAGE, help="ToyFS disk image path (default: pyshell.img)")
    p.add_argument("--pool", type=int, default=DEFAULT_POOL_SIZE, help="MemoryAllocator pool bytes (default: 1024)")
    p.add_argument("--mem-policy", default="first", choices=("first", "best", "worst"))
    p.add_argument("--sched-policy", default="fcfs", choices=("fcfs", "priority", "rr"))
    p.add_argument("--quantum", type=float, default=0.5, help="Round Robin time slice in seconds")
    p.add_argument("--workers", type=int, default=1, help="Concurrent scheduler worker threads")
    return p.parse_args(argv)


def main() -> None:
    args = parse_args()
    shell = PyShellOS(
        disk_image=args.disk,
        pool_size=args.pool,
        mem_policy=args.mem_policy,
        sched_policy=args.sched_policy,
        quantum=args.quantum,
        workers=args.workers,
    )
    shell.run()


if __name__ == "__main__":
    main()

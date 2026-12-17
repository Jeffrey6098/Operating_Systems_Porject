#!/usr/bin/env python3
"""
PyShell OS - Partial Working Build (Batch 2 WIP)
Most subsystems integrated (HW2-HW6), with known WIP issues to polish next:
- Background reaping only happens lazily on prompt (no async SIGCHLD self-pipe daemon yet)
- Alias expansion doesn't guard against recursive alias loops
- Missing joblog, fsck, workers commands
"""

import os
import shlex
import signal
import sys
import threading
from dataclasses import dataclass
from typing import Dict, List, Optional

from concurrency import SharedJobQueue, run_pipeline
from memory_allocator import MemoryAllocator, format_map, format_stats, read_proc_memory
from scheduler import JobScheduler, format_schedule_report
from toy_file_system import FSError, ToyFS

HISTORY_PATH = "/etc/history"
ALIASES_PATH = "/etc/aliases"


@dataclass
class ShellJob:
    job_id: int
    pid: int
    pgid: int
    cmd_str: str
    status: str = "Running"
    mem_name: Optional[str] = None


class PyShellOS:
    def __init__(self, disk_image: str = "pyshell.img") -> None:
        self.disk_image = disk_image
        self.fs = ToyFS(disk_image if os.path.exists(disk_image) else None)
        for d in ("/etc", "/logs"):
            if not self.fs.exists(d):
                self.fs.mkdir(d)
        for f in (HISTORY_PATH, ALIASES_PATH):
            if not self.fs.exists(f):
                self.fs.write(f, b"")

        self.mem_allocator = MemoryAllocator(pool_size=1024, policy="first")
        self.job_queue = SharedJobQueue()
        self.scheduler = JobScheduler(self.job_queue, self.mem_allocator, self.fs, save_fs_cb=self.save_fs)

        self._jobs_lock = threading.Lock()
        self.jobs: Dict[int, ShellJob] = {}
        self._next_job_id = 1
        self.aliases: Dict[str, str] = {}
        self._load_aliases()

        if sys.stdin.isatty():
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            signal.signal(signal.SIGTSTP, signal.SIG_IGN)

    def save_fs(self) -> None:
        try:
            self.fs.save(self.disk_image)
        except FSError:
            pass

    def _load_aliases(self) -> None:
        # restores aliases from ToyFS /etc/aliases
        try:
            raw = self.fs.read(ALIASES_PATH).decode("utf-8", errors="replace")
            for ln in raw.splitlines():
                if "=" in ln:
                    k, v = ln.split("=", 1)
                    self.aliases[k.strip()] = v.strip()
        except FSError:
            pass

    def _save_aliases(self) -> None:
        payload = "\n".join(f"{k}={v}" for k, v in sorted(self.aliases.items())) + "\n"
        self.fs.write(ALIASES_PATH, payload.encode("utf-8"))
        self.save_fs()

    def _reap_lazy(self) -> None:
        # WIP: only reaps when user hits enter/runs command -> zombies sit while shell is idle
        with self._jobs_lock:
            for jid, job in list(self.jobs.items()):
                try:
                    wpid, st = os.waitpid(job.pid, os.WNOHANG)
                except ChildProcessError:
                    wpid = job.pid
                if wpid == job.pid:
                    print(f"[{jid}] Done  {job.cmd_str}")
                    self.jobs.pop(jid, None)
                    if job.mem_name:
                        self.mem_allocator.free(job.mem_name)

    def _launch_external(self, argv: List[str], bg: bool) -> None:
        jid = self._next_job_id
        self._next_job_id += 1
        mem_name = f"job_{jid}"
        ok, _, msg = self.mem_allocator.alloc(mem_name, 128)
        if not ok:
            print(f"pysh: {msg}")
            return

        pid = os.fork()
        if pid == 0:
            try:
                signal.signal(signal.SIGINT, signal.SIG_DFL)
                signal.signal(signal.SIGTSTP, signal.SIG_DFL)
                os.setpgid(0, 0)
                os.execvp(argv[0], argv)
            except OSError as e:
                print(f"pysh: {argv[0]}: {e}", file=sys.stderr)
            os._exit(127)

        job = ShellJob(jid, pid, pid, " ".join(argv), "Running", mem_name)
        self.jobs[jid] = job
        if bg:
            print(f"[{jid}] {pid} {job.cmd_str}")
        else:
            _, st = os.waitpid(pid, os.WUNTRACED)
            if os.WIFSTOPPED(st):
                job.status = "Stopped"
                print(f"\n[{jid}] Stopped  {job.cmd_str}")
            else:
                self.jobs.pop(jid, None)
                self.mem_allocator.free(mem_name)

    def execute_line(self, raw_line: str) -> bool:
        self._reap_lazy()
        line = raw_line.strip()
        if not line:
            return True

        try:
            self.fs.append(HISTORY_PATH, line + "\n")
            self.save_fs()
        except FSError:
            pass

        # basic single-pass alias expand (TODO: guard cycles / skip alias builtin)
        first = line.split(None, 1)[0]
        if first in self.aliases and first != "alias":
            rest = line.split(None, 1)[1] if " " in line else ""
            line = f"{self.aliases[first]} {rest}".strip()

        if "|" in line and not line.startswith("alias "):
            stages = [shlex.split(s.strip()) for s in line.split("|")]
            res = run_pipeline(stages)
            print(res["output"], end="")
            return True

        if line.startswith("alias"):
            rest = line[5:].strip()
            if "=" in rest:
                k, v = rest.split("=", 1)
                self.aliases[k.strip()] = v.strip().strip("'\"")
                self._save_aliases()
                print(f"alias saved: {k.strip()}='{self.aliases[k.strip()]}'")
            else:
                for k, v in self.aliases.items():
                    print(f"alias {k}='{v}'")
            return True

        tokens = shlex.split(line)
        bg = tokens[-1] == "&"
        if bg:
            tokens = tokens[:-1]
        cmd, args = tokens[0], tokens[1:]

        if cmd in ("exit", "quit"):
            return False
        elif cmd == "cd":
            os.chdir(args[0] if args else os.path.expanduser("~"))
        elif cmd == "pwd":
            print(os.getcwd())
        elif cmd == "jobs":
            for j in self.jobs.values():
                print(f"[{j.job_id}] {j.pid:<7} {j.status:<9} {j.cmd_str}")
        elif cmd == "fg":
            jid = int(args[0].lstrip("%")) if args else max(self.jobs)
            job = self.jobs[jid]
            os.killpg(job.pgid, signal.SIGCONT)
            os.waitpid(job.pid, 0)
            self.jobs.pop(jid, None)
            if job.mem_name:
                self.mem_allocator.free(job.mem_name)
        elif cmd == "bg":
            jid = int(args[0].lstrip("%")) if args else max(self.jobs)
            job = self.jobs[jid]
            job.status = "Running"
            os.killpg(job.pgid, signal.SIGCONT)
        elif cmd == "kill" and args:
            sig = signal.SIGTERM
            idx = 0
            if args[0].startswith("-"):
                sig = int(args[0][1:]) if args[0][1:].isdigit() else signal.SIGTERM
                idx = 1
            num = int(args[idx].lstrip("%"))
            if num in self.jobs:
                os.killpg(self.jobs[num].pgid, sig)
            else:
                os.kill(num, sig)
        elif cmd == "submit" and args:
            prio = 0
            if args[0] == "-p" and len(args) > 2:
                prio = int(args[1])
                args = args[2:]
            j = self.scheduler.submit(args, priority=prio)
            print(f"queued #{j.job_id}: {j.cmd_str} (prio={prio})")
        elif cmd == "queue":
            for j in self.job_queue.snapshot():
                print(f"#{j.job_id} prio={j.priority} {j.cmd_str}")
        elif cmd == "policy" and args:
            _, msg = self.scheduler.set_policy(args[0])
            print(msg)
        elif cmd == "quantum" and args:
            _, msg = self.scheduler.set_quantum(float(args[0]))
            print(msg)
        elif cmd == "schedule":
            done = self.scheduler.run_all()
            print(format_schedule_report(done, self.scheduler.policy))
        elif cmd == "memstat":
            info = read_proc_memory("self")
            if info:
                print(f"shell  {os.getpid()}  RSS {info['VmRSS']/1024:.2f} MB  VSZ {info['VmSize']/1024:.2f} MB")
            for j in self.jobs.values():
                ji = read_proc_memory(j.pid)
                if ji:
                    print(f"{j.job_id:<6} {j.pid}  RSS {ji['VmRSS']/1024:.2f} MB  VSZ {ji['VmSize']/1024:.2f} MB  {j.cmd_str}")
            print(format_stats(self.mem_allocator.stats()))
        elif cmd == "memmap":
            print(format_map(self.mem_allocator.get_map()))
        elif cmd == "fsstat":
            s = self.fs.fsstat()
            print(f"files {s['files']}  dirs {s['dirs']}  used {s['blocks_used']}/{s['blocks_total']}  free {s['blocks_free']}")
        elif cmd == "history":
            print(self.fs.read(HISTORY_PATH).decode("utf-8", errors="replace"), end="")
        else:
            self._launch_external(tokens, bg)
        return True

    def run(self) -> None:
        while True:
            try:
                line = input("pysh> ") if sys.stdin.isatty() else sys.stdin.readline()
                if not sys.stdin.isatty() and line == "":
                    break
            except (EOFError, KeyboardInterrupt):
                break
            if not self.execute_line(line):
                break
        self.save_fs()


if __name__ == "__main__":
    PyShellOS().run()

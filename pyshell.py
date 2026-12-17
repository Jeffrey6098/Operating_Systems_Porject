

import os
import shlex
import sys
from typing import Dict, List

from concurrency import SharedJobQueue
from memory_allocator import MemoryAllocator, read_proc_memory
from scheduler import JobScheduler
from toy_file_system import ToyFS


class PyShellOS:
    def __init__(self, disk_image: str = "pyshell.img") -> None:
        # wire initial subsystem skeletons
        self.disk_image = disk_image
        self.fs = ToyFS(disk_image if os.path.exists(disk_image) else None)
        self.mem_allocator = MemoryAllocator(pool_size=1024, policy="first")
        self.job_queue = SharedJobQueue()
        self.scheduler = JobScheduler(self.job_queue)
        self.jobs: Dict[int, tuple] = {}  # job_id -> (pid, cmd)
        self._next_job_id = 1

    def _launch_external(self, argv: List[str], background: bool) -> None:
        # basic fork/execvp launcher (TODO: signals, process groups, mem alloc)
        pid = os.fork()
        if pid == 0:
            try:
                os.execvp(argv[0], argv)
            except OSError as e:
                print(f"pysh: {argv[0]}: {e}", file=sys.stderr)
            os._exit(127)
        if background:
            jid = self._next_job_id
            self._next_job_id += 1
            self.jobs[jid] = (pid, " ".join(argv))
            print(f"[{jid}] {pid} {' '.join(argv)}")
        else:
            os.waitpid(pid, 0)

    def execute_line(self, line: str) -> bool:
        # basic built-in dispatch + external fork/exec
        line = line.strip()
        if not line:
            return True
        tokens = shlex.split(line)
        bg = False
        if tokens[-1] == "&":
            bg = True
            tokens = tokens[:-1]
        cmd, args = tokens[0], tokens[1:]

        if cmd in ("exit", "quit"):
            return False
        elif cmd == "cd":
            os.chdir(args[0] if args else os.path.expanduser("~"))
        elif cmd == "pwd":
            print(os.getcwd())
        elif cmd == "jobs":
            for jid, (pid, cstr) in self.jobs.items():
                print(f"[{jid}] {pid} {cstr}")
        elif cmd == "submit":
            j = self.scheduler.submit(args)
            print(f"queued #{j.job_id}: {j.cmd_str}")
        elif cmd == "schedule":
            self.scheduler.run_all()
        elif cmd == "memstat":
            print("shell /proc:", read_proc_memory("self"))
            print("allocator:", self.mem_allocator.stats())
        elif cmd == "fsstat":
            print(self.fs.fsstat())
        else:
            self._launch_external(tokens, bg)
        return True

    def run(self) -> None:
        # basic REPL loop
        print("PyShell OS (WIP skeleton)")
        while True:
            try:
                line = input("pysh> ")
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not self.execute_line(line):
                break


if __name__ == "__main__":
    PyShellOS().run()

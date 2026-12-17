

import time
from dataclasses import dataclass, field
from typing import List, Optional

from concurrency import SharedJobQueue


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


class JobScheduler:
    def __init__(self, job_queue: SharedJobQueue, policy: str = "fcfs") -> None:
        # init queue ref & policy (TODO: hook up MemoryAllocator + ToyFS logs)
        self.job_queue = job_queue
        self.policy = policy
        self.quantum = 0.5
        self._next_id = 1

    def set_policy(self, policy: str):
        self.policy = policy.lower()
        return True, f"scheduler policy: {self.policy}"

    def submit(self, argv: List[str], priority: int = 0) -> ScheduledJob:
        # queues job into SharedJobQueue
        jid = self._next_id
        self._next_id += 1
        job = ScheduledJob(job_id=jid, seq=jid, argv=argv, cmd_str=" ".join(argv), priority=priority)
        self.job_queue.push(job)
        return job

    def run_all(self) -> List[ScheduledJob]:
        # TODO: implement real fork/execvp dispatch for FCFS, Priority, and SIGSTOP/SIGCONT RR
        print("TODO: schedule dispatch not implemented yet")
        return []

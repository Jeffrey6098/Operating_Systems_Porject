
import threading
from collections import deque
from typing import Any, Dict, List, Optional


class BoundedBuffer:
    """Thread-safe bounded buffer skeleton using Condition variable."""

    def __init__(self, capacity: int = 8) -> None:
        self.capacity = capacity
        self._buf: deque = deque()
        self._cond = threading.Condition()

    def put(self, item: Any) -> None:
        # blocks while full, appends item, notifies consumers
        with self._cond:
            while len(self._buf) >= self.capacity:
                self._cond.wait()
            self._buf.append(item)
            self._cond.notify_all()

    def get(self) -> Any:
        # blocks while empty, pops oldest item, notifies producers
        with self._cond:
            while len(self._buf) == 0:
                self._cond.wait()
            item = self._buf.popleft()
            self._cond.notify_all()
            return item


class SharedJobQueue:
    """Locked shared job queue skeleton between shell submit and scheduler."""

    def __init__(self, capacity: int = 64) -> None:
        self.capacity = capacity
        self._cond = threading.Condition()
        self._items: List[Any] = []

    def push(self, job: Any) -> bool:
        with self._cond:
            self._items.append(job)
            self._cond.notify_all()
            return True

    def pop_next(self, policy: str = "fcfs") -> Optional[Any]:
        # TODO: add priority ordering
        with self._cond:
            if not self._items:
                return None
            return self._items.pop(0)

    def snapshot(self) -> List[Any]:
        with self._cond:
            return list(self._items)


def run_pipeline(stages_argv: List[List[str]]) -> Dict[str, Any]:
    # TODO: fork stages + connect pipes via BoundedBuffer producer/consumer threads
    raise NotImplementedError("pipeline execution WIP")

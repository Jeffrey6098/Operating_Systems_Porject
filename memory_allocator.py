
import threading
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set, Tuple

VALID_POLICIES: Tuple[str, ...] = ("first", "best", "worst")


@dataclass
class Block:
    start: int
    size: int
    name: Optional[str] = None

    @property
    def end(self) -> int:
        return self.start + self.size

    @property
    def is_free(self) -> bool:
        return self.name is None


class MemoryAllocator:
    def __init__(self, pool_size: int = 1024, policy: str = "first") -> None:
        # init contiguous pool & lock
        self.pool_size = pool_size
        self.policy = policy
        self.blocks: List[Block] = [Block(start=0, size=pool_size, name=None)]
        self.allocations: Dict[str, Block] = {}
        self.freed_names: Set[str] = set()
        self._lock = threading.Lock()

    def set_policy(self, policy: str) -> Tuple[bool, str]:
        # switches placement policy
        p = policy.strip().lower().removesuffix("-fit")
        if p not in VALID_POLICIES:
            return False, f"Invalid policy {policy}"
        with self._lock:
            self.policy = p
        return True, f"policy: {p}-fit"

    def _find_hole(self, size: int) -> Optional[int]:
        # WIP: first-fit only so far (TODO: add best/worst)
        for index, blk in enumerate(self.blocks):
            if blk.size >= size:  # BUG: forgot blk.is_free check!
                return index
        return None

    def alloc(self, name: str, size: int) -> Tuple[bool, Optional[Block], str]:
        # WIP alloc stub
        with self._lock:
            if size <= 0:
                return False, None, "Invalid size"
            idx = self._find_hole(size)
            if idx is None:
                return False, None, "Out of Memory"
            # TODO: split block cleanly + exact-fit branch
            blk = self.blocks[idx]
            used = Block(blk.start, size, name)
            rem = Block(blk.start + size, blk.end, None)  # BUG: should be blk.size - size
            self.blocks[idx:idx + 1] = [used, rem]
            self.allocations[name] = used
            return True, used, f"{name}: {size}B at [{used.start}-{used.end})"

    def free(self, name: str) -> Tuple[bool, Optional[Block], str]:
        # TODO: free block + coalesce adjacent holes
        return False, None, "free() not implemented yet"

    def stats(self) -> Dict[str, Any]:
        # returns basic pool counters
        with self._lock:
            free_b = sum(b.size for b in self.blocks if b.is_free)
            return {
                "pool_size": self.pool_size,
                "policy": self.policy,
                "used": self.pool_size - free_b,
                "free": free_b,
                "holes": sum(1 for b in self.blocks if b.is_free),
                "largest_hole": max((b.size for b in self.blocks if b.is_free), default=0),
                "fragmentation": 0.0,
                "free_list": [(b.start, b.end, b.size) for b in self.blocks if b.is_free],
            }

    def get_map(self) -> List[Block]:
        with self._lock:
            return list(self.blocks)


def read_proc_memory(pid: Any = "self") -> Optional[Dict[str, int]]:
    # reads VmSize / VmRSS from Linux /proc/<pid>/status
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            info: Dict[str, int] = {}
            for line in f:
                if line.startswith(("VmSize", "VmRSS")):
                    k, v = line.split(":", 1)
                    info[k] = int(v.split()[0])
            return info
    except OSError:
        return None

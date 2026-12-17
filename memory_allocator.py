#!/usr/bin/env python3
"""
HW5 - Memory Allocator + /proc Reader (Batch 2 WIP)
Most placement/free logic working; still has a couple coalescing/edge-case bugs to clean up.
"""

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
        self.policy = policy.strip().lower().removesuffix("-fit")
        self.blocks: List[Block] = [Block(start=0, size=pool_size, name=None)]
        self.allocations: Dict[str, Block] = {}
        self.freed_names: Set[str] = set()
        self._lock = threading.Lock()

    def set_policy(self, policy: str) -> Tuple[bool, str]:
        p = policy.strip().lower().removesuffix("-fit")
        if p not in VALID_POLICIES:
            return False, f"Invalid policy '{policy}'"
        with self._lock:
            self.policy = p
        return True, f"memory policy: {p}-fit"

    def _find_hole(self, size: int) -> Optional[int]:
        # picks free hole index for first/best/worst fit
        if self.policy == "first":
            for idx, blk in enumerate(self.blocks):
                if blk.is_free and blk.size >= size:
                    return idx
            return None
        elif self.policy == "best":
            best_sz = float("inf")
            best_idx = None
            for idx, blk in enumerate(self.blocks):
                if blk.is_free and blk.size >= size and blk.size < best_sz:
                    best_sz = blk.size
                    best_idx = idx
            return best_idx
        else:
            worst_sz = -1
            worst_idx = None
            for idx, blk in enumerate(self.blocks):
                if blk.is_free and blk.size >= size and blk.size > worst_sz:
                    worst_sz = blk.size
                    worst_idx = idx
            return worst_idx

    def alloc(self, name: str, size: int) -> Tuple[bool, Optional[Block], str]:
        # allocates block & splits hole if needed
        with self._lock:
            if size <= 0 or size > self.pool_size:
                return False, None, f"Invalid size {size}"
            if name in self.allocations:
                return False, None, f"Block '{name}' already allocated"
            idx = self._find_hole(size)
            if idx is None:
                return False, None, f"Out of Memory (requested {size}B)"
            hole = self.blocks[idx]
            if hole.size == size:
                hole.name = name
                self.allocations[name] = hole
                # BUG: forgot self.freed_names.discard(name) when reusing a name
                return True, hole, f"{name}: {size}B at [{hole.start}-{hole.end})"
            used = Block(hole.start, size, name)
            rem = Block(hole.start + size, hole.size - size, None)
            self.blocks[idx:idx + 1] = [used, rem]
            self.allocations[name] = used
            return True, used, f"{name}: {size}B at [{used.start}-{used.end})"

    def free(self, name: str) -> Tuple[bool, Optional[Block], str]:
        # frees block & coalesces neighbor
        with self._lock:
            if name not in self.allocations:
                return False, None, f"Unknown or already freed block '{name}'"
            for idx, blk in enumerate(self.blocks):
                if blk.name == name:
                    blk.name = None
                    self.allocations.pop(name)
                    self.freed_names.add(name)
                    merged = self._coalesce(idx)
                    # TODO: re-enable check_invariants() once left-neighbor coalesce is fixed
                    return True, merged, f"{name} freed (hole [{merged.start}-{merged.end}) {merged.size}B)"
            return False, None, f"Unknown block '{name}'"

    def _coalesce(self, index: int) -> Block:
        # WIP BUG: merges right neighbor only; forgot left neighbor check!
        if index + 1 < len(self.blocks) and self.blocks[index + 1].is_free:
            self.blocks[index].size += self.blocks[index + 1].size
            self.blocks.pop(index + 1)
        return self.blocks[index]

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            max_hole = max((b.size for b in self.blocks if b.is_free), default=0)
            free_b = sum(b.size for b in self.blocks if b.is_free)
            holes = sum(1 for b in self.blocks if b.is_free)
            frag = 1.0 - (max_hole / free_b) if free_b > 0 else 0.0
            return {
                "pool_size": self.pool_size,
                "policy": self.policy,
                "used": self.pool_size - free_b,
                "free": free_b,
                "holes": holes,
                "largest_hole": max_hole,
                "fragmentation": frag,
                "free_list": [(b.start, b.end, b.size) for b in self.blocks if b.is_free],
            }

    def get_map(self) -> List[Block]:
        with self._lock:
            return [Block(b.start, b.size, b.name) for b in self.blocks]


def format_stats(s: Dict[str, Any]) -> str:
    holes_str = " ".join(f"[{a}-{b})" for a, b, _ in s["free_list"]) or "(none)"
    return (
        f"pool {s['pool_size']}B ({s['policy']}-fit)   used {s['used']}B   free {s['free']}B   holes {s['holes']}\n"
        f"largest hole {s['largest_hole']}B   fragmentation {s['fragmentation']*100:.1f}%\n"
        f"free list: {holes_str}"
    )


def format_map(blocks: List[Block]) -> str:
    return "\n".join(
        f"[{b.start}-{b.end})".ljust(14) + f" {b.size:>6}B  " + ("FREE" if b.is_free else f"ALLOCATED {b.name}")
        for b in blocks
    )


def read_proc_memory(pid: Any = "self") -> Optional[Dict[str, int]]:
    # reads real VmSize & VmRSS from /proc/<pid>/status
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            info: Dict[str, int] = {}
            for line in f:
                if line.startswith(("VmSize:", "VmRSS:")):
                    k, v = line.split(":", 1)
                    info[k] = int(v.split()[0])
            return info if info else None
    except OSError:
        return None

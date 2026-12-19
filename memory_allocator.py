#!/usr/bin/env python3


import argparse
import sys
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
        # exclusive end addr of blk
        return self.start + self.size

    @property
    def is_free(self) -> bool:
        # True when blk is an unallocated hole
        return self.name is None


class MemoryAllocator:
    def __init__(self, pool_size: int = 1024, policy: str = "first") -> None:
        # init contiguous free pool, tracking maps, and mutex lock
        if pool_size <= 0:
            raise ValueError(f"pool_size must be > 0, got {pool_size}")
        normalized_policy = policy.strip().lower().removesuffix("-fit")
        if normalized_policy not in VALID_POLICIES:
            raise ValueError(f"Invalid policy '{policy}'")

        self.pool_size: int = pool_size
        self.policy: str = normalized_policy
        self.blocks: List[Block] = [Block(start=0, size=pool_size, name=None)]
        self.allocations: Dict[str, Block] = {}
        self.freed_names: Set[str] = set()
        self._lock: threading.Lock = threading.Lock()

    def set_policy(self, policy: str) -> Tuple[bool, str]:
        # switches placement policy (first / best / worst) under lock
        normalized_policy = policy.strip().lower().removesuffix("-fit")
        if normalized_policy not in VALID_POLICIES:
            return False, f"Invalid policy '{policy}'. Choose: first, best, worst"
        with self._lock:
            self.policy = normalized_policy
        return True, f"memory policy: {normalized_policy}-fit"

    def _find_hole(self, size: int) -> Optional[int]:
        # picks free blk idx matching active placement policy (caller holds lock)
        if self.policy == "first":
            for index, blk in enumerate(self.blocks):
                if blk.is_free and blk.size >= size:
                    return index
            return None
        elif self.policy == "best":
            best_size = float("inf")
            best_idx = None
            for index, blk in enumerate(self.blocks):
                if blk.is_free and blk.size >= size:
                    if blk.size == size:
                        return index  # exact fit cant be beaten
                    if blk.size < best_size:
                        best_size = blk.size
                        best_idx = index
            return best_idx
        else:  # worst-fit
            worst_size = -1
            worst_idx = None
            for index, blk in enumerate(self.blocks):
                if blk.is_free and blk.size >= size and blk.size > worst_size:
                    worst_size = blk.size
                    worst_idx = index
            return worst_idx

    def alloc(self, name: str, size: int) -> Tuple[bool, Optional[Block], str]:
        # allocates named blk (splitting hole if needed) & verifies invariants
        with self._lock:
            if size <= 0 or size > self.pool_size:
                return False, None, f"Invalid size {size} (must be 1..{self.pool_size})"
            if not name:
                return False, None, "Empty name not allowed"
            if name in self.allocations:
                return False, None, f"Block '{name}' is already allocated"

            idx = self._find_hole(size)
            if idx is None:
                return False, None, f"Out of Memory (requested {size}B)"

            hole = self.blocks[idx]
            if hole.size == size:
                hole.name = name
                self.allocations[name] = hole
                self.freed_names.discard(name)
                self.check_invariants()
                return True, hole, f"{name}: {size}B at [{hole.start}-{hole.end})"
            else:
                used = Block(hole.start, size, name)
                rem = Block(hole.start + size, hole.size - size, None)
                self.blocks[idx:idx + 1] = [used, rem]
                self.allocations[name] = used
                self.freed_names.discard(name)
                self.check_invariants()
                return True, used, f"{name}: {size}B at [{used.start}-{used.end})"

    def free(self, name: str) -> Tuple[bool, Optional[Block], str]:
        # frees named blk, coalesces adjacent free holes, checks invariants
        with self._lock:
            if name not in self.allocations:
                if name in self.freed_names:
                    return False, None, f"Double free error: '{name}' was already freed"
                return False, None, f"Unknown block '{name}'"

            for index, block in enumerate(self.blocks):
                if block.name == name:
                    block.name = None
                    self.allocations.pop(name)
                    self.freed_names.add(name)
                    merged = self._coalesce(index)
                    self.check_invariants()
                    return True, merged, f"{name} freed (hole [{merged.start}-{merged.end}) {merged.size}B)"
            return False, None, f"Unknown block '{name}'"

    def _coalesce(self, index: int) -> Block:
        # merges freed blk w/ right then left free neighbors (caller holds lock)
        if index + 1 < len(self.blocks) and self.blocks[index + 1].is_free:
            self.blocks[index].size += self.blocks[index + 1].size
            self.blocks.pop(index + 1)
        if index - 1 >= 0 and self.blocks[index - 1].is_free:
            self.blocks[index - 1].size += self.blocks[index].size
            self.blocks.pop(index)
            index -= 1
        return self.blocks[index]

    def stats(self) -> Dict[str, Any]:
        # computes pool usage, hole count, external fragmentation, and free list
        with self._lock:
            max_hole = max((b.size for b in self.blocks if b.is_free), default=0)
            free_bytes = sum(b.size for b in self.blocks if b.is_free)
            holes = sum(1 for b in self.blocks if b.is_free)
            fragmentation = 1.0 - (max_hole / free_bytes) if free_bytes > 0 else 0.0
            free_list = [(b.start, b.end, b.size) for b in self.blocks if b.is_free]
            return {
                "pool_size": self.pool_size,
                "policy": self.policy,
                "used": self.pool_size - free_bytes,
                "free": free_bytes,
                "holes": holes,
                "largest_hole": max_hole,
                "fragmentation": fragmentation,
                "free_list": free_list,
                "active_count": len(self.allocations),
            }

    def get_map(self) -> List[Block]:
        # returns thread-safe snapshot copy of all blks
        with self._lock:
            return [Block(b.start, b.size, b.name) for b in self.blocks]

    def check_invariants(self) -> None:
        # asserts contiguity, no adjacent free holes, exact pool_size, map sync
        if not self.blocks or self.blocks[0].start != 0:
            raise AssertionError("Invariant failed: blocks empty or bad start addr")
        for i, block in enumerate(self.blocks):
            if block.size <= 0:
                raise AssertionError(f"Invariant failed: non-positive block size {block.size}")
            if i > 0:
                prev = self.blocks[i - 1]
                if prev.end != block.start:
                    raise AssertionError("Invariant failed: non-contiguous blocks")
                if prev.is_free and block.is_free:
                    raise AssertionError("Invariant failed: uncoalesced adjacent holes")
        if sum(b.size for b in self.blocks) != self.pool_size:
            raise AssertionError("Invariant failed: sum(block sizes) != pool_size")
        allocated_names = {b.name for b in self.blocks if b.name is not None}
        if allocated_names != set(self.allocations.keys()):
            raise AssertionError("Invariant failed: blocks out of sync w/ allocations dict")


def format_stats(stats_dict: Dict[str, Any]) -> str:
    # formats allocator stats dict into readable 3-line summary
    frag_pct = stats_dict["fragmentation"] * 100.0
    free_list = stats_dict["free_list"]
    holes_str = " ".join(f"[{s}-{e})" for s, e, _ in free_list) if free_list else "(none)"
    return (
        f"pool {stats_dict['pool_size']}B ({stats_dict['policy']}-fit)   "
        f"used {stats_dict['used']}B   free {stats_dict['free']}B   holes {stats_dict['holes']}\n"
        f"largest hole {stats_dict['largest_hole']}B   fragmentation {frag_pct:.1f}%\n"
        f"free list: {holes_str}"
    )


def format_map(blocks: List[Block]) -> str:
    # formats full memory block map table
    lines = []
    for b in blocks:
        addr = f"[{b.start}-{b.end})"
        status = "FREE" if b.is_free else f"ALLOCATED {b.name}"
        lines.append(f"{addr:<14} {b.size:>6}B  {status}")
    return "\n".join(lines)


def read_proc_memory(pid: Any = "self") -> Optional[Dict[str, int]]:
    # reads real VmSize & VmRSS (kB) from Linux /proc/<pid>/status
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            info: Dict[str, int] = {}
            for line in f:
                if line.startswith(("VmSize:", "VmRSS:")):
                    key, val = line.split(":", 1)
                    info[key] = int(val.split()[0])
                    if len(info) == 2:
                        break
            return info if info else None
    except (FileNotFoundError, ProcessLookupError, PermissionError, ValueError):
        return None


def execute_command(allocator: MemoryAllocator, line: str) -> Tuple[bool, str]:
    # standalone HW5 CLI cmd dispatcher
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        return True, ""
    parts = stripped.split()
    cmd = parts[0].lower()
    if cmd == "alloc" and len(parts) == 3:
        try:
            _, _, msg = allocator.alloc(parts[1], int(parts[2]))
            return True, msg
        except ValueError:
            return True, "Error: size must be an integer"
    elif cmd == "free" and len(parts) == 2:
        _, _, msg = allocator.free(parts[1])
        return True, msg
    elif cmd == "policy" and len(parts) == 2:
        _, msg = allocator.set_policy(parts[1])
        return True, msg
    elif cmd == "stats":
        return True, format_stats(allocator.stats())
    elif cmd == "map":
        return True, format_map(allocator.get_map())
    elif cmd in ("quit", "exit"):
        return False, ""
    return True, "Usage: alloc <name> <size> | free <name> | policy <first|best|worst> | stats | map | quit"


def run_lecture_trace(policy: str = "first") -> None:
    # runs 9-step Lec 10 workload to verify placement & coalescing
    steps = [
        "alloc A 200", "alloc B 300", "alloc C 150", "alloc D 100",
        "free B", "free D", "alloc E 280", "alloc F 100", "alloc G 260",
    ]
    print(f"=== Lecture 10 Trace ({policy}-fit) ===")
    allocator = MemoryAllocator(pool_size=1000, policy=policy)
    for i, cmd in enumerate(steps, 1):
        _, out = execute_command(allocator, cmd)
        print(f"Step {i}: {cmd:<12} -> {out}")
    print(format_stats(allocator.stats()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="HW5 Heap Memory Allocator")
    parser.add_argument("--size", type=int, default=1000)
    parser.add_argument("--policy", default="first", choices=VALID_POLICIES)
    parser.add_argument("--trace", action="store_true")
    args = parser.parse_args()
    if args.trace:
        for p in VALID_POLICIES:
            run_lecture_trace(p)
    else:
        alloc = MemoryAllocator(args.size, args.policy)
        while True:
            try:
                ln = input("alloc> ")
            except (EOFError, KeyboardInterrupt):
                break
            keep, out = execute_command(alloc, ln)
            if out:
                print(out)
            if not keep:
                break

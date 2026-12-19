#!/usr/bin/env python3


import os
import subprocess
import sys
import tempfile
import threading
import time

from concurrency import BoundedBuffer, SharedJobQueue, run_pipeline
from memory_allocator import MemoryAllocator, read_proc_memory
from pyshell import PyShellOS
from toy_file_system import ToyFS


def count_zombies_for_parent(parent_pid: int) -> int:
    # scans /proc to count any zombie ('Z') children belonging to parent_pid
    zombies = 0
    if not os.path.isdir("/proc"):
        return 0
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/status", "r", encoding="utf-8") as f:
                ppid = None
                state = None
                for line in f:
                    if line.startswith("State:"):
                        state = line.split()[1]
                    elif line.startswith("PPid:"):
                        ppid = int(line.split()[1])
                if ppid == parent_pid and state == "Z":
                    zombies += 1
        except OSError:
            continue
    return zombies


def test_memory_allocator():
    # verifies HW5 fixes: first/best/worst fit, exact split, coalescing, invariants, /proc
    for policy in ("first", "best", "worst"):
        alloc = MemoryAllocator(pool_size=1000, policy=policy)
        assert alloc.alloc("A", 200)[0]
        assert alloc.alloc("B", 300)[0]
        assert alloc.alloc("C", 150)[0]
        assert alloc.alloc("D", 100)[0]
        assert alloc.free("B")[0]
        assert alloc.free("D")[0]
        assert alloc.alloc("E", 280)[0]
        assert alloc.alloc("F", 100)[0]
        # free everything -> must coalesce back to single 1000B hole
        for name in ("A", "C", "E", "F"):
            assert alloc.free(name)[0]
        st = alloc.stats()
        assert st["free"] == 1000 and st["holes"] == 1 and st["used"] == 0
    proc_mem = read_proc_memory("self")
    assert proc_mem is not None and proc_mem.get("VmRSS", 0) > 0
    print("[PASS] HW5 MemoryAllocator (first/best/worst + coalescing + /proc)")


def test_toyfs_and_optimizations():
    # verifies HW6 ToyFS append(), indirect blocks, atomic save/load, consistency
    with tempfile.TemporaryDirectory() as tmp:
        img = os.path.join(tmp, "test.img")
        fs = ToyFS()
        fs.mkdir("/etc")
        fs.mkdir("/logs")

        # test O(delta) append across direct -> indirect block boundary (> 2560 bytes)
        expected = bytearray()
        for i in range(120):
            line = f"history_cmd_{i:03d} --arg=value_{i}\n".encode("utf-8")
            fs.append("/etc/history", line)
            expected.extend(line)
        assert fs.read("/etc/history") == bytes(expected)
        assert fs.stat("/etc/history")["indirect_block"] != 0
        assert fs.check_consistency() == []

        fs.save(img)
        fs2 = ToyFS(img)
        assert fs2.read("/etc/history") == bytes(expected)
        assert fs2.check_consistency() == []

        # quick throughput benchmark: 200 small appends vs write-all
        fs_fast = ToyFS()
        t0 = time.perf_counter()
        for i in range(200):
            fs_fast.append("/log.txt", f"entry {i}\n")
        t_append = time.perf_counter() - t0

        fs_slow = ToyFS()
        fs_slow.write("/log.txt", b"")
        t1 = time.perf_counter()
        for i in range(200):
            cur = fs_slow.read("/log.txt")
            fs_slow.write("/log.txt", cur + f"entry {i}\n".encode("utf-8"))
        t_rewrite = time.perf_counter() - t1

        assert fs_fast.read("/log.txt") == fs_slow.read("/log.txt")
        assert fs_fast.check_consistency() == []
        print(
            f"[PASS] HW6 ToyFS (indirect append + atomic persistence + 0 fsck errs; "
            f"200 appends: {t_append*1000:.2f}ms vs rewrite {t_rewrite*1000:.2f}ms = {t_rewrite/max(t_append,1e-9):.1f}x faster)"
        )


def test_pipeline_and_concurrency():
    # verifies HW4 real OS pipeline through BoundedBuffer + repeated concurrent stress
    alloc = MemoryAllocator(pool_size=1024, policy="best")
    for run_idx in range(5):
        res = run_pipeline(
            [["seq", "1", "500"], ["grep", "5"], ["wc", "-l"]],
            mem_allocator=alloc,
            buffer_capacity=4,
            chunk_size=128,
        )
        assert res["exit_codes"] == [0, 0, 0], f"Bad exits: {res['exit_codes']}"
        assert res["output"].strip() == "96", f"Unexpected count: {res['output']!r}"
        assert res["buffer_stats"][0]["bytes_transferred"] > 0
    # all stage memory blocks must be freed & coalesced
    assert alloc.stats()["used"] == 0 and alloc.stats()["holes"] == 1
    print("[PASS] HW4 Real OS 3-stage pipeline via BoundedBuffer (5x stress, 0 leaks)")


def test_scheduling_all_policies():
    # verifies HW3 real FCFS, Priority, and preemptive SIGSTOP/SIGCONT RR + multi-worker stress
    work_py = os.path.join(os.path.dirname(os.path.abspath(__file__)), "work.py")
    with tempfile.TemporaryDirectory() as tmp:
        img = os.path.join(tmp, "sched.img")
        shell = PyShellOS(disk_image=img, pool_size=1024, sched_policy="priority", workers=1)
        try:
            # 1. Priority order verification (prio 1 should finish before prio 5)
            shell.scheduler.submit(["python3", work_py, "0.15", "low"], priority=5, mem_size=128)
            shell.scheduler.submit(["python3", work_py, "0.15", "high"], priority=1, mem_size=128)
            done = shell.scheduler.run_all()
            assert len(done) == 2
            assert done[0].priority == 1 and done[1].priority == 5
            assert all(j.exit_code == 0 and j.turnaround_time > 0 for j in done)
            assert shell.fs.exists(done[0].log_path)

            # 2. Preemptive Round Robin (SIGSTOP/SIGCONT) verification
            shell.scheduler.set_policy("rr")
            shell.scheduler.set_quantum(0.12)
            shell.scheduler.submit(["python3", work_py, "0.30", "rrA"], priority=0, mem_size=128)
            shell.scheduler.submit(["python3", work_py, "0.30", "rrB"], priority=0, mem_size=128)
            rr_done = shell.scheduler.run_all()
            assert len(rr_done) == 2
            assert all(j.exit_code == 0 and j.quanta_used >= 2 for j in rr_done), (
                f"Expected RR preemption (>=2 quanta), got {[j.quanta_used for j in rr_done]}"
            )

            # 3. Concurrent multi-worker stress test (4 workers x 8 real jobs)
            shell.scheduler.set_policy("fcfs")
            shell.scheduler.set_workers(4)
            for k in range(8):
                shell.scheduler.submit(["echo", f"worker_job_{k}"], priority=0, mem_size=256)
            conc_done = shell.scheduler.run_all()
            assert len(conc_done) == 8
            assert all(j.exit_code == 0 for j in conc_done)
            assert shell.mem_allocator.stats()["used"] == 0
            assert shell.fs.check_consistency() == []
        finally:
            shell.shutdown()
    print("[PASS] HW3+HW4+HW5+HW6 Scheduling (Priority, SIGSTOP/SIGCONT RR, 4-worker concurrency)")


def test_shell_jobs_zombies_and_restart_persistence():
    # verifies HW2 bg/kill/0 zombies + HW6 persistence across real separate Python restarts
    pyshell_py = os.path.join(os.path.dirname(os.path.abspath(__file__)), "pyshell.py")
    with tempfile.TemporaryDirectory() as tmp:
        img = os.path.join(tmp, "persist.img")

        # Session 1: bg job, kill, memstat, alias, pipeline, schedule, exit
        session1_cmds = "\n".join([
            "alias hi=echo persistent_alias_works",
            "sleep 5 &",
            "jobs",
            "memstat",
            "kill -9 1",
            "sleep 0.2",
            "jobs",
            "seq 1 20 | wc -l",
            "submit -p 1 echo sched_ok",
            "schedule",
            "fsstat",
            "fsck",
            "exit",
        ]) + "\n"

        p1 = subprocess.run(
            [sys.executable, pyshell_py, "--disk", img],
            input=session1_cmds,
            text=True,
            capture_output=True,
            timeout=20,
        )
        assert p1.returncode == 0, f"Session 1 failed:\n{p1.stderr}\n{p1.stdout}"
        assert "RSS" in p1.stdout and "VSZ" in p1.stdout, "memstat missing /proc data"
        assert "20" in p1.stdout and "[pipeline]" in p1.stdout
        assert "ok: ToyFS consistent" in p1.stdout

        # Session 2 (fresh OS process loading same disk image): alias MUST take effect & history MUST survive!
        session2_cmds = "\n".join([
            "hi",
            "history",
            "joblog 1",
            "fsstat",
            "exit",
        ]) + "\n"

        p2 = subprocess.run(
            [sys.executable, pyshell_py, "--disk", img],
            input=session2_cmds,
            text=True,
            capture_output=True,
            timeout=20,
        )
        assert p2.returncode == 0, f"Session 2 failed:\n{p2.stderr}\n{p2.stdout}"
        assert "persistent_alias_works" in p2.stdout, f"Alias did not survive restart:\n{p2.stdout}"
        assert "alias hi=echo persistent_alias_works" in p2.stdout, "History did not survive restart"
        assert "sched_ok" in p2.stdout, "Job log did not survive restart"

        # Direct zero-zombie check inside live PyShellOS instance
        sh = PyShellOS(disk_image=img)
        try:
            sh.execute_line("sleep 0.1 &")
            sh.execute_line("sleep 0.1 &")
            time.sleep(0.45)  # let bg jobs finish while shell is idle -> self-pipe reaper reaps them!
            zombies = count_zombies_for_parent(os.getpid())
            assert zombies == 0, f"Found {zombies} zombie processes!"
            assert sh.mem_allocator.stats()["used"] == 0, "Background job memory not freed on reap"
        finally:
            sh.shutdown()

    print("[PASS] HW2+HW6 Shell job control (0 zombies) + full restart persistence (history, aliases, logs)")


if __name__ == "__main__":
    test_memory_allocator()
    test_toyfs_and_optimizations()
    test_pipeline_and_concurrency()
    test_scheduling_all_policies()
    test_shell_jobs_zombies_and_restart_persistence()
    print("\nALL PYSHELL OS TESTS PASSED!")

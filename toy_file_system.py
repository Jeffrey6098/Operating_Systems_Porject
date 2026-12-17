#!/usr/bin/env python3
"""
HW6 - Toy File System (Batch 2 WIP - unoptimized base + naive append)
TODO: optimize bitmap scans w/ cached counts, precompiled structs, O(delta) append, atomic save.
"""

import os
import math
import struct
import threading

BLOCK_SIZE = 256
NUM_BLOCKS = 256
DISK_SIZE = BLOCK_SIZE * NUM_BLOCKS

NUM_INODES = 64
INODE_SIZE = 64
INODES_PER_BLOCK = 4

SUPERBLOCK_BLOCK = 0
INODE_BITMAP_BLOCK = 1
DATA_BITMAP_BLOCK = 2
INODE_TABLE_START = 3
DATA_BLOCK_START = 19
NUM_DATA_BLOCKS = NUM_BLOCKS - DATA_BLOCK_START

NUM_DIRECT = 10
POINTERS_PER_BLOCK = 64
MAX_FILE_BLOCKS = NUM_DIRECT + POINTERS_PER_BLOCK
MAX_FILE_SIZE = MAX_FILE_BLOCKS * BLOCK_SIZE

TYPE_FREE = 0
TYPE_FILE = 1
TYPE_DIR = 2

DIR_ENTRY_SIZE = 32
MAX_NAME_LEN = 28
ENTRIES_PER_BLOCK = 8

SUPERBLOCK_MAGIC = b"TOYF"
SUPERBLOCK_FMT = "<4s7I"
INODE_FMT = "<BI10II"
DIR_ENTRY_FMT = "<28sI"
INDIRECT_BLOCK_FMT = "<64I"
ROOT_INODE = 0


class FSError(Exception):
    pass


class ToyFS:
    def __init__(self, image_path=None):
        # init lock + disk buf; loads img if exists else formats
        self._lock = threading.Lock()
        self.disk = bytearray(DISK_SIZE)
        if image_path is not None and os.path.exists(image_path):
            self.load(image_path)
        else:
            self.mkfs()

    def _read_block(self, block_num):
        # grabs 256B blk from disk
        start = block_num * BLOCK_SIZE
        return bytes(self.disk[start:start + BLOCK_SIZE])

    def _write_block(self, block_num, data):
        # writes bytes to blk, zero-padded to 256B
        if len(data) > BLOCK_SIZE:
            raise FSError("block write overflow")
        if len(data) < BLOCK_SIZE:
            data = data + (b"\x00" * (BLOCK_SIZE - len(data)))
        start = block_num * BLOCK_SIZE
        self.disk[start:start + BLOCK_SIZE] = data

    def _get_bit(self, bitmap_block, index):
        byte_pos = bitmap_block * BLOCK_SIZE + (index // 8)
        return 1 if (self.disk[byte_pos] & (1 << (index % 8))) != 0 else 0

    def _set_bit(self, bitmap_block, index, value):
        byte_pos = bitmap_block * BLOCK_SIZE + (index // 8)
        mask = 1 << (index % 8)
        if value == 1:
            self.disk[byte_pos] |= mask
        else:
            self.disk[byte_pos] &= (~mask & 0xFF)

    def _count_free_inodes(self):
        # linear scan across all 64 inodes
        return sum(1 for i in range(NUM_INODES) if self._get_bit(INODE_BITMAP_BLOCK, i) == 0)

    def _count_free_blocks(self):
        # linear scan across blks 19..255
        return sum(1 for b in range(DATA_BLOCK_START, NUM_BLOCKS) if self._get_bit(DATA_BITMAP_BLOCK, b) == 0)

    def _inode_offset(self, inode_num):
        blk = INODE_TABLE_START + (inode_num // INODES_PER_BLOCK)
        slot = inode_num % INODES_PER_BLOCK
        return (blk * BLOCK_SIZE) + (slot * INODE_SIZE)

    def _alloc_inode(self):
        for i in range(NUM_INODES):
            if self._get_bit(INODE_BITMAP_BLOCK, i) == 0:
                self._set_bit(INODE_BITMAP_BLOCK, i, 1)
                return i
        raise FSError("no free inodes")

    def _free_inode(self, inode_num):
        self._set_bit(INODE_BITMAP_BLOCK, inode_num, 0)
        off = self._inode_offset(inode_num)
        self.disk[off:off + INODE_SIZE] = b"\x00" * INODE_SIZE

    def _alloc_block(self):
        for b in range(DATA_BLOCK_START, NUM_BLOCKS):
            if self._get_bit(DATA_BITMAP_BLOCK, b) == 0:
                self._set_bit(DATA_BITMAP_BLOCK, b, 1)
                self._write_block(b, b"\x00" * BLOCK_SIZE)
                return b
        raise FSError("disk full")

    def _free_block(self, block_num):
        if block_num < DATA_BLOCK_START or block_num >= NUM_BLOCKS:
            return
        self._set_bit(DATA_BITMAP_BLOCK, block_num, 0)

    def _read_inode(self, inode_num):
        off = self._inode_offset(inode_num)
        vals = struct.unpack_from(INODE_FMT, self.disk, off)
        return {"type": vals[0], "size": vals[1], "direct": list(vals[2:12]), "indirect": vals[12]}

    def _write_inode(self, inode_num, inode_type, size, direct, indirect):
        d = (list(direct) + [0] * NUM_DIRECT)[:NUM_DIRECT]
        off = self._inode_offset(inode_num)
        self.disk[off:off + INODE_SIZE] = b"\x00" * INODE_SIZE
        struct.pack_into(INODE_FMT, self.disk, off, inode_type, size, *d, indirect)

    def _read_indirect_block(self, block_num):
        return list(struct.unpack(INDIRECT_BLOCK_FMT, self._read_block(block_num)))

    def _write_indirect_block(self, block_num, pointers):
        padded = (list(pointers) + [0] * POINTERS_PER_BLOCK)[:POINTERS_PER_BLOCK]
        self._write_block(block_num, struct.pack(INDIRECT_BLOCK_FMT, *padded))

    def _get_data_blocks(self, inode):
        blocks = [b for b in inode["direct"] if b != 0]
        if inode["indirect"] != 0:
            blocks.extend(b for b in self._read_indirect_block(inode["indirect"]) if b != 0)
        return blocks

    def _free_inode_blocks(self, inode):
        for b in inode["direct"]:
            if b != 0:
                self._free_block(b)
        if inode["indirect"] != 0:
            for b in self._read_indirect_block(inode["indirect"]):
                if b != 0:
                    self._free_block(b)
            self._free_block(inode["indirect"])

    def _read_dir_entries(self, dir_inode_num):
        inode = self._read_inode(dir_inode_num)
        entries = []
        for blk in self._get_data_blocks(inode):
            raw_blk = self._read_block(blk)
            for slot in range(ENTRIES_PER_BLOCK):
                raw_name, child_ino = struct.unpack_from(DIR_ENTRY_FMT, raw_blk, slot * DIR_ENTRY_SIZE)
                if raw_name == (b"\x00" * MAX_NAME_LEN):
                    continue
                name_b = raw_name.rstrip(b"\x00")
                if name_b:
                    entries.append((name_b.decode("utf-8"), child_ino))
        return entries

    def _find_dir_entry(self, dir_inode_num, name):
        # unoptimized full dir decode on every lookup
        for entry_name, child_ino in self._read_dir_entries(dir_inode_num):
            if entry_name == name:
                return child_ino
        return None

    def _add_dir_entry(self, dir_inode_num, name, child_inode_num):
        name_bytes = name.encode("utf-8")
        if len(name_bytes) == 0 or len(name_bytes) > MAX_NAME_LEN:
            raise FSError("name too long")
        inode = self._read_inode(dir_inode_num)
        for blk in self._get_data_blocks(inode):
            raw_blk = self._read_block(blk)
            for slot in range(ENTRIES_PER_BLOCK):
                off = slot * DIR_ENTRY_SIZE
                if raw_blk[off:off + MAX_NAME_LEN] == (b"\x00" * MAX_NAME_LEN):
                    disk_off = blk * BLOCK_SIZE + off
                    self.disk[disk_off:disk_off + DIR_ENTRY_SIZE] = struct.pack(DIR_ENTRY_FMT, name_bytes, child_inode_num)
                    self._write_inode(dir_inode_num, TYPE_DIR, inode["size"] + DIR_ENTRY_SIZE, inode["direct"], inode["indirect"])
                    return
        new_blk = self._alloc_block()
        direct = inode["direct"]
        indirect = inode["indirect"]
        placed = False
        for i in range(NUM_DIRECT):
            if direct[i] == 0:
                direct[i] = new_blk
                placed = True
                break
        if not placed:
            if indirect == 0:
                indirect = self._alloc_block()
                ind_ptrs = [0] * POINTERS_PER_BLOCK
            else:
                ind_ptrs = self._read_indirect_block(indirect)
            for i in range(POINTERS_PER_BLOCK):
                if ind_ptrs[i] == 0:
                    ind_ptrs[i] = new_blk
                    placed = True
                    break
            if not placed:
                self._free_block(new_blk)
                raise FSError("directory full")
            self._write_indirect_block(indirect, ind_ptrs)
        self.disk[new_blk * BLOCK_SIZE:new_blk * BLOCK_SIZE + DIR_ENTRY_SIZE] = struct.pack(DIR_ENTRY_FMT, name_bytes, child_inode_num)
        self._write_inode(dir_inode_num, TYPE_DIR, inode["size"] + DIR_ENTRY_SIZE, direct, indirect)

    def _remove_dir_entry(self, dir_inode_num, name):
        inode = self._read_inode(dir_inode_num)
        for blk in self._get_data_blocks(inode):
            raw_blk = self._read_block(blk)
            for slot in range(ENTRIES_PER_BLOCK):
                off = slot * DIR_ENTRY_SIZE
                raw_name, _ = struct.unpack_from(DIR_ENTRY_FMT, raw_blk, off)
                if raw_name.rstrip(b"\x00").decode("utf-8", errors="ignore") == name:
                    disk_off = blk * BLOCK_SIZE + off
                    self.disk[disk_off:disk_off + DIR_ENTRY_SIZE] = b"\x00" * DIR_ENTRY_SIZE
                    self._write_inode(dir_inode_num, TYPE_DIR, max(0, inode["size"] - DIR_ENTRY_SIZE), inode["direct"], inode["indirect"])
                    return
        raise FSError("not found")

    def _split_path(self, path):
        if not isinstance(path, str) or not path.startswith("/"):
            raise FSError("invalid path")
        return [p for p in path.split("/") if p]

    def _resolve_path(self, path):
        curr = ROOT_INODE
        for name in self._split_path(path):
            if self._read_inode(curr)["type"] != TYPE_DIR:
                raise FSError("not a directory")
            nxt = self._find_dir_entry(curr, name)
            if nxt is None:
                raise FSError("not found")
            curr = nxt
        return curr

    def _resolve_parent(self, path):
        parts = self._split_path(path)
        if not parts:
            raise FSError("invalid path")
        curr = ROOT_INODE
        for name in parts[:-1]:
            nxt = self._find_dir_entry(curr, name)
            if nxt is None:
                raise FSError("not found")
            curr = nxt
        return curr, parts[-1]

    def mkfs(self):
        with self._lock:
            self.disk = bytearray(DISK_SIZE)
            sb = struct.pack(
                SUPERBLOCK_FMT, SUPERBLOCK_MAGIC, BLOCK_SIZE, NUM_BLOCKS, NUM_INODES,
                INODE_BITMAP_BLOCK, DATA_BITMAP_BLOCK, INODE_TABLE_START, DATA_BLOCK_START
            )
            self._write_block(SUPERBLOCK_BLOCK, sb)
            for b in range(DATA_BLOCK_START):
                self._set_bit(DATA_BITMAP_BLOCK, b, 1)
            root_ino = self._alloc_inode()
            root_blk = self._alloc_block()
            direct = [0] * NUM_DIRECT
            direct[0] = root_blk
            self._write_inode(root_ino, TYPE_DIR, 0, direct, 0)

    def exists(self, path):
        with self._lock:
            try:
                self._resolve_path(path)
                return True
            except FSError:
                return False

    def mkdir(self, path):
        with self._lock:
            parent_ino, name = self._resolve_parent(path)
            if self._find_dir_entry(parent_ino, name) is not None:
                raise FSError("exists")
            new_ino = self._alloc_inode()
            new_blk = self._alloc_block()
            direct = [0] * NUM_DIRECT
            direct[0] = new_blk
            self._write_inode(new_ino, TYPE_DIR, 0, direct, 0)
            self._add_dir_entry(parent_ino, name, new_ino)

    def ls(self, path):
        with self._lock:
            dir_ino = self._resolve_path(path)
            result = []
            for name, child_ino in self._read_dir_entries(dir_ino):
                child = self._read_inode(child_ino)
                result.append((name + "/", 0) if child["type"] == TYPE_DIR else (name, child["size"]))
            return result

    def write(self, path, data):
        with self._lock:
            data_bytes = data.encode("utf-8") if isinstance(data, str) else bytes(data)
            size = len(data_bytes)
            if size > MAX_FILE_SIZE:
                raise FSError("file too large")
            parent_ino, name = self._resolve_parent(path)
            existing_ino = self._find_dir_entry(parent_ino, name)
            num_data_needed = 0 if size == 0 else int(math.ceil(size / float(BLOCK_SIZE)))
            need_indirect = num_data_needed > NUM_DIRECT

            if existing_ino is not None:
                file_ino = existing_ino
                self._free_inode_blocks(self._read_inode(file_ino))
            else:
                file_ino = self._alloc_inode()

            allocated = [self._alloc_block() for _ in range(num_data_needed)]
            direct = [0] * NUM_DIRECT
            indirect_blk = 0
            ind_ptrs = []
            for i, b in enumerate(allocated):
                if i < NUM_DIRECT:
                    direct[i] = b
                else:
                    ind_ptrs.append(b)
            if need_indirect:
                indirect_blk = self._alloc_block()
                self._write_indirect_block(indirect_blk, ind_ptrs)
            for i, b in enumerate(allocated):
                self._write_block(b, data_bytes[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE])
            self._write_inode(file_ino, TYPE_FILE, size, direct, indirect_blk)
            if existing_ino is None:
                self._add_dir_entry(parent_ino, name, file_ino)

    def append(self, path, data):
        # WIP naive append: reads whole file + rewrites (TODO: tail-block optimization)
        chunk = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        existing = self.read(path) if self.exists(path) else b""
        self.write(path, existing + chunk)

    def read(self, path):
        with self._lock:
            ino = self._resolve_path(path)
            inode = self._read_inode(ino)
            if inode["type"] != TYPE_FILE:
                raise FSError("is a directory")
            buf = bytearray()
            for blk in self._get_data_blocks(inode):
                buf.extend(self._read_block(blk))
            return bytes(buf[:inode["size"]])

    def rm(self, path):
        with self._lock:
            parent_ino, name = self._resolve_parent(path)
            target_ino = self._find_dir_entry(parent_ino, name)
            if target_ino is None:
                raise FSError("not found")
            target = self._read_inode(target_ino)
            if target["type"] == TYPE_DIR and self._read_dir_entries(target_ino):
                raise FSError("directory not empty")
            self._free_inode_blocks(target)
            self._free_inode(target_ino)
            self._remove_dir_entry(parent_ino, name)

    def stat(self, path):
        with self._lock:
            ino = self._resolve_path(path)
            inode = self._read_inode(ino)
            blks = self._get_data_blocks(inode)
            return {
                "inode": ino,
                "type": "dir" if inode["type"] == TYPE_DIR else "file",
                "size": inode["size"],
                "data_blocks": blks,
                "indirect_block": inode["indirect"],
                "total_blocks": len(blks) + (1 if inode["indirect"] != 0 else 0),
            }

    def fsstat(self):
        with self._lock:
            inodes_used = 0
            files = 0
            dirs = 0
            for i in range(NUM_INODES):
                if self._get_bit(INODE_BITMAP_BLOCK, i) == 1:
                    inodes_used += 1
                    t = self._read_inode(i)["type"]
                    if t == TYPE_FILE:
                        files += 1
                    elif t == TYPE_DIR:
                        dirs += 1
            blocks_used = sum(1 for b in range(DATA_BLOCK_START, NUM_BLOCKS) if self._get_bit(DATA_BITMAP_BLOCK, b) == 1)
            return {
                "inodes_used": inodes_used,
                "inodes_total": NUM_INODES,
                "blocks_used": blocks_used,
                "blocks_free": NUM_DATA_BLOCKS - blocks_used,
                "blocks_total": NUM_DATA_BLOCKS,
                "files": files,
                "dirs": dirs,
            }

    def save(self, image_path):
        # direct overwrite save (TODO: switch to temp file + os.replace for crash safety)
        with self._lock:
            with open(image_path, "wb") as f:
                f.write(self.disk)

    def load(self, image_path):
        with self._lock:
            with open(image_path, "rb") as f:
                raw = f.read()
            if len(raw) != DISK_SIZE:
                raise FSError("corrupt image: wrong size")
            sb = struct.unpack_from(SUPERBLOCK_FMT, raw, 0)
            if sb[0] != SUPERBLOCK_MAGIC:
                raise FSError("corrupt image: bad magic")
            self.disk = bytearray(raw)

    def check_consistency(self):
        # basic BFS reachability check using list.pop(0)
        with self._lock:
            errors = []
            reachable = {ROOT_INODE}
            queue = [ROOT_INODE]
            while queue:
                curr = queue.pop(0)
                inode = self._read_inode(curr)
                if inode["type"] == TYPE_DIR:
                    for _, c_ino in self._read_dir_entries(curr):
                        if c_ino not in reachable:
                            reachable.add(c_ino)
                            queue.append(c_ino)
            for i in range(NUM_INODES):
                if self._get_bit(INODE_BITMAP_BLOCK, i) == 1 and i not in reachable:
                    errors.append(f"leaked inode {i}")
            return errors

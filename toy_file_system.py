#!/usr/bin/env python3

import os
import sys
import math
import struct
import threading
from collections import deque

# disk layout constants (64KB total = 256 blks * 256B)
BLOCK_SIZE = 256
NUM_BLOCKS = 256
DISK_SIZE = BLOCK_SIZE * NUM_BLOCKS

NUM_INODES = 64
INODE_SIZE = 64
INODES_PER_BLOCK = 4   # 256 / 64

SUPERBLOCK_BLOCK = 0
INODE_BITMAP_BLOCK = 1
DATA_BITMAP_BLOCK = 2
INODE_TABLE_START = 3  # blks 3..18 (16 blks total)
INODE_TABLE_BLOCKS = 16
DATA_BLOCK_START = 19  # blks 19..255
NUM_DATA_BLOCKS = NUM_BLOCKS - DATA_BLOCK_START  # 237 data blks

# inode + ptr limits
NUM_DIRECT = 10
POINTER_SIZE = 4
POINTERS_PER_BLOCK = 64  # 256 / 4
MAX_FILE_BLOCKS = NUM_DIRECT + POINTERS_PER_BLOCK  # 74 data blks
MAX_FILE_SIZE = MAX_FILE_BLOCKS * BLOCK_SIZE       # 18,944 bytes

TYPE_FREE = 0
TYPE_FILE = 1
TYPE_DIR = 2

# dir entry stuff (32B each -> 8 per blk)
DIR_ENTRY_SIZE = 32
MAX_NAME_LEN = 28
ENTRIES_PER_BLOCK = 8

# precompiled struct packers (little endian) for fast disk I/O
SUPERBLOCK_MAGIC = b"TOYF"
SUPERBLOCK_STRUCT = struct.Struct("<4s7I")
INODE_STRUCT = struct.Struct("<BI10II")
DIR_ENTRY_STRUCT = struct.Struct("<28sI")
INDIRECT_STRUCT = struct.Struct("<64I")

ZERO_BLOCK = b"\x00" * BLOCK_SIZE
ZERO_INODE = b"\x00" * INODE_SIZE
ZERO_NAME = b"\x00" * MAX_NAME_LEN
ZERO_DIR_ENTRY = b"\x00" * DIR_ENTRY_SIZE

ROOT_INODE = 0


class FSError(Exception):
    # custom err class so PyShell catches fs errs cleanly
    pass


class ToyFS:
    def __init__(self, image_path=None):
        # init lock, disk buf, alloc hints, and load img if present else mkfs
        self._lock = threading.Lock()
        self.disk = bytearray(DISK_SIZE)
        self._free_inodes = 0
        self._free_blocks = 0
        self._next_inode_hint = 0
        self._next_block_hint = DATA_BLOCK_START
        self._dirty = False

        if image_path is not None and os.path.exists(image_path):
            self.load(image_path)
        else:
            self.mkfs()

    # ==========================================================
    # low level blk + bitmap helpers (caller holds self._lock)
    # ==========================================================

    def _sync_caches(self):
        # recomputes cached free inode/blk counts from on-disk bitmaps
        inodes_used = 0
        ib_start = INODE_BITMAP_BLOCK * BLOCK_SIZE
        for byte_val in self.disk[ib_start:ib_start + (NUM_INODES // 8)]:
            inodes_used += byte_val.bit_count()
        self._free_inodes = NUM_INODES - inodes_used

        # count used data blks (19..255) by subtracting reserved metadata blks (0..18)
        db_start = DATA_BITMAP_BLOCK * BLOCK_SIZE
        total_bits_set = 0
        for byte_val in self.disk[db_start:db_start + (NUM_BLOCKS // 8)]:
            total_bits_set += byte_val.bit_count()
        meta_used = 0
        for b in range(DATA_BLOCK_START):
            if self._get_bit(DATA_BITMAP_BLOCK, b):
                meta_used += 1
        self._free_blocks = NUM_DATA_BLOCKS - (total_bits_set - meta_used)
        self._next_inode_hint = 0
        self._next_block_hint = DATA_BLOCK_START

    def _read_block(self, block_num):
        # grabs 1 full 256B blk from disk bytearray
        start = block_num * BLOCK_SIZE
        return bytes(self.disk[start:start + BLOCK_SIZE])

    def _write_block(self, block_num, data):
        # writes bytes into a blk, zero-padding if shorter than 256B
        n = len(data)
        if n > BLOCK_SIZE:
            raise FSError("block write overflow")
        start = block_num * BLOCK_SIZE
        if n == BLOCK_SIZE:
            self.disk[start:start + BLOCK_SIZE] = data
        else:
            self.disk[start:start + n] = data
            self.disk[start + n:start + BLOCK_SIZE] = b"\x00" * (BLOCK_SIZE - n)
        self._dirty = True

    def _get_bit(self, bitmap_block, index):
        # checks bit at idx in bitmap blk (0=free, 1=used)
        byte_pos = bitmap_block * BLOCK_SIZE + (index >> 3)
        return 1 if (self.disk[byte_pos] & (1 << (index & 7))) else 0

    def _set_bit(self, bitmap_block, index, value):
        # sets bit at idx to 1 or 0 in bitmap blk
        byte_pos = bitmap_block * BLOCK_SIZE + (index >> 3)
        mask = 1 << (index & 7)
        if value:
            self.disk[byte_pos] |= mask
        else:
            self.disk[byte_pos] &= (~mask & 0xFF)
        self._dirty = True

    def _count_free_inodes(self):
        # O(1) cached free inode count
        return self._free_inodes

    def _count_free_blocks(self):
        # O(1) cached free data blk count
        return self._free_blocks

    def _alloc_inode(self):
        # next-fit byte-skipping scan for free inode, marks used & returns num
        if self._free_inodes <= 0:
            raise FSError("no free inodes")
        base = INODE_BITMAP_BLOCK * BLOCK_SIZE
        start_idx = self._next_inode_hint
        for offset in range(NUM_INODES):
            i = (start_idx + offset) % NUM_INODES
            # fast byte-level skip when aligned & all 8 bits used
            if (i & 7) == 0 and self.disk[base + (i >> 3)] == 0xFF:
                continue
            if self._get_bit(INODE_BITMAP_BLOCK, i) == 0:
                self._set_bit(INODE_BITMAP_BLOCK, i, 1)
                self._free_inodes -= 1
                self._next_inode_hint = (i + 1) % NUM_INODES
                return i
        raise FSError("no free inodes")

    def _free_inode(self, inode_num):
        # marks inode free in bitmap, updates cache, wipes 64B slot
        if self._get_bit(INODE_BITMAP_BLOCK, inode_num) == 1:
            self._set_bit(INODE_BITMAP_BLOCK, inode_num, 0)
            self._free_inodes += 1
            if inode_num < self._next_inode_hint:
                self._next_inode_hint = inode_num
        off = self._inode_offset(inode_num)
        self.disk[off:off + INODE_SIZE] = ZERO_INODE
        self._dirty = True

    def _alloc_block(self):
        # next-fit scan over data blks (19..255), marks used & zeroes blk
        if self._free_blocks <= 0:
            raise FSError("disk full")
        span = NUM_DATA_BLOCKS
        rel_start = self._next_block_hint - DATA_BLOCK_START
        base = DATA_BITMAP_BLOCK * BLOCK_SIZE
        for offset in range(span):
            b = DATA_BLOCK_START + ((rel_start + offset) % span)
            if (b & 7) == 0 and self.disk[base + (b >> 3)] == 0xFF:
                continue
            if self._get_bit(DATA_BITMAP_BLOCK, b) == 0:
                self._set_bit(DATA_BITMAP_BLOCK, b, 1)
                self._free_blocks -= 1
                self._next_block_hint = DATA_BLOCK_START + ((b - DATA_BLOCK_START + 1) % span)
                start = b * BLOCK_SIZE
                self.disk[start:start + BLOCK_SIZE] = ZERO_BLOCK
                return b
        raise FSError("disk full")

    def _free_block(self, block_num):
        # clears data bitmap bit for blk & updates free cache
        if block_num < DATA_BLOCK_START or block_num >= NUM_BLOCKS:
            return
        if self._get_bit(DATA_BITMAP_BLOCK, block_num) == 1:
            self._set_bit(DATA_BITMAP_BLOCK, block_num, 0)
            self._free_blocks += 1
            if block_num < self._next_block_hint:
                self._next_block_hint = block_num

    # ==========================================================
    # inode + indirect ptr helpers
    # ==========================================================

    def _inode_offset(self, inode_num):
        # computes byte offset of inode n in self.disk
        blk = INODE_TABLE_START + (inode_num // INODES_PER_BLOCK)
        slot = inode_num % INODES_PER_BLOCK
        return (blk * BLOCK_SIZE) + (slot * INODE_SIZE)

    def _read_inode(self, inode_num):
        # unpacks 64B inode from disk into dict
        off = self._inode_offset(inode_num)
        vals = INODE_STRUCT.unpack_from(self.disk, off)
        return {
            "type": vals[0],
            "size": vals[1],
            "direct": list(vals[2:12]),
            "indirect": vals[12],
        }

    def _write_inode(self, inode_num, inode_type, size, direct, indirect):
        # packs inode fields back into its 64B disk slot
        d = list(direct[:NUM_DIRECT])
        if len(d) < NUM_DIRECT:
            d.extend([0] * (NUM_DIRECT - len(d)))
        off = self._inode_offset(inode_num)
        self.disk[off:off + INODE_SIZE] = ZERO_INODE
        INODE_STRUCT.pack_into(self.disk, off, inode_type, size, *d, indirect)
        self._dirty = True

    def _read_indirect_block(self, block_num):
        # reads 64 uint32 blk ptrs from indirect blk
        start = block_num * BLOCK_SIZE
        return list(INDIRECT_STRUCT.unpack_from(self.disk, start))

    def _write_indirect_block(self, block_num, pointers):
        # packs up to 64 ptrs (0-padded) into indirect blk
        padded = list(pointers[:POINTERS_PER_BLOCK])
        if len(padded) < POINTERS_PER_BLOCK:
            padded.extend([0] * (POINTERS_PER_BLOCK - len(padded)))
        start = block_num * BLOCK_SIZE
        INDIRECT_STRUCT.pack_into(self.disk, start, *padded)
        self._dirty = True

    def _get_data_blocks(self, inode):
        # returns ordered list of allocated data blks (direct + indirect)
        blocks = [b for b in inode["direct"] if b != 0]
        if inode["indirect"] != 0:
            ind_ptrs = self._read_indirect_block(inode["indirect"])
            blocks.extend(b for b in ind_ptrs if b != 0)
        return blocks

    def _count_inode_total_blocks(self, inode):
        # counts data blks + 1 if indirect ptr blk exists
        total = len(self._get_data_blocks(inode))
        if inode["indirect"] != 0:
            total += 1
        return total

    def _free_inode_blocks(self, inode):
        # frees direct blks, indirect data blks, and indirect ptr blk
        for b in inode["direct"]:
            if b != 0:
                self._free_block(b)
        if inode["indirect"] != 0:
            for b in self._read_indirect_block(inode["indirect"]):
                if b != 0:
                    self._free_block(b)
            self._free_block(inode["indirect"])

    # ==========================================================
    # dir + path helpers
    # ==========================================================

    def _read_dir_entries(self, dir_inode_num):
        # scans dir blks, returns list of (name, child_inode) skipping empty slots
        inode = self._read_inode(dir_inode_num)
        entries = []
        for blk in self._get_data_blocks(inode):
            blk_off = blk * BLOCK_SIZE
            for slot in range(ENTRIES_PER_BLOCK):
                off = blk_off + slot * DIR_ENTRY_SIZE
                raw_name, child_ino = DIR_ENTRY_STRUCT.unpack_from(self.disk, off)
                if raw_name == ZERO_NAME:
                    continue
                name_bytes = raw_name.rstrip(b"\x00")
                if name_bytes:
                    entries.append((name_bytes.decode("utf-8"), child_ino))
        return entries

    def _find_dir_entry(self, dir_inode_num, name):
        # fast direct scan comparing raw padded bytes w/o decoding every entry
        name_bytes = name.encode("utf-8")
        if len(name_bytes) > MAX_NAME_LEN:
            return None
        target = name_bytes.ljust(MAX_NAME_LEN, b"\x00")
        inode = self._read_inode(dir_inode_num)
        for blk in self._get_data_blocks(inode):
            blk_off = blk * BLOCK_SIZE
            for slot in range(ENTRIES_PER_BLOCK):
                off = blk_off + slot * DIR_ENTRY_SIZE
                if self.disk[off:off + MAX_NAME_LEN] == target:
                    _, child_ino = DIR_ENTRY_STRUCT.unpack_from(self.disk, off)
                    return child_ino
        return None

    def _dir_extra_blocks_for_insert(self, dir_inode_num):
        # returns # of new blks (0, 1, or 2) dir needs to fit 1 more entry
        inode = self._read_inode(dir_inode_num)
        blocks = self._get_data_blocks(inode)
        for blk in blocks:
            blk_off = blk * BLOCK_SIZE
            for slot in range(ENTRIES_PER_BLOCK):
                off = blk_off + slot * DIR_ENTRY_SIZE
                if self.disk[off:off + MAX_NAME_LEN] == ZERO_NAME:
                    return 0
        if len(blocks) < NUM_DIRECT:
            return 1
        elif len(blocks) == NUM_DIRECT and inode["indirect"] == 0:
            return 2
        elif len(blocks) < MAX_FILE_BLOCKS:
            return 1
        raise FSError("directory full")

    def _add_dir_entry(self, dir_inode_num, name, child_inode_num):
        # writes (name, child_ino) into 1st empty slot, growing dir if full
        name_bytes = name.encode("utf-8")
        if len(name_bytes) == 0 or len(name_bytes) > MAX_NAME_LEN:
            raise FSError("name too long")

        inode = self._read_inode(dir_inode_num)
        blocks = self._get_data_blocks(inode)
        packed = DIR_ENTRY_STRUCT.pack(name_bytes, child_inode_num)

        for blk in blocks:
            blk_off = blk * BLOCK_SIZE
            for slot in range(ENTRIES_PER_BLOCK):
                off = blk_off + slot * DIR_ENTRY_SIZE
                if self.disk[off:off + MAX_NAME_LEN] == ZERO_NAME:
                    self.disk[off:off + DIR_ENTRY_SIZE] = packed
                    self._write_inode(
                        dir_inode_num, TYPE_DIR, inode["size"] + DIR_ENTRY_SIZE,
                        inode["direct"], inode["indirect"]
                    )
                    return

        # all slots full -> alloc new data blk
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

        disk_off = new_blk * BLOCK_SIZE
        self.disk[disk_off:disk_off + DIR_ENTRY_SIZE] = packed
        self._write_inode(dir_inode_num, TYPE_DIR, inode["size"] + DIR_ENTRY_SIZE, direct, indirect)

    def _remove_dir_entry(self, dir_inode_num, name):
        # clears matching dir slot to all 0s
        name_bytes = name.encode("utf-8")
        if len(name_bytes) > MAX_NAME_LEN:
            raise FSError("not found")
        target = name_bytes.ljust(MAX_NAME_LEN, b"\x00")
        inode = self._read_inode(dir_inode_num)
        for blk in self._get_data_blocks(inode):
            blk_off = blk * BLOCK_SIZE
            for slot in range(ENTRIES_PER_BLOCK):
                off = blk_off + slot * DIR_ENTRY_SIZE
                if self.disk[off:off + MAX_NAME_LEN] == target:
                    self.disk[off:off + DIR_ENTRY_SIZE] = ZERO_DIR_ENTRY
                    new_size = max(0, inode["size"] - DIR_ENTRY_SIZE)
                    self._write_inode(dir_inode_num, TYPE_DIR, new_size, inode["direct"], inode["indirect"])
                    return
        raise FSError("not found")

    def _split_path(self, path):
        # splits abs path "/etc//history" -> ["etc", "history"]
        if not isinstance(path, str) or len(path) == 0 or path[0] != "/":
            raise FSError("invalid path")
        return [p for p in path.split("/") if p]

    def _resolve_path(self, path):
        # walks from root inode down path & returns target inode num
        curr = ROOT_INODE
        for name in self._split_path(path):
            inode = self._read_inode(curr)
            if inode["type"] != TYPE_DIR:
                raise FSError("not a directory")
            nxt = self._find_dir_entry(curr, name)
            if nxt is None:
                raise FSError("not found")
            curr = nxt
        return curr

    def _resolve_parent(self, path):
        # walks to parent dir & returns (parent_inode_num, leaf_name)
        parts = self._split_path(path)
        if not parts:
            raise FSError("invalid path")
        curr = ROOT_INODE
        for name in parts[:-1]:
            inode = self._read_inode(curr)
            if inode["type"] != TYPE_DIR:
                raise FSError("not a directory")
            nxt = self._find_dir_entry(curr, name)
            if nxt is None:
                raise FSError("not found")
            curr = nxt
        if self._read_inode(curr)["type"] != TYPE_DIR:
            raise FSError("not a directory")
        final_name = parts[-1]
        if len(final_name.encode("utf-8")) > MAX_NAME_LEN:
            raise FSError("name too long")
        return curr, final_name

    # ==========================================================
    # public fs ops (every public method acquires self._lock)
    # ==========================================================

    def mkfs(self):
        # formats fresh disk: superblk, reserved blks 0..18, root /
        with self._lock:
            self.disk = bytearray(DISK_SIZE)
            sb = SUPERBLOCK_STRUCT.pack(
                SUPERBLOCK_MAGIC,
                BLOCK_SIZE,
                NUM_BLOCKS,
                NUM_INODES,
                INODE_BITMAP_BLOCK,
                DATA_BITMAP_BLOCK,
                INODE_TABLE_START,
                DATA_BLOCK_START,
            )
            self._write_block(SUPERBLOCK_BLOCK, sb)
            for b in range(DATA_BLOCK_START):
                self._set_bit(DATA_BITMAP_BLOCK, b, 1)

            self._free_inodes = NUM_INODES
            self._free_blocks = NUM_DATA_BLOCKS
            self._next_inode_hint = 0
            self._next_block_hint = DATA_BLOCK_START

            root_ino = self._alloc_inode()
            root_blk = self._alloc_block()
            direct = [0] * NUM_DIRECT
            direct[0] = root_blk
            self._write_inode(root_ino, TYPE_DIR, 0, direct, 0)
            self._dirty = True

    def exists(self, path):
        # returns True if path exists in ToyFS, else False
        with self._lock:
            try:
                self._resolve_path(path)
                return True
            except FSError:
                return False

    def mkdir(self, path):
        # creates new dir after validating space atomically
        with self._lock:
            parent_ino, name = self._resolve_parent(path)
            if self._find_dir_entry(parent_ino, name) is not None:
                raise FSError("exists")
            if self._count_free_inodes() < 1:
                raise FSError("no free inodes")
            blocks_needed = 1 + self._dir_extra_blocks_for_insert(parent_ino)
            if self._count_free_blocks() < blocks_needed:
                raise FSError("disk full")

            new_ino = self._alloc_inode()
            new_blk = self._alloc_block()
            direct = [0] * NUM_DIRECT
            direct[0] = new_blk
            self._write_inode(new_ino, TYPE_DIR, 0, direct, 0)
            self._add_dir_entry(parent_ino, name, new_ino)

    def ls(self, path):
        # lists entries in dir as [(name, size)], dirs get trailing "/"
        with self._lock:
            dir_ino = self._resolve_path(path)
            if self._read_inode(dir_ino)["type"] != TYPE_DIR:
                raise FSError("not a directory")
            result = []
            for name, child_ino in self._read_dir_entries(dir_ino):
                child = self._read_inode(child_ino)
                if child["type"] == TYPE_DIR:
                    result.append((name + "/", 0))
                else:
                    result.append((name, child["size"]))
            return result

    def write(self, path, data):
        # creates or overwrites file; checks space before mutating disk
        with self._lock:
            if isinstance(data, str):
                data_bytes = data.encode("utf-8")
            elif isinstance(data, (bytes, bytearray)):
                data_bytes = bytes(data)
            else:
                raise FSError("data must be str or bytes")

            size = len(data_bytes)
            if size > MAX_FILE_SIZE:
                raise FSError("file too large")

            parent_ino, name = self._resolve_parent(path)
            existing_ino = self._find_dir_entry(parent_ino, name)

            num_data_needed = 0 if size == 0 else (size + BLOCK_SIZE - 1) // BLOCK_SIZE
            need_indirect = num_data_needed > NUM_DIRECT
            total_file_blocks = num_data_needed + (1 if need_indirect else 0)

            if existing_ino is not None:
                old_inode = self._read_inode(existing_ino)
                if old_inode["type"] == TYPE_DIR:
                    raise FSError("is a directory")
                if (self._count_free_blocks() + self._count_inode_total_blocks(old_inode)) < total_file_blocks:
                    raise FSError("disk full")
            else:
                if self._count_free_inodes() < 1:
                    raise FSError("no free inodes")
                parent_extra = self._dir_extra_blocks_for_insert(parent_ino)
                if self._count_free_blocks() < (total_file_blocks + parent_extra):
                    raise FSError("disk full")

            if existing_ino is not None:
                file_ino = existing_ino
                self._free_inode_blocks(self._read_inode(file_ino))
            else:
                file_ino = self._alloc_inode()

            allocated_data = [self._alloc_block() for _ in range(num_data_needed)]
            direct = [0] * NUM_DIRECT
            indirect_blk = 0
            indirect_ptrs = []

            for i, b in enumerate(allocated_data):
                if i < NUM_DIRECT:
                    direct[i] = b
                else:
                    indirect_ptrs.append(b)

            if need_indirect:
                indirect_blk = self._alloc_block()
                self._write_indirect_block(indirect_blk, indirect_ptrs)

            for i, b in enumerate(allocated_data):
                chunk = data_bytes[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE]
                self._write_block(b, chunk)

            self._write_inode(file_ino, TYPE_FILE, size, direct, indirect_blk)
            if existing_ino is None:
                self._add_dir_entry(parent_ino, name, file_ino)

    def append(self, path, data):
        # O(delta) tail-block append; avoids freeing/rewriting existing blks on logs/history
        if isinstance(data, str):
            chunk_bytes = data.encode("utf-8")
        elif isinstance(data, (bytes, bytearray)):
            chunk_bytes = bytes(data)
        else:
            raise FSError("data must be str or bytes")

        if not chunk_bytes:
            return

        with self._lock:
            parent_ino, name = self._resolve_parent(path)
            ino = self._find_dir_entry(parent_ino, name)
            if ino is None:
                # file doesn't exist yet -> delegate to unlocked creation via write
                pass
            else:
                inode = self._read_inode(ino)
                if inode["type"] == TYPE_DIR:
                    raise FSError("is a directory")
                old_size = inode["size"]
                new_size = old_size + len(chunk_bytes)
                if new_size > MAX_FILE_SIZE:
                    raise FSError("file too large")

                old_blks = self._get_data_blocks(inode)
                old_num_blks = len(old_blks)
                new_num_blks = (new_size + BLOCK_SIZE - 1) // BLOCK_SIZE
                add_data_blks = new_num_blks - old_num_blks
                need_new_indirect = (inode["indirect"] == 0 and new_num_blks > NUM_DIRECT)
                extra_needed = add_data_blks + (1 if need_new_indirect else 0)

                if self._count_free_blocks() < extra_needed:
                    raise FSError("disk full")

                direct = inode["direct"]
                indirect_blk = inode["indirect"]
                ind_ptrs = self._read_indirect_block(indirect_blk) if indirect_blk != 0 else []

                # 1. fill leftover space in last existing blk if partially full
                pos = 0
                tail_off = old_size % BLOCK_SIZE
                if tail_off != 0 and old_blks:
                    last_blk = old_blks[-1]
                    room = BLOCK_SIZE - tail_off
                    take = min(room, len(chunk_bytes))
                    disk_off = last_blk * BLOCK_SIZE + tail_off
                    self.disk[disk_off:disk_off + take] = chunk_bytes[:take]
                    pos += take
                    self._dirty = True

                # 2. alloc only newly required tail blks
                new_blks = [self._alloc_block() for _ in range(add_data_blks)]
                if need_new_indirect:
                    indirect_blk = self._alloc_block()
                    ind_ptrs = [0] * POINTERS_PER_BLOCK

                cur_idx = old_num_blks
                for b in new_blks:
                    slice_data = chunk_bytes[pos:pos + BLOCK_SIZE]
                    self._write_block(b, slice_data)
                    pos += len(slice_data)
                    if cur_idx < NUM_DIRECT:
                        direct[cur_idx] = b
                    else:
                        ind_ptrs[cur_idx - NUM_DIRECT] = b
                    cur_idx += 1

                if indirect_blk != 0 and (need_new_indirect or new_num_blks > NUM_DIRECT):
                    self._write_indirect_block(indirect_blk, ind_ptrs)

                self._write_inode(ino, TYPE_FILE, new_size, direct, indirect_blk)
                return

        # file didn't exist -> create via write()
        self.write(path, chunk_bytes)

    def read(self, path):
        # reads file bytes across direct+indirect blks, trimmed to exact size
        with self._lock:
            ino = self._resolve_path(path)
            inode = self._read_inode(ino)
            if inode["type"] != TYPE_FILE:
                raise FSError("is a directory")
            blocks = self._get_data_blocks(inode)
            buf = bytearray()
            for blk in blocks:
                start = blk * BLOCK_SIZE
                buf.extend(self.disk[start:start + BLOCK_SIZE])
            return bytes(buf[:inode["size"]])

    def rm(self, path):
        # deletes file or empty dir, frees blks + inode + parent entry
        with self._lock:
            if not self._split_path(path):
                raise FSError("cannot remove root")
            parent_ino, name = self._resolve_parent(path)
            target_ino = self._find_dir_entry(parent_ino, name)
            if target_ino is None:
                raise FSError("not found")
            target_inode = self._read_inode(target_ino)
            if target_inode["type"] == TYPE_DIR and self._read_dir_entries(target_ino):
                raise FSError("directory not empty")

            self._free_inode_blocks(target_inode)
            self._free_inode(target_ino)
            self._remove_dir_entry(parent_ino, name)

    def stat(self, path):
        # returns metadata dict for file or dir
        with self._lock:
            ino = self._resolve_path(path)
            inode = self._read_inode(ino)
            data_blocks = self._get_data_blocks(inode)
            indirect_blk = inode["indirect"]
            return {
                "inode": ino,
                "type": "dir" if inode["type"] == TYPE_DIR else "file",
                "size": inode["size"],
                "data_blocks": data_blocks,
                "indirect_block": indirect_blk,
                "total_blocks": len(data_blocks) + (1 if indirect_blk != 0 else 0),
            }

    def fsstat(self):
        # returns live inode/blk/file/dir usage counters
        with self._lock:
            files = 0
            dirs = 0
            for i in range(NUM_INODES):
                if self._get_bit(INODE_BITMAP_BLOCK, i) == 1:
                    t = self.disk[self._inode_offset(i)]
                    if t == TYPE_FILE:
                        files += 1
                    elif t == TYPE_DIR:
                        dirs += 1
            inodes_used = NUM_INODES - self._free_inodes
            blocks_used = NUM_DATA_BLOCKS - self._free_blocks
            return {
                "inodes_used": inodes_used,
                "inodes_total": NUM_INODES,
                "blocks_used": blocks_used,
                "blocks_free": self._free_blocks,
                "blocks_total": NUM_DATA_BLOCKS,
                "files": files,
                "dirs": dirs,
            }

    def save(self, image_path, force=False):
        # atomic write-to-tmp + os.replace() to prevent corrupting disk img on crash
        with self._lock:
            if not force and not self._dirty and os.path.exists(image_path):
                return
            tmp_path = image_path + ".tmp"
            try:
                with open(tmp_path, "wb") as f:
                    f.write(self.disk)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, image_path)
                self._dirty = False
            except OSError as e:
                if os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass
                raise FSError("save failed: " + str(e))

    def load(self, image_path):
        # loads disk img, validates size & superblock magic, syncs free caches
        with self._lock:
            try:
                with open(image_path, "rb") as f:
                    raw = f.read()
            except OSError as e:
                raise FSError("load failed: " + str(e))

            if len(raw) != DISK_SIZE:
                raise FSError("corrupt image: wrong size")

            sb_vals = SUPERBLOCK_STRUCT.unpack_from(raw, 0)
            if sb_vals[0] != SUPERBLOCK_MAGIC:
                raise FSError("corrupt image: bad magic")
            if sb_vals[1] != BLOCK_SIZE or sb_vals[2] != NUM_BLOCKS or sb_vals[3] != NUM_INODES:
                raise FSError("corrupt image: mismatched parameters")

            self.disk = bytearray(raw)
            self._sync_caches()
            self._dirty = False

    def check_consistency(self):
        # fsck-style BFS check verifying bitmaps, inodes, and dir tree match
        with self._lock:
            errors = []
            for b in range(DATA_BLOCK_START):
                if self._get_bit(DATA_BITMAP_BLOCK, b) != 1:
                    errors.append(f"metadata block {b} not marked used")

            reachable_inodes = {ROOT_INODE}
            queue = deque([ROOT_INODE])

            while queue:
                curr = queue.popleft()
                if self._get_bit(INODE_BITMAP_BLOCK, curr) != 1:
                    errors.append(f"reachable inode {curr} marked free in bitmap")
                inode = self._read_inode(curr)
                if inode["type"] == TYPE_DIR:
                    for _, child_ino in self._read_dir_entries(curr):
                        if child_ino < 0 or child_ino >= NUM_INODES:
                            errors.append(f"invalid child inode {child_ino}")
                            continue
                        if child_ino in reachable_inodes:
                            errors.append(f"inode {child_ino} referenced more than once")
                        else:
                            reachable_inodes.add(child_ino)
                            queue.append(child_ino)

            for i in range(NUM_INODES):
                if self._get_bit(INODE_BITMAP_BLOCK, i) == 1 and i not in reachable_inodes:
                    errors.append(f"leaked inode {i}")

            referenced_blocks = set()
            for ino_num in reachable_inodes:
                inode = self._read_inode(ino_num)
                owned = [b for b in inode["direct"] if b != 0]
                if inode["indirect"] != 0:
                    owned.append(inode["indirect"])
                    owned.extend(b for b in self._read_indirect_block(inode["indirect"]) if b != 0)
                for b in owned:
                    if b < DATA_BLOCK_START or b >= NUM_BLOCKS:
                        errors.append(f"inode {ino_num} points to invalid block {b}")
                    elif b in referenced_blocks:
                        errors.append(f"block {b} referenced by multiple inodes")
                    else:
                        referenced_blocks.add(b)

            for b in range(DATA_BLOCK_START, NUM_BLOCKS):
                bit = self._get_bit(DATA_BITMAP_BLOCK, b)
                if b in referenced_blocks and bit == 0:
                    errors.append(f"block {b} used by inode but free in bitmap")
                if b not in referenced_blocks and bit == 1:
                    errors.append(f"leaked data block {b}")

            return errors


def print_fsstat(fs):
    # prints fsstat summary in CLI format
    s = fs.fsstat()
    print(
        f"inodes {s['inodes_used']}/{s['inodes_total']} used   "
        f"data blocks {s['blocks_used']}/{s['blocks_total']} used "
        f"(free {s['blocks_free']})   files {s['files']}  dirs {s['dirs']}"
    )


def run_cli(fs, default_image="disk.img"):
    # standalone HW6 fs> REPL
    while True:
        try:
            line = input("fs> ")
        except (EOFError, KeyboardInterrupt):
            print()
            break
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 2)
        cmd = parts[0]
        try:
            if cmd in ("exit", "quit"):
                break
            elif cmd == "mkfs":
                fs.mkfs()
            elif cmd == "mkdir" and len(parts) >= 2:
                fs.mkdir(parts[1])
            elif cmd == "ls":
                for name, sz in fs.ls(parts[1] if len(parts) >= 2 else "/"):
                    print(name.ljust(16) + str(sz))
            elif cmd == "write" and len(parts) >= 2:
                fs.write(parts[1], (parts[2] if len(parts) == 3 else "").encode("utf-8"))
            elif cmd == "append" and len(parts) >= 3:
                fs.append(parts[1], (parts[2] + "\n").encode("utf-8"))
            elif cmd == "cat" and len(parts) >= 2:
                print(fs.read(parts[1]).decode("utf-8", errors="replace"))
            elif cmd == "rm" and len(parts) >= 2:
                fs.rm(parts[1])
            elif cmd == "stat" and len(parts) >= 2:
                st = fs.stat(parts[1])
                print(f"inode {st['inode']}  {st['type']}  size {st['size']}  blocks {st['total_blocks']}")
            elif cmd == "fsstat":
                print_fsstat(fs)
            elif cmd == "save":
                img = parts[1] if len(parts) >= 2 else default_image
                fs.save(img, force=True)
                print("saved to " + img)
            elif cmd == "load":
                img = parts[1] if len(parts) >= 2 else default_image
                fs.load(img)
                print("loaded from " + img)
            elif cmd == "check":
                errs = fs.check_consistency()
                print("ok: file system is consistent" if not errs else "\n".join(errs))
            elif cmd == "help":
                print("commands: mkfs, mkdir, ls, write, append, cat, rm, stat, fsstat, save, load, check, exit")
            else:
                print("error: unknown command or missing args")
        except FSError as e:
            print("error: " + str(e))


if __name__ == "__main__":
    img_path = sys.argv[1] if len(sys.argv) >= 2 else None
    run_cli(ToyFS(img_path), img_path or "disk.img")

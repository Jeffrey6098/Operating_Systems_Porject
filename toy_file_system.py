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
        # init lock + raw 64KB disk buf; loads img if exists else formats
        self._lock = threading.Lock()
        self.disk = bytearray(DISK_SIZE)
        if image_path is not None and os.path.exists(image_path):
            self.load(image_path)
        else:
            self.mkfs()

    def _read_block(self, block_num):
        # reads 256B blk from disk
        start = block_num * BLOCK_SIZE
        return bytes(self.disk[start:start + BLOCK_SIZE])

    def _write_block(self, block_num, data):
        # writes bytes into blk w/ zero padding
        if len(data) > BLOCK_SIZE:
            raise FSError("block write overflow")
        if len(data) < BLOCK_SIZE:
            data = data + (b"\x00" * (BLOCK_SIZE - len(data)))
        start = block_num * BLOCK_SIZE
        self.disk[start:start + BLOCK_SIZE] = data

    def _get_bit(self, bitmap_block, index):
        # returns 0 or 1 at bit idx
        byte_pos = bitmap_block * BLOCK_SIZE + (index // 8)
        mask = 1 << (index % 8)
        return 1 if (self.disk[byte_pos] & mask) != 0 else 0

    def _set_bit(self, bitmap_block, index, value):
        # flips bit in bitmap blk
        byte_pos = bitmap_block * BLOCK_SIZE + (index // 8)
        mask = 1 << (index % 8)
        if value == 1:
            self.disk[byte_pos] |= mask
        else:
            self.disk[byte_pos] &= (~mask & 0xFF)

    def _inode_offset(self, inode_num):
        # byte offset of inode n
        blk = INODE_TABLE_START + (inode_num // INODES_PER_BLOCK)
        slot = inode_num % INODES_PER_BLOCK
        return (blk * BLOCK_SIZE) + (slot * INODE_SIZE)

    def _alloc_inode(self):
        # linear scan for 1st free inode
        for i in range(NUM_INODES):
            if self._get_bit(INODE_BITMAP_BLOCK, i) == 0:
                self._set_bit(INODE_BITMAP_BLOCK, i, 1)
                return i
        raise FSError("no free inodes")

    def _alloc_block(self):
        # linear scan for 1st free data blk
        for b in range(DATA_BLOCK_START, NUM_BLOCKS):
            if self._get_bit(DATA_BITMAP_BLOCK, b) == 0:
                self._set_bit(DATA_BITMAP_BLOCK, b, 1)
                self._write_block(b, b"\x00" * BLOCK_SIZE)
                return b
        raise FSError("disk full")

    def _read_inode(self, inode_num):
        # unpacks 64B inode
        off = self._inode_offset(inode_num)
        vals = struct.unpack_from(INODE_FMT, self.disk, off)
        return {"type": vals[0], "size": vals[1], "direct": list(vals[2:12]), "indirect": vals[12]}

    def _write_inode(self, inode_num, inode_type, size, direct, indirect):
        # packs 64B inode into table
        d = (list(direct) + [0] * NUM_DIRECT)[:NUM_DIRECT]
        off = self._inode_offset(inode_num)
        self.disk[off:off + INODE_SIZE] = b"\x00" * INODE_SIZE
        struct.pack_into(INODE_FMT, self.disk, off, inode_type, size, *d, indirect)

    def mkfs(self):
        # formats blank disk w/ superblock + root dir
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

    def mkdir(self, path):
        # TODO: wire full path resolution & dir creation from HW6
        raise NotImplementedError("mkdir WIP")

    def ls(self, path):
        # TODO: list dir entries
        raise NotImplementedError("ls WIP")

    def write(self, path, data):
        # TODO: file write + indirect block support
        raise NotImplementedError("write WIP")

    def read(self, path):
        # TODO: read direct + indirect blocks
        raise NotImplementedError("read WIP")

    def rm(self, path):
        # TODO: free file/dir + inode + blocks
        raise NotImplementedError("rm WIP")

    def fsstat(self):
        # basic inode/block counter snapshot
        with self._lock:
            inodes_used = sum(self._get_bit(INODE_BITMAP_BLOCK, i) for i in range(NUM_INODES))
            blocks_used = sum(self._get_bit(DATA_BITMAP_BLOCK, b) for b in range(DATA_BLOCK_START, NUM_BLOCKS))
            return {
                "inodes_used": inodes_used,
                "inodes_total": NUM_INODES,
                "blocks_used": blocks_used,
                "blocks_free": NUM_DATA_BLOCKS - blocks_used,
                "blocks_total": NUM_DATA_BLOCKS,
                "files": 0,
                "dirs": 1,
            }

    def save(self, image_path):
        # writes raw disk img to host
        with self._lock:
            with open(image_path, "wb") as f:
                f.write(self.disk)

    def load(self, image_path):
        # loads raw disk img from host
        with self._lock:
            with open(image_path, "rb") as f:
                raw = f.read()
            if len(raw) != DISK_SIZE:
                raise FSError("corrupt image: wrong size")
            self.disk = bytearray(raw)

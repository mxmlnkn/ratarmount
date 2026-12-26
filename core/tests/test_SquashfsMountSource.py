# pylint: disable=wrong-import-order
# pylint: disable=wrong-import-position
# pylint: disable=protected-access

import importlib
import io
import os
import stat
import struct
import sys
import threading
import types

import pytest
from helpers import copy_test_file

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from ratarmountcore.formats import find_squashfs_offset
from ratarmountcore.mountsource.formats.squashfs import SquashFSFile, SquashFSMountSource

compressionsToTest = []
if importlib.util.find_spec('PySquashfsImage'):
    compressionsToTest = ['no-compression', 'gzip', 'lzma', 'xz']
    if importlib.util.find_spec('lz4') is not None:
        compressionsToTest.append('lz4')
    if importlib.util.find_spec('lzo') is not None:
        compressionsToTest.append('lzo')
    if importlib.util.find_spec('zstandard') is not None:
        compressionsToTest.append('zstd')


def test_seek_negative_offset_is_clamped():
    class FakeImage:
        _sblk = types.SimpleNamespace(block_size=4)
        _lock = threading.RLock()

        def _read_block_list(self, start, offset, blocks):
            return []

    inode = types.SimpleNamespace(
        data=10,
        blocks=0,
        frag_bytes=0,
        start=0,
        block_start=0,
        block_offset=0,
        fragment=0,
        offset=0,
    )
    file = SquashFSFile(FakeImage(), inode)

    assert file.seek(-1) == 0
    assert file.tell() == 0
    assert file.seek(-100) == 0
    assert file.seek(5) == 5
    assert file.seek(-100, io.SEEK_CUR) == 0
    assert file.seek(-100, io.SEEK_END) == 0
    assert file.seek(5) == 5
    with pytest.raises(ValueError, match='Invalid whence'):
        file.seek(0, 42)
    assert file.tell() == 5


class _FakeSquashfsEntry:
    def __init__(
        self,
        mode: int,
        path: str,
        is_dir: bool = False,
        is_symlink: bool = False,
        is_file: bool = True,
        linkname: str = '',
        size: int = 0,
        time: int = 0,
    ):
        self.mode = mode
        self.path = path
        self.is_dir = is_dir
        self.is_symlink = is_symlink
        self.is_file = is_file
        self.linkname = linkname
        self.size = size
        self.time = time

    def readlink(self) -> str:
        return self.linkname


def test_convert_to_row_preserves_inode_type():
    mountSource = object.__new__(SquashFSMountSource)
    mountSource.transform = lambda path: path

    fifo = _FakeSquashfsEntry(stat.S_IFIFO | 0o644, '/fifo', is_file=False)
    regular = _FakeSquashfsEntry(0o644, '/regular')
    directory = _FakeSquashfsEntry(0o755, '/directory', is_dir=True, is_file=False)
    symlink = _FakeSquashfsEntry(stat.S_IFLNK | 0o777, '/symlink', is_symlink=True, is_file=False, linkname='target')

    assert stat.S_IFMT(mountSource._convert_to_row(0, fifo)[6]) == stat.S_IFIFO
    assert stat.S_ISREG(mountSource._convert_to_row(0, regular)[6])
    assert stat.S_ISDIR(mountSource._convert_to_row(0, directory)[6])
    assert stat.S_ISLNK(mountSource._convert_to_row(0, symlink)[6])


class TestSquashfsMountSource:
    @staticmethod
    def test_find_magic_bytes():
        assert find_squashfs_offset(io.BytesIO()) < 0
        assert find_squashfs_offset(io.BytesIO(b"")) < 0
        assert find_squashfs_offset(io.BytesIO(b"a")) < 0
        assert find_squashfs_offset(io.BytesIO(b"ab")) < 0
        assert find_squashfs_offset(io.BytesIO(b"ab")) < 0
        assert find_squashfs_offset(io.BytesIO(b"foob")) < 0

        validHeader = b"hsqs" + struct.pack('<IIII', 0, 0, 4096, 0) + struct.pack('<HHHHHH', 0, 12, 0, 0, 4, 0)
        assert find_squashfs_offset(io.BytesIO(validHeader)) == 0
        assert find_squashfs_offset(io.BytesIO(b"0" + validHeader)) == 1
        assert find_squashfs_offset(io.BytesIO(b"0" * 1234 + validHeader)) == 1234
        assert find_squashfs_offset(io.BytesIO(b"0" * 1234 + validHeader + validHeader)) == 1234

        image = io.BytesIO(b"0" * 100 + validHeader)
        assert find_squashfs_offset(image) == 100

        image.seek(50)
        assert find_squashfs_offset(image) == 100
        assert image.tell() == 50

        image.seek(100)
        assert find_squashfs_offset(image) == 100
        assert image.tell() == 100

    @staticmethod
    @pytest.mark.parametrize('compression', compressionsToTest)
    def test_simple_usage(compression):
        with copy_test_file(f'folder-symlink.{compression}.squashfs') as path, SquashFSMountSource(path) as mountSource:
            with open(path, 'rb') as file:
                assert find_squashfs_offset(file) == 0

            for folder in ['/', '/foo', '/foo/fighter']:
                fileInfo = mountSource.lookup(folder)
                assert fileInfo, folder
                assert stat.S_ISDIR(fileInfo.mode)

                assert mountSource.versions(folder) == 1
                assert mountSource.list(folder)

            for filePath in ['/foo/fighter/ufo']:
                fileInfo = mountSource.lookup(filePath)
                assert fileInfo, filePath
                assert not stat.S_ISDIR(fileInfo.mode)

                assert mountSource.versions(filePath) == 1
                assert not mountSource.list(filePath)

                with mountSource.open(mountSource.lookup(filePath)) as file:
                    assert file.read(1) == b'i'
                    assert file.read(5) == b'riya\n'

                with mountSource.open(mountSource.lookup(filePath)) as file:
                    assert file.read() == b'iriya\n'
                    assert file.seek(0) == 0
                    assert file.read() == b'iriya\n'
                    assert file.seek(1) == 1
                    assert file.read() == b'riya\n'
                    assert file.seek(5) == 5
                    assert file.read() == b'\n'
                    assert file.seek(6) == 6
                    assert file.tell() == 6
                    assert file.read() == b''
                    assert file.tell() == 6
                    assert file.read(2) == b''
                    assert file.tell() == 6

            # Links are not resolved by the mount source but by FUSE, i.e., descending into a link to a folder
            # will not work. This behavior may change in the future.
            for linkPath in ['/foo/jet']:
                assert mountSource.lookup(linkPath)
                assert mountSource.versions(linkPath) == 1
                assert not mountSource.list(linkPath)
                fileInfo = mountSource.lookup(linkPath)
                assert fileInfo.linkname == 'fighter'

    @staticmethod
    @pytest.mark.parametrize('compression', compressionsToTest)
    def test_transform(compression):
        with (
            copy_test_file(f'folder-symlink.{compression}.squashfs') as path,
            SquashFSMountSource(path, transform=("(.)/(.)", r"\1_\2")) as mountSource,
        ):
            for folder in ['/', '/foo', '/foo_fighter']:
                fileInfo = mountSource.lookup(folder)
                assert fileInfo, folder
                assert stat.S_ISDIR(fileInfo.mode)
                assert mountSource.versions(folder) == 1

            for filePath in ['/foo_fighter_ufo']:
                fileInfo = mountSource.lookup(filePath)
                assert fileInfo, filePath
                assert not stat.S_ISDIR(fileInfo.mode)

                assert mountSource.versions(filePath) == 1
                assert not mountSource.list(filePath)

#!/usr/bin/env python3

# pylint: disable=wrong-import-order
# pylint: disable=wrong-import-position

import hashlib
import io
import os
import stat
import sys

import pytest
from helpers import find_test_file

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from ratarmountcore.mountsource.formats.ar import ARMountSource, _parse_ar_archive
from ratarmountcore.utils import RatarmountError

LLVM_19_AR_FILES = [
    ('/bar', b'foo\n'),
    ('/1bar', b'foo9\n'),
    ('/Datei enthält $Sonderzeichen\nZeichen!?', b'Oh no!\n'),
    ('/nested-file', b'nested\n'),
]

ARCHIVES = [
    (
        "ar-GNU.ar",
        [
            ('/bar', b'foo\n'),
            ('/1bar', b'foo9\n'),
            ('/zeros-32KiB', 'bb7df04e1b0a2570657527a7e108ae23'),
            ('/Datei enthält $Sonderzeichen\nZeichen!?', b'Oh no!\n'),
            ('/nested-file', b'nested\n'),
        ],
    ),
    (
        "ar-bsdtar.ar",
        [
            ('/bar', b'foo\n'),
            ('/1bar', b'foo9\n'),
            ('/zeros-32KiB', 'bb7df04e1b0a2570657527a7e108ae23'),
            ('/Datei enthält $Sonderzeichen\nZeichen!?', b'Oh no!\n'),
            ('/nested-file', b'nested\n'),
        ],
    ),
    ("ar-llvm-19-bsd.ar", LLVM_19_AR_FILES),
    ("ar-llvm-19-coff.ar", LLVM_19_AR_FILES),
    ("ar-llvm-19-gnu.ar", LLVM_19_AR_FILES),
    (
        "ar-llvm-19-darwin.ar",
        [
            # For some reason, this formats pads each file contents with newlines to 8 B!
            # There is NO reliable way to strip them out because the file might end with
            # one or more newlines originally.
            # Maybe it makes sense for binary object files for which this is intended for.
            # Libarchive, as tested with bsdtar -x is also not able to undo this padding.
            ('/bar', b'foo\n\n\n\n\n'),
            ('/1bar', b'foo9\n\n\n\n'),
            ('/Datei enthält $Sonderzeichen\nZeichen!?', b'Oh no!\n\n'),
            ('/nested-file', b'nested\n\n'),
        ],
    ),
    (
        "ar-llvm-19-thin.ar",
        [
            ('/0', 'bar'),
            ('/5', '1bar'),
            ('/11', 'Datei enthält $Sonderzeichen\nZeichen!?'),
            ('/52', 'folder/nested-file'),
        ],
    ),
    (
        "ar-GNU-truncated.ar",
        [
            ('/bar', b'foo\n'),
            ('/1bar', b'foo9\n'),
            # Truncated to 16 B. Note that there must be a trailing / and ä takes up 2 B!
            ('/Datei enthält ', b'Oh no!\n'),
            ('/nested-file', b'nested\n'),
        ],
    ),
    ("ar-GCC-main.a", [('/main.o', '9b1c420c2969e36f511eba7695aeccc4')]),
    (
        "testpkg_0.0.1_all.deb",
        [
            ('/debian-binary', b'2.0\n'),
            ('/control.tar.zst', 'b1b10fd98eb29cba3f57bac7444c93d5'),
            ('/data.tar.zst', '35fa0ecdda4a5d478554cd9f85bc767a'),
        ],
    ),
    (
        "ar-GNU-long-names.a",
        [
            ('/first_long_object_name.o', b'first\n'),
            ('/second_long_object_name.o', b'second\n'),
            ('/third_long_object_name.o', b'third\n'),
        ],
    ),
    (
        "ar-llvm-22-coff-long-names.ar",
        [
            ('/first_long_object_name.o', b'first\n'),
            ('/second_long_object_name.o', b'second\n'),
            ('/third_long_object_name.o', b'third\n'),
        ],
    ),
    (
        "ar-GCC-main.a",
        [
            ('/main.o', '9b1c420c2969e36f511eba7695aeccc4'),
        ],
    ),
]


@pytest.mark.parametrize("archive", ARCHIVES)
def test_ar_archives(archive):
    with ARMountSource(find_test_file(archive[0])) as mountSource:
        for folder in ['/']:
            fileInfo = mountSource.lookup(folder)
            assert fileInfo, folder
            assert stat.S_ISDIR(fileInfo.mode)

            assert mountSource.versions(folder) == 1
            assert mountSource.list(folder)

        for path, content in archive[1]:
            fileInfo = mountSource.lookup(path)
            assert fileInfo, path
            assert not stat.S_ISDIR(fileInfo.mode)

            assert mountSource.versions(path) == 1
            assert not mountSource.list(path)
            if stat.S_ISLNK(fileInfo.mode):
                assert fileInfo.linkname == content
            else:
                with mountSource.open(fileInfo) as file:
                    if isinstance(content, bytes):
                        assert file.read() == content
                    else:
                        assert hashlib.md5(file.read()).hexdigest() == content


def _ar_header(name: bytes, size: int) -> bytes:
    fields = (name, b'0', b'0', b'0', b'644', str(size).encode())
    return b''.join(field.ljust(width) for field, width in zip(fields, (16, 12, 6, 6, 8, 10))) + b'`\n'


@pytest.mark.parametrize("terminator", [b'/\n', b'\0'], ids=['gnu', 'coff'])
def test_multiple_long_names(terminator):
    names = [b'first_long_object_name.o', b'second_long_object_name.o', b'third_long_object_name.o']
    table = b''
    offsets = []
    for name in names:
        offsets.append(len(table))
        table += name + terminator

    archive = b'!<arch>\n' + _ar_header(b'//', len(table)) + table + b'\n' * (len(table) % 2)
    for i, offset in enumerate(offsets):
        archive += _ar_header(b'/%d' % offset, 2) + b'%d\n' % i

    with ARMountSource(io.BytesIO(archive)) as mountSource:
        for i, name in enumerate(names):
            fileInfo = mountSource.lookup('/' + name.decode())
            assert fileInfo, name
            with mountSource.open(fileInfo) as file:
                assert file.read() == b'%d\n' % i


class _GuardedBytesIO(io.BytesIO):
    """Fails instead of attempting to allocate a huge buffer, emulating a real file object."""

    def read(self, size=-1):
        if size > 1024 * 1024:
            raise MemoryError(f"Refusing to read {size} bytes")
        return super().read(size)


def test_parse_bsd_long_name():
    name = b'hello'
    contents = b'abcd'
    archive = b'!<arch>\n' + _ar_header(b'#1/5', len(name) + len(contents)) + name + contents
    files = _parse_ar_archive(io.BytesIO(archive))
    assert len(files) == 1
    assert files[0].name == name
    assert files[0].size == len(contents)
    assert files[0].offset_data == 8 + 60 + len(name)


def _gnu_long_name_archive(names, contents) -> bytes:
    table = b''
    offsets = []
    for name in names:
        offsets.append(len(table))
        table += name + b'/\n'

    archive = b'!<arch>\n' + _ar_header(b'//', len(table)) + table
    if len(table) % 2:
        archive += b'\n'

    for offset, _name, data in zip(offsets, names, contents):
        archive += _ar_header(b'/' + str(offset).encode(), len(data)) + data
        if len(data) % 2:
            archive += b'\n'

    return archive


def test_parse_gnu_long_names_use_byte_offsets_into_table():
    # Offsets into the table are not list indexes. With many short long-names, several offsets are
    # small enough to be valid indexes into the split list, which would silently return wrong names.
    names = [f'name{index:03d}.o'.encode() for index in range(30)]
    contents = [f'contents of file {index}'.encode() for index in range(30)]
    files = _parse_ar_archive(io.BytesIO(_gnu_long_name_archive(names, contents)))

    assert [file.name for file in files] == names
    assert [file.size for file in files] == [len(data) for data in contents]


def test_thin_long_name_table_padding_is_skipped():
    table = b'a.o/\n'
    archive = b'!<thin>\n' + _ar_header(b'//', len(table)) + table + b'\n'
    archive += _ar_header(b'/0', 0)

    files = _parse_ar_archive(io.BytesIO(archive))
    assert [file.name for file in files] == [b'/0']
    assert [file.linkname for file in files] == [b'a.o']


def test_reject_huge_bsd_long_name_size():
    archive = b'!<arch>\n' + _ar_header(b'#1/9999999999', 4) + b'abcd'
    with pytest.raises(RatarmountError):
        _parse_ar_archive(_GuardedBytesIO(archive))


def test_reject_huge_gnu_long_name_table_size():
    archive = b'!<arch>\n' + _ar_header(b'//', 9999999999)
    with pytest.raises(RatarmountError):
        _parse_ar_archive(_GuardedBytesIO(archive))


def test_close_closes_archive_file():
    mountSource = ARMountSource(find_test_file('ar-GNU.ar'))
    assert not mountSource.fileObject.closed
    mountSource.__exit__(None, None, None)
    assert mountSource.fileObject.closed


def test_close_does_not_close_caller_owned_file_object():
    with open(find_test_file('ar-GNU.ar'), 'rb') as file:
        mountSource = ARMountSource(file)
        mountSource.__exit__(None, None, None)
        assert not file.closed

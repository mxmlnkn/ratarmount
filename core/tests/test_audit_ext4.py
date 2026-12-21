import os
import sys
import types

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import ratarmountcore.mountsource.formats.ext4 as ext4_module
from ratarmountcore.mountsource.formats.ext4 import EXT4MountSource


def _fake_source():
    source = object.__new__(EXT4MountSource)
    source.encoding = 'utf8'
    return source


def test_decode_name_uses_surrogateescape():
    source = _fake_source()
    assert source._decode_name(b'bad\xffname') == 'bad\udcffname'


def test_list_skips_corrupt_inodes_and_decodes_names(monkeypatch):
    class FakeDirectory:
        def __init__(self, entries):
            self.entries = entries

        def opendir(self):
            return ((entry, None) for entry in self.entries)

    directory = FakeDirectory(
        [
            types.SimpleNamespace(name=b'ok', inode=1),
            types.SimpleNamespace(name=b'bad\xffname', inode=2),
            types.SimpleNamespace(name=b'missing', inode=99),
        ]
    )
    source = _fake_source()
    source.fileSystem = types.SimpleNamespace(
        inode_at=lambda path: directory,
        inodes={1: 'one', 2: 'two'},
    )
    monkeypatch.setattr(
        ext4_module, 'ext4', types.SimpleNamespace(inode=types.SimpleNamespace(Directory=FakeDirectory))
    )

    assert source._list('/', lambda inode: inode) == {'ok': 'one', 'bad\udcffname': 'two'}


def test_not_a_directory_is_treated_as_missing():
    class FakeFileSystem:
        def inode_at(self, path):
            raise NotADirectoryError(20, 'Not a directory')

    source = _fake_source()
    source.fileSystem = FakeFileSystem()

    assert not source.exists('/file/child')
    assert source.lookup('/file/child') is None
    assert source.list('/file/child') is None
    assert source.list_mode('/file/child') is None

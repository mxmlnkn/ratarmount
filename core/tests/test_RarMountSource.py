# pylint: disable=wrong-import-order
# pylint: disable=wrong-import-position
# pylint: disable=protected-access

import calendar
import os
import stat
import sys

import rarfile

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from helpers import change_timezone, find_test_file
from ratarmountcore.mountsource.formats.rar import RarMountSource


class TestRarMountSource:
    @staticmethod
    def test_simple_usage():
        with RarMountSource(find_test_file('folder-symlink.rar')) as mountSource:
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
                    assert file.read() == b'iriya\n'

            # Links are not resolved by the mount source but by FUSE, i.e., descending into a link to a folder
            # will not work. This behavior may change in the future.
            for linkPath in ['/foo/jet']:
                assert mountSource.lookup(linkPath)
                assert mountSource.versions(linkPath) == 1
                assert not mountSource.list(linkPath)
                with mountSource.open(mountSource.lookup(linkPath)) as file:
                    # Contents of symlink is the symlink destination itself.
                    assert file.read() == b'fighter'

    @staticmethod
    def test_hardlinks_are_regular_files_with_resolved_content():
        with RarMountSource(find_test_file('hardlink.rar')) as mountSource:
            targetInfo = mountSource.lookup('/target')
            assert targetInfo
            targetMode = targetInfo.mode
            for path in ['/target', '/hardlink']:
                fileInfo = mountSource.lookup(path)
                assert fileInfo, path
                assert stat.S_ISREG(fileInfo.mode), path
                assert fileInfo.mode == targetMode, path
                assert fileInfo.linkname == "", path
                assert fileInfo.size == 6, path
                with mountSource.open(fileInfo) as file:
                    assert file.read() == b'iriya\n', path

            entries = mountSource.list('/')
            assert set(entries) == {'target', 'hardlink'}
            assert stat.S_ISREG(entries['hardlink'].mode)
            assert mountSource.list_mode('/') == {'target': targetMode, 'hardlink': targetMode}

    @staticmethod
    def test_modification_time():
        # Both archives were created in UTC+2 from the same files. RAR5 stores UTC, RAR4 stores local time.
        expected = calendar.timegm((2019, 5, 5, 11, 10, 46))
        with change_timezone('UTC-2'):
            for name in ['encrypted-nested-tar.rar', 'encrypted-nested-tar-rar4.rar']:
                # Read the headers directly: checking the password of an encrypted RAR4 needs unrar or 7z.
                with rarfile.RarFile(find_test_file(name)) as archive:
                    info = archive.getinfo('foo/fighter/ufo')
                assert RarMountSource._convert_to_file_info('/foo/fighter/ufo', info).mtime == expected, name

    # TODO 'transform' does not work. Could be made to work easily when refactoring it to use SQLiteIndex

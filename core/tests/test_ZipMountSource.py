#!/usr/bin/env python3

# pylint: disable=wrong-import-order
# pylint: disable=wrong-import-position
# pylint: disable=protected-access

import calendar
import hashlib
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import zipfile
from pathlib import Path

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from helpers import change_timezone, find_test_file
from ratarmountcore.mountsource.formats.zip import ZipMountSource

try:
    import pyminizip
except ImportError:
    pyminizip = None  # type: ignore


password = "foo"


def create_encrypted_test_file(path):
    old_working_directory = os.getcwd()

    files = {
        "random-8MiB": os.urandom(8 * 1024 * 1024),
        "digits-8MiB": b'01234567' * (1024 * 1024),
    }

    folder = None
    try:
        folder = tempfile.TemporaryDirectory()
        os.chdir(folder.name)
        for name, contents in files.items():
            Path(name).write_bytes(contents)

        if os.path.exists(path):
            os.remove(path)

        command = []
        if shutil.which("zip"):
            command = ["zip", "--encrypt", "--password", password, str(path), *files.keys()]
        elif shutil.which("7z") or shutil.which("7z.exe"):
            binary = "7z" if shutil.which("7z") else "7z.exe"
            command = [binary, "a", "-p" + password, str(path), *files.keys()]
        elif pyminizip:
            print("Create zip file with pyminizip.")
            pyminizip.compress_multiple(list(files.keys()), [], str(path), password, 3)

        if command:
            print("Create zip file with:", " ".join(command))
            subprocess.run(command, check=True)
    finally:
        os.chdir(old_working_directory)
        if folder is not None:
            shutil.rmtree(folder.name)
    return files


class TestZipMountSource:
    @staticmethod
    def test_simple_usage():
        with ZipMountSource(find_test_file('folder-symlink.zip')) as mountSource:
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
                fileInfo = mountSource.lookup(linkPath)
                assert fileInfo.linkname == 'fighter'
                with mountSource.open(mountSource.lookup(linkPath)) as file:
                    # Contents of symlink is the symlink destination itself.
                    # This behavior is not consistent with other MountSources and therefore subject to change!
                    assert file.read() == b'fighter'

    @staticmethod
    def test_modification_time():
        # Both files were archived in UTC+2 with the DOS time 2026-11-15 03:18:38, i.e., 01:18:38 UTC.
        # 'local' only has the DOS time. 'utc' also has the extended timestamp extra field, which is in UTC.
        # In UTC-5 (POSIX TZ 'UTC+5'), the DOS time 03:18:38 is 08:18:38 UTC.
        with change_timezone('UTC+5'), ZipMountSource(find_test_file('dos-and-utc-mtime.zip')) as mountSource:
            assert mountSource.lookup("/local").mtime == calendar.timegm((2026, 11, 15, 8, 18, 38))
            assert mountSource.lookup("/utc").mtime == calendar.timegm((2026, 11, 15, 1, 18, 38))

    @staticmethod
    def test_transform():
        with ZipMountSource(find_test_file('folder-symlink.zip'), transform=("(.)/(.)", r"\1_\2")) as mountSource:
            print(mountSource.list("/").keys())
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
                with mountSource.open(mountSource.lookup(filePath)) as file:
                    assert file.read() == b'iriya\n'

    @staticmethod
    def test_hash_xattrs_for_regular_file():
        with ZipMountSource(find_test_file('folder-symlink.zip'), hashes=['sha256']) as mountSource:
            path = '/foo/fighter/ufo'
            fileInfo = mountSource.lookup(path)
            assert fileInfo, path

            keys = mountSource.list_xattr(fileInfo)
            assert 'user.hash.sha256' in keys
            assert 'user.hash.crc32' not in keys

            with mountSource.open(fileInfo) as file:
                expected = hashlib.sha256(file.read()).hexdigest().encode('utf-8')
            assert mountSource.get_xattr(fileInfo, 'user.hash.sha256') == expected


def benchmark_fast_zipfile_decryption():
    with tempfile.TemporaryDirectory(suffix=".ratarmount-benchmark") as folder:
        archive_path = Path(folder) / "archive.zip"
        files = create_encrypted_test_file(archive_path)
        with zipfile.ZipFile(archive_path) as archive:
            archive.setpassword(password.encode())
            assert set(archive.namelist()) == set(files.keys())

            t0 = time.monotonic()
            for name, contents in files.items():
                with archive.open(name, "r") as file:
                    assert file.read() == contents
            t1 = time.monotonic()
            duration = t1 - t0

            # On my local system: 6.2 s with Python, 0.1 s with this fix, with fix and pytest: 1.1 s !?
            # On Github Actions: 7.6 s with Python, 0.1 s with this fix
            # Thanks to the huge performance difference, this check should be sufficiently stable.
            print(f"Decryption took: {duration:.2e} s")
            assert duration < 1.0


def benchmark_fast_decryption():
    with tempfile.TemporaryDirectory(suffix=".ratarmount-benchmark") as folder:
        archive_path = Path(folder) / "archive.zip"
        files = create_encrypted_test_file(archive_path)
        with ZipMountSource(archive_path, passwords=[password.encode()]) as mountSource:
            t0 = time.monotonic()
            for name, contents in files.items():
                with mountSource.open(mountSource.lookup(name)) as file:
                    assert file.read() == contents
            t1 = time.monotonic()
            duration = t1 - t0

            # On my local system: 6.2 s with Python, 0.1 s with this fix
            # On Github Actions: 7.6 s with Python, 0.1 s with this fix
            # Thanks to the huge performance difference, this check should be sufficiently stable.
            print(f"Decryption took: {duration:.2e} s")
            assert duration < 1.0


# We need to run these tests without pytest because, for some reason,
# pytest slows the zip decryption fix down from 0.1 s to 1.1 s?!
if __name__ == '__main__':
    benchmark_fast_zipfile_decryption()
    benchmark_fast_decryption()

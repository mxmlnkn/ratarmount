# pylint: disable=wrong-import-position
# pylint: disable=protected-access

import hashlib
import io
import os
import stat
import subprocess
import sys
import tarfile
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../core')))
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../core/tests')))

from helpers import copy_test_file, copy_test_files
from ratarmountcore.compressions import libarchive
from ratarmountcore.mountsource.factory import find_backends_by_extension
from ratarmountcore.mountsource.formats.folder import IndexedFolderMountSource
from ratarmountcore.utils import ceil_div

from ratarmount.cli import cli as ratarmountcli
from ratarmount.cli import create_parser
from ratarmount.FuseMount import FuseMount

try:
    import ext4
except ImportError:
    ext4 = None  # type: ignore

try:
    import sqlcipher3
except ImportError:
    sqlcipher3 = None  # type: ignore


CREATED_MOUNT_POINTS = []


class RunRatarmount:
    def __init__(self, mountPoint, arguments, debug: int = 3):
        self.debug = debug
        # sparse-file-larger-than-8GiB-followed-by-normal-file.tar.zst takes 4.5 s on my system.
        self.timeout = 20 * sum(1 for arg in arguments if not arg.startswith('-'))
        self.mountPoint = mountPoint
        # Registered so that tests/conftest.py can unmount it if a test is interrupted before unmounting.
        CREATED_MOUNT_POINTS.append(mountPoint)
        args = ['-f', '-d', str(debug), *arguments, mountPoint]
        self.thread = threading.Thread(target=ratarmountcli, args=(args,))

        self._stdout = None
        self._stderr = None

    def __enter__(self):
        self._stdout = sys.stdout
        self._stderr = sys.stderr
        sys.stdout = io.StringIO()
        sys.stderr = io.StringIO()

        self.thread.start()
        try:
            self.wait_for_mount_point()
        except Exception:
            # __exit__ is not called when __enter__ raises, so do not leave the global streams redirected and
            # the background thread running because that corrupts all following tests.
            sys.stdout = self._stdout
            sys.stderr = self._stderr
            raise

        return self

    def __exit__(self, exception_type, exception_value, exception_traceback):
        try:
            stdout = sys.stdout
            stderr = sys.stderr
            sys.stdout = self._stdout
            sys.stderr = self._stderr
            stdout.seek(0)
            stderr.seek(0)
            output = stdout.read()
            errors = stderr.read()

            problematicWords = ['[Warning]', '[Error]']
            if any(word in output or word in errors for word in problematicWords):
                print("===== stdout =====\n", output)
                print("===== stderr =====\n", errors)
                raise AssertionError("There were warnings or errors during execution of ratarmount!")

        finally:
            self.unmount()
            self.thread.join(self.timeout)

    def get_stdout(self):
        oldPosition = sys.stdout.tell()
        try:
            sys.stdout.seek(0)
            return sys.stdout.read()
        finally:
            sys.stdout.seek(oldPosition)

    def get_stderr(self):
        oldPosition = sys.stderr.tell()
        try:
            sys.stderr.seek(0)
            return sys.stderr.read()
        finally:
            sys.stderr.seek(oldPosition)

    def wait_for_mount_point(self):
        t0 = time.monotonic()
        while True:
            if os.path.ismount(self.mountPoint):
                break

            if not self.thread.is_alive():
                # Invalid CLI arguments or a missing archive make ratarmount exit immediately.
                # Fail fast instead of pointlessly waiting for the timeout.
                raise RuntimeError(
                    "ratarmount exited before the mount point appeared!"
                    "\n===== stderr =====\n" + self.get_stderr() + "\n===== stdout =====\n" + self.get_stdout()
                )

            if time.monotonic() - t0 > self.timeout:
                mount_list = "<Unable to run mount command>"
                try:
                    mount_list = subprocess.run("mount", capture_output=True, check=True).stdout.decode()
                except Exception as exception:
                    mount_list += f"\n{exception}"
                raise RuntimeError(
                    "Expected mount point but it isn't one!"
                    "\n===== stderr =====\n"
                    + self.get_stderr()
                    + "\n===== stdout =====\n"
                    + self.get_stdout()
                    + "\n===== mount =====\n"
                    + mount_list
                )
            time.sleep(0.1)

    def unmount(self):
        self.wait_for_mount_point()

        ratarmountcli(['-u', self.mountPoint])

        t0 = time.monotonic()
        while True:
            if not os.path.ismount(self.mountPoint):
                break
            if time.monotonic() - t0 > self.timeout:
                raise RuntimeError("Unmounting did not finish in time!")
            time.sleep(0.1)


# 7z encryption is not supported by libarchive and therefore also not by ratarmount.
# https://github.com/libarchive/libarchive/issues/579#issuecomment-118440525
@pytest.mark.parametrize("compression", ["rar", "zip"] + ([] if sqlcipher3 is None else ["sqlar"]))
def test_password(tmpdir, compression):
    password = 'foo'
    mountPoint = str(tmpdir)
    with (
        copy_test_file("encrypted-nested-tar." + compression) as encryptedFile,
        RunRatarmount(mountPoint, ['--password', password, encryptedFile]),
    ):
        assert os.path.isdir(os.path.join(mountPoint, "foo"))
        assert os.path.isdir(os.path.join(mountPoint, "foo", "fighter"))
        filePath = os.path.join(mountPoint, "foo", "fighter", "ufo")
        assert os.path.exists(filePath)
        assert os.path.isfile(filePath)
        assert open(filePath, 'rb').read()


@pytest.mark.parametrize("compression", ["rar", "zip"])
@pytest.mark.parametrize("passwords", [["foo"], ["foo", "bar"], ["bar", "foo"]])
def test_password_list(tmpdir, passwords, compression):
    passwordFile = os.path.join(tmpdir, "passwords")
    mountPoint = os.path.join(tmpdir, "mountPoint")

    with open(passwordFile, 'w', encoding='utf-8') as file:
        file.writelines(password + '\n' for password in passwords)

    with (
        copy_test_file("encrypted-nested-tar." + compression) as encryptedFile,
        RunRatarmount(mountPoint, ['--password-file', passwordFile, encryptedFile]),
    ):
        assert os.path.isdir(os.path.join(mountPoint, "foo"))


SLOW_ARCHIVES_TO_TEST = {
    "sparse-file-larger-than-8GiB-followed-by-normal-file.tar.zst": [
        ("sparse", "cb5d4faf665db396dc34df1689ef1da8"),
        ("foo", "c157a79031e1c40f85931829bc5fc552"),
    ]
}


# Test slow archives separately
@pytest.mark.parametrize("parallelization", [1, 2, 0])
@pytest.mark.parametrize(("archivePath", "pathsInArchive"), SLOW_ARCHIVES_TO_TEST.items())
def test_file_in_archive(tmpdir, archivePath, pathsInArchive, parallelization):
    with copy_test_file(archivePath) as tmpArchive:
        assert os.path.isfile(tmpArchive)
        _mount_and_verify(
            tmpdir,
            [tmpArchive],
            parallelization,
            extraArguments=["--ignore-zeros"],
            testPathsPerArchive=SLOW_ARCHIVES_TO_TEST,
        )


ARCHIVES_TO_TEST = [
    ("2709a3348eb2c52302a7606ecf5860bc", "file-in-non-existing-folder.rar", "foo2/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-symlink.rar", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-symlink.rar", "foo/jet/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-file-implicitly-with-folder.tar", "foo/fighter"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-file-implicitly-with-folder.tar", "foo.versions/2/fighter"),
    ("c157a79031e1c40f85931829bc5fc552", "updated-file-implicitly-with-folder.tar", "foo.versions/1"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-file-implicitly-with-folder.tar", "bar/par/sora/natsu"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-file-implicitly-with-folder.tar", "bar/par/sora.versions/2/natsu"),
    ("cd85c6a5e5053c04f95e1df301c80755", "updated-file-implicitly-with-folder.tar", "bar/par/sora.versions/1"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.tar", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file-with-leading-dot-slash.tar", "bar"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "folder-with-leading-dot-slash.tar", "foo/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-with-leading-dot-slash.tar", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "denormal-paths.rar", "ufo"),
    ("d3b07384d113edec49eaa6238ad5ff00", "denormal-paths.rar", "root/bar"),
    ("c157a79031e1c40f85931829bc5fc552", "denormal-paths.rar", "foo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "denormal-paths.tar", "ufo"),
    ("d3b07384d113edec49eaa6238ad5ff00", "denormal-paths.tar", "root/bar"),
    ("c157a79031e1c40f85931829bc5fc552", "denormal-paths.tar", "foo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "single-nested-file.tar", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "single-nested-folder.tar", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar.tar", "foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar.tar", "foo/lighter.tar/fighter/bar"),
    # https://github.com/libarchive/libarchive/issues/2692
    # ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar.skippable-frame.lz4", "foo/fighter/ufo"),
    # ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar.skippable-frame.lz4", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar.tar.pzstd", "foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar.tar.pzstd", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "directly-nested-tar.tar", "fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "directly-nested-tar.tar", "lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar-with-overlapping-name.tar", "foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar-with-overlapping-name.tar", "foo/fighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "hardlink.tar", "hardlink/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "hardlink.tar", "hardlink/natsu"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "concatenated.tar", "foo/fighter"),
    ("2709a3348eb2c52302a7606ecf5860bc", "concatenated.tar", "foo/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-symlinks.tar", "foo/foo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-symlinks.tar", "foo/fighter/foo"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-file.tar", "foo/fighter/ufo"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-file.tar", "foo/fighter/ufo.versions/3"),
    ("9a12be5ebb21d497bd1024d159f2cc5f", "updated-file.tar", "foo/fighter/ufo.versions/2"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-file.tar", "foo/fighter/ufo.versions/1"),
    ("9a12be5ebb21d497bd1024d159f2cc5f", "updated-folder-with-file.tar", "foo"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-folder-with-file.tar", "foo.versions/1/fighter"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-folder-with-file.tar", "foo.versions/1/fighter.versions/2"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-folder-with-file.tar", "foo.versions/1/fighter.versions/1"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-folder-with-file.tar", "foo.versions/2/fighter"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-folder-with-file.tar", "foo.versions/2/fighter.versions/2"),
    ("2709a3348eb2c52302a7606ecf5860bc", "updated-folder-with-file.tar", "foo.versions/2/fighter.versions/1"),
    ("9a12be5ebb21d497bd1024d159f2cc5f", "updated-folder-with-file.tar", "foo.versions/3"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-file-with-folder.tar", "foo/fighter"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-file-with-folder.tar", "foo/fighter.versions/1"),
    ("9a12be5ebb21d497bd1024d159f2cc5f", "updated-file-with-folder.tar", "foo.versions/1"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-file-with-folder.tar", "foo.versions/2/fighter"),
    ("b3de7534cbc8b8a7270c996235d0c2da", "updated-file-with-folder.tar", "foo.versions/2/fighter.versions/1"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.bz2", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.gz", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.xz", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.zlib", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.zst", "simple"),
    ("2709a3348eb2c52302a7606ecf5860bc", "file-existing-as-non-link-and-link.tar", "foo/fighter/ufo"),
    ("d3b07384d113edec49eaa6238ad5ff00", "two-self-links-to-existing-file.tar", "bar"),
    ("c9172d469a8faf82fe598c0ce978fcea", "base64.gz", "base64"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-directly-compressed.tar.bz2", "directly-compressed/ufo.bz2/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-directly-compressed.tar.bz2", "directly-compressed/ufo.gz/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-directly-compressed.tar.bz2", "directly-compressed/ufo.xz/ufo"),
    ("c157a79031e1c40f85931829bc5fc552", "absolute-file-incremental.tar", "14130612002/tmp/foo"),
    ("8ddd8be4b179a529afa5f2ffae4b9858", "incremental-backup.level.0.tar", "root-file.txt"),
    ("5bbf5a52328e7439ae6e719dfe712200", "incremental-backup.level.0.tar", "foo/1"),
    ("c193497a1a06b2c72230e6146ff47080", "incremental-backup.level.0.tar", "foo/2"),
    ("febe6995bad457991331348f7b9c85fa", "incremental-backup.level.0.tar", "foo/3"),
    ("3d45efe945446cd53a944972bf60810c", "incremental-backup.level.1.tar", "foo/3"),
    ("5bbf5a52328e7439ae6e719dfe712200", "incremental-backup.level.1.tar", "foo/moved"),
    ("c157a79031e1c40f85931829bc5fc552", "single-file-incremental-mockup.tar", "14130613451/foo"),
    (
        "c157a79031e1c40f85931829bc5fc552",
        "single-file-incremental-long-name-mockup.tar",
        (
            "14130613451/00000000010000000002000000000300000000040000000005000000000600000000070000000008"
            "0000000009000000000A000000000B000000000C"
        ),
    ),
    (
        "c157a79031e1c40f85931829bc5fc552",
        "single-file-incremental-long-name.tar",
        (
            "000000000100000000020000000003000000000400000000050000000006000000000700000000080000000009"
            "000000000A000000000B000000000C"
        ),
    ),
    ("bf619eac0cdf3f68d496ea9344137e8b", "sparse.gnu.tar", "sparse-512B"),
    ("bf619eac0cdf3f68d496ea9344137e8b", "sparse.pax.sparse-0.0.tar", "sparse-512B"),
    ("bf619eac0cdf3f68d496ea9344137e8b", "sparse.pax.sparse-0.1.tar", "sparse-512B"),
    ("bf619eac0cdf3f68d496ea9344137e8b", "sparse.pax.sparse-1.0.tar", "sparse-512B"),
    ("370a398ecaff897a26df4747c2036ee5", "sparse.gnu.tar", "sparse-513B"),
    ("370a398ecaff897a26df4747c2036ee5", "sparse.pax.sparse-0.0.tar", "sparse-513B"),
    ("370a398ecaff897a26df4747c2036ee5", "sparse.pax.sparse-0.1.tar", "sparse-513B"),
    ("370a398ecaff897a26df4747c2036ee5", "sparse.pax.sparse-1.0.tar", "sparse-513B"),
    ("3d8197de2852aebea45828751bac572e", "sparse.gnu.tar", "sparse-1MiB"),
    ("3d8197de2852aebea45828751bac572e", "sparse.pax.sparse-0.0.tar", "sparse-1MiB"),
    ("3d8197de2852aebea45828751bac572e", "sparse.pax.sparse-0.1.tar", "sparse-1MiB"),
    ("3d8197de2852aebea45828751bac572e", "sparse.pax.sparse-1.0.tar", "sparse-1MiB"),
    ("832c78afcb9832e1a21c18212fc6c38b", "gnu-sparse-files.tar", "01.sparse1.bin"),
    ("832c78afcb9832e1a21c18212fc6c38b", "gnu-sparse-files.tar", "02.normal1.bin"),
    ("832c78afcb9832e1a21c18212fc6c38b", "gnu-sparse-files.tar", "03.sparse1.bin"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar.asar", "foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar.asar", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar.sqlar", "foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar.sqlar", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar-compressed.sqlar", "foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar-compressed.sqlar", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "file-in-non-existing-folder.zip", "foo2/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "rar.zip", "natsu.rar/ufo"),
    ("10d6977ec2ab378e60339323c24f9308", "rar.zip", "natsu.rar/foo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-with-symlink.zip", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-with-symlink.zip", "foo/fighter/saucer"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-with-symlink.zip", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-symlink.zip", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-symlink.zip", "foo/jet/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "mockup-self-extracting.zip", "ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "denormal-paths.zip", "ufo"),
    ("d3b07384d113edec49eaa6238ad5ff00", "denormal-paths.zip", "root/bar"),
    ("c157a79031e1c40f85931829bc5fc552", "denormal-paths.zip", "foo"),
]


LIBARCHIVE_ARCHIVES_TO_TEST = [
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-with-symlink.7z", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-with-symlink.7z", "foo/fighter/saucer"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-with-symlink.7z", "foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "zip.7z", "natsu.zip/ufo"),
    ("10d6977ec2ab378e60339323c24f9308", "zip.7z", "natsu.zip/foo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "file-in-non-existing-folder.7z", "foo2/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-symlink.7z", "foo/fighter/ufo"),
    ("2709a3348eb2c52302a7606ecf5860bc", "folder-symlink.7z", "foo/jet/ufo"),
    (
        "2709a3348eb2c52302a7606ecf5860bc",
        "double-compressed-nested-tar.tar.7z.7z",
        "nested-tar.tar.7z/nested-tar.tar/foo/fighter/ufo",
    ),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.lzma", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.lrz", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.lz4", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.lzip", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.lzo", "simple"),
    ("19696f24a91fc4e8950026f9c801a0d0", "simple.Z", "simple"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.ar", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.cab", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.iso.bz2", "single-file.iso/bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.xar", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.bin.cpio", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.crc.cpio", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.hpbin.cpio", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.hpodc.cpio", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.newc.cpio", "bar"),
    ("d3b07384d113edec49eaa6238ad5ff00", "single-file.odc.cpio", "bar"),
    # The contents of files and file hierarchy of WARC is subject to change.
    (
        "4aecced75ff52fdd39bb52dae192258f",
        "hello-world.warc",
        "warc-specifications/primers/web-archive-formats/hello-world.txt",
    ),
]

if libarchive:
    ARCHIVES_TO_TEST += LIBARCHIVE_ARCHIVES_TO_TEST


EXT4_TO_TEST = [
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar-1M.ext4.bz2", "nested-tar-1M.ext4/foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar-1M.ext4.bz2", "nested-tar-1M.ext4/foo/lighter.tar/fighter/bar"),
    ("2709a3348eb2c52302a7606ecf5860bc", "nested-tar-10M.ext4.bz2", "nested-tar-10M.ext4/foo/fighter/ufo"),
    ("2b87e29fca6ee7f1df6c1a76cb58e101", "nested-tar-10M.ext4.bz2", "nested-tar-10M.ext4/foo/lighter.tar/fighter/bar"),
]

if ext4:
    ARCHIVES_TO_TEST += EXT4_TO_TEST


# Must be in a stable sorting for xdist to work! No set() usage allowed!
ARCHIVES_TO_TEST_COLLATED = {
    archive: [(path, checksum) for checksum, a, path in ARCHIVES_TO_TEST if a == archive]
    for archive in dict.fromkeys(values[1] for values in ARCHIVES_TO_TEST)
}

# Libarchive backend differences that keep these archives from matching the paths expected by the generic tests.
LIBARCHIVE_EXCLUDED_ARCHIVES_TO_TEST = {
    # libarchive stops reading at the first TAR end-of-archive marker, losing the concatenated archive.
    "concatenated.tar",
    # libarchive collapses the duplicate path to the trailing self-hardlink instead of keeping the original file.
    "file-existing-as-non-link-and-link.tar",
    "two-self-links-to-existing-file.tar",
    # GNU incremental TAR headers are not interpreted by libarchive.
    "absolute-file-incremental.tar",
    # libarchive consumes the bzip2 and ISO layers at once, exposing bar instead of single-file.iso/bar.
    "single-file.iso.bz2",
    # Older libarchive versions (3.7.2) do not consistently expand sparse TAR entries through archive_read_data().
    "sparse.gnu.tar",
    "sparse.pax.sparse-0.0.tar",
    "sparse.pax.sparse-0.1.tar",
    "sparse.pax.sparse-1.0.tar",
    "gnu-sparse-files.tar",
}

# Extension matching also selects compressed EXT4 fixtures for libarchive because of their compression suffix,
# even though their actual file format belongs to the ext4 backend.
LIBARCHIVE_BACKEND_ARCHIVES_TO_TEST = {
    archive: paths
    for archive, paths in ARCHIVES_TO_TEST_COLLATED.items()
    if archive not in LIBARCHIVE_EXCLUDED_ARCHIVES_TO_TEST
    and "ext4" not in archive
    and "libarchive" in find_backends_by_extension(archive)
}

# Mounting archives together can be faster than one FUSE mount per archive, but the time to build the mount
# source grows with the number of archives and can exceed the mount timeout.
RATARMOUNT_TEST_MOUNT_BATCH_SIZE = max(1, int(os.environ.get('RATARMOUNT_TEST_MOUNT_BATCH_SIZE', '1000')))


# The compressed .ext4.bz2 files need SQLiteIndexedTar to undo the compression (which is a leftover legacy
# and architecture design failure) and with --ignore-zeros it would mount the nested TAR in the same step!
# All other archives need --ignore-zeros to also read data appended after a TAR end-of-archive marker.
@pytest.mark.parametrize("ignoreZeros", [True, False])
@pytest.mark.parametrize("parallelization", [1, 2, 0])
def test_archives_in_subvolumes(tmpdir, parallelization, ignoreZeros):
    # Mount all archives at once with each archive in an equally named subfolder. This exercises all
    # compressions and archive formats with a handful of FUSE mounts instead of one mount per archive.
    archive_names = [name for name in ARCHIVES_TO_TEST_COLLATED if ('ext4' in name) == (not ignoreZeros)]
    if not archive_names:
        pytest.skip("There are no archives for this combination! Probably ext4 is not available.")

    extra_arguments = ["--ignore-zeros"] if ignoreZeros else []

    with copy_test_files(archive_names) as archivePaths:
        assert all(os.path.isfile(path) for path in archivePaths)
        if RATARMOUNT_TEST_MOUNT_BATCH_SIZE > 1:
            extra_arguments.append("--disable-union-mount")

        for start in range(0, len(archivePaths), RATARMOUNT_TEST_MOUNT_BATCH_SIZE):
            batch_paths = archivePaths[start : start + RATARMOUNT_TEST_MOUNT_BATCH_SIZE]
            _mount_and_verify(tmpdir, batch_paths, parallelization, extra_arguments)


@pytest.mark.skipif(libarchive is None, reason="The libarchive backend is not available.")
@pytest.mark.parametrize("parallelization", [1, 2, 0])
def test_libarchive_backend_archives_in_subvolumes(tmpdir, parallelization):
    archive_names = list(LIBARCHIVE_BACKEND_ARCHIVES_TO_TEST)
    with copy_test_files(archive_names) as archivePaths:
        assert all(os.path.isfile(path) for path in archivePaths)
        extra_arguments = ["--ignore-zeros", "--use-backend", "libarchive"]
        if RATARMOUNT_TEST_MOUNT_BATCH_SIZE > 1:
            extra_arguments.append("--disable-union-mount")

        for start in range(0, len(archivePaths), RATARMOUNT_TEST_MOUNT_BATCH_SIZE):
            batch_paths = archivePaths[start : start + RATARMOUNT_TEST_MOUNT_BATCH_SIZE]
            _mount_and_verify(
                tmpdir,
                batch_paths,
                parallelization,
                extra_arguments,
                testPathsPerArchive=LIBARCHIVE_BACKEND_ARCHIVES_TO_TEST,
            )


def _mount_and_verify(tmpdir, archivePaths, parallelization, extraArguments, testPathsPerArchive=None):
    mountPoint = os.path.join(tmpdir, "mountPoint")

    # Test with forced index recreation first and then with index loading.
    for forceIndexCreation in [True, False]:
        args = [
            "--index-minimum-file-count",
            "0",
            "-P",
            str(parallelization),
            "--detect-gnu-incremental",
            "--recursive",
            *extraArguments,
            *archivePaths,
        ]
        subvolumes = "--disable-union-mount" in args
        print(f"Mount with {' '.join(args)}")
        testArgs = ["-c", *args] if forceIndexCreation else args
        start = time.perf_counter()
        with RunRatarmount(mountPoint, testArgs):
            for archivePath in archivePaths:
                archiveName = os.path.basename(archivePath)
                for pathInArchive, checksum in (testPathsPerArchive or ARCHIVES_TO_TEST_COLLATED)[archiveName]:
                    subPath = os.path.join(archiveName, pathInArchive) if subvolumes else pathInArchive
                    path = Path(mountPoint) / subPath
                    assert path.is_file()
                    stats = path.stat()  # implicitly tests that this does not throw
                    assert stats.st_size > 0

                    if pathInArchive == "02.normal.bin":
                        assert stats.st_size == 10 * 1024 * 1024 + 1
                        # https://linux.die.net/man/2/stat The number of blocks is ALWAYS with 512 B block size.
                        assert stats.st_blocks == ceil_div(10 * 1024 * 1024 + 1, 512)

                    hash_md5 = hashlib.md5()
                    with path.open('rb') as file:
                        while True:
                            contents = file.read(1024 * 1024)
                            if not contents:
                                break
                            hash_md5.update(contents)
                    assert hash_md5.hexdigest() == checksum
        print(f"  Mounting took {time.perf_counter() - start:.2f}s")


@pytest.mark.parametrize(
    ("recursiveExtensions", "pathInArchive", "shouldExist"),
    [
        ("rar", "natsu.rar/ufo", True),
        ("rar/-", "natsu.rar/ufo", False),
        ("RAR/-", "natsu.rar/ufo", False),
        ("/archive/", "natsu.rar/ufo", True),
        ("/archive,.rar/-", "natsu.rar/ufo", False),
        (".r*", "natsu.rar/ufo", True),
        (".r*,.r*/-", "natsu.rar/ufo", False),
    ],
)
def test_recursive_extensions_patterns(recursiveExtensions, pathInArchive, shouldExist):
    with copy_test_file("rar.zip") as tmpArchive:
        assert os.path.isfile(tmpArchive)
        mountPoint = os.path.join(os.path.dirname(tmpArchive), "mountPoint")
        args = ["--recursive", "--recursive-extensions", recursiveExtensions, tmpArchive]
        with RunRatarmount(mountPoint, args):
            path = Path(mountPoint) / pathInArchive
            assert path.is_file() == shouldExist


def test_hashes_cli_defaults_and_parsing():
    parser = create_parser(useColor=False)

    def parse(args: list[str]):
        return parser.parse_args(args).hashes

    assert parse(['--hashes', 'sha256', '--hashes', 'smplayer', 'single-file.tar']) == ['sha256', 'smplayer']
    assert parse(['--hashes', 'sha256,smplayer', 'single-file.tar']) == ['sha256', 'smplayer']
    assert parse(['single-file.tar']) is None


def test_fusemount_self_bind_uses_factory_for_force_index(tmp_path):
    indexPath = tmp_path / "self-bind.index.sqlite"

    with FuseMount(
        pathToMount=str(tmp_path),
        mountPoint=str(tmp_path),
        mount=False,
        forceFolderIndex=True,
        indexFilePath=str(indexPath),
    ) as fuseMount:
        assert isinstance(fuseMount.selfBindMount, IndexedFolderMountSource)

    assert indexPath.exists()


def test_fusemount_readdir_reuses_cached_directory_modes(tmp_path):
    archivePath = tmp_path / "archive.tar"
    with tarfile.open(archivePath, "w") as archive:
        folderInfo = tarfile.TarInfo("folder")
        folderInfo.type = tarfile.DIRTYPE
        folderInfo.mode = 0o755
        folderInfo.mtime = 0
        archive.addfile(folderInfo)
        fileInfo = tarfile.TarInfo("folder/file")
        fileInfo.size = 0
        fileInfo.mode = 0o644
        fileInfo.mtime = 0
        archive.addfile(fileInfo, io.BytesIO(b""))

    with FuseMount(
        pathToMount=str(archivePath),
        mountPoint=str(tmp_path / "mount"),
        indexFilePath=str(tmp_path / "index.sqlite"),
    ) as fuseMount:
        assert fuseMount._directoryModeCacheEnabled
        rootMode = fuseMount.getattr("/")["st_mode"]
        folderMode = fuseMount.getattr("/folder")["st_mode"]
        assert stat.S_ISDIR(rootMode)
        assert stat.S_ISDIR(folderMode)

        lookups = []
        originalLookup = fuseMount._lookup

        def counting_lookup(path):
            lookups.append(path)
            return originalLookup(path)

        fuseMount._lookup = counting_lookup  # type: ignore[method-assign]
        entries = {entry[0]: entry[1] for entry in fuseMount.readdir("/folder", 0)}
        assert entries["."] == folderMode
        assert entries[".."] == rootMode
        assert entries["file"] == stat.S_IFREG | 0o644
        assert not lookups

        assert fuseMount.readdir("/folder", 0) is not None
        assert not lookups

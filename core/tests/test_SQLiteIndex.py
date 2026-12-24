# pylint: disable=wrong-import-order
# pylint: disable=wrong-import-position
# pylint: disable=protected-access

import os
import sys

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from ratarmountcore.SQLiteIndex import SQLiteIndex


@pytest.mark.order(0)
class TestSQLiteIndexedTarParallelized:
    @staticmethod
    def test_normpath():
        normpath = SQLiteIndex.normpath
        assert normpath("/") == "/"
        assert normpath("//") == "/"
        assert normpath("///") == "/"

        assert normpath("a") == "/a"
        assert normpath("/a") == "/a"
        assert normpath("a/") == "/a"
        assert normpath("/a/") == "/a"
        assert normpath("//a//") == "/a"

        assert normpath(".") == "/"
        assert normpath("/.") == "/"
        assert normpath("./") == "/"
        assert normpath("/./") == "/"
        assert normpath("//.//") == "/"

        assert normpath("./././a/.././") == "/"
        assert normpath("../") == "/"
        assert normpath("../.././..") == "/"

    @staticmethod
    def test_query_normpath():
        normpath = SQLiteIndex._query_normpath
        assert normpath("/") == "/"
        assert normpath("//") == "/"
        assert normpath("///") == "/"

        assert normpath("a") == "/a"
        assert normpath("/a") == "/a"
        assert normpath("a/") == "/a"
        assert normpath("/a/") == "/a"
        assert normpath("//a//") == "/a"

        assert normpath(".") == "/"
        assert normpath("/.") == "/"
        assert normpath("./") == "/"
        assert normpath("/./") == "/"
        assert normpath("//.//") == "/"

        assert normpath("./././a/.././") == "/"
        assert normpath("../") == "/.."
        assert normpath("../.././..") == "/../../.."


def test_list_caches_file_table_schema(tmp_path):
    index = SQLiteIndex(indexFilePath=str(tmp_path / 'index.sqlite'))
    index.open_writable()
    try:
        index.set_file_infos(
            [
                ('/folder', 'file.txt', 0, 512, 7, 0.0, 0o100644, b'0', '', 0, 0, False, False, False, 0),
            ]
        )
        index.finalize()
        connection = index.get_connection()
        queries = []
        connection.set_trace_callback(queries.append)
        try:
            assert index.list('/folder')
            assert index.list('/missing') is None
            assert index.list('/folder')
        finally:
            connection.set_trace_callback(None)
        assert sum("PRAGMA_TABLE_INFO" in query for query in queries) == 1
    finally:
        index.close()

# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Tests for ``SessionContext.register_parquet_files``."""

import datetime as dt
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from datafusion import SessionConfig, SessionContext
from datafusion.object_store import LocalFileSystem

FILE_SCHEMA = pa.schema([("x", pa.int64())])
ROWS_PER_FILE = 3


@pytest.fixture
def ctx():
    # One partition, so the files of a scan are read one after the other.
    return SessionContext(SessionConfig().with_target_partitions(1))


def write_file(path, start):
    """Write ``ROWS_PER_FILE`` consecutive values of ``x`` and return ``path``."""
    values = list(range(start, start + ROWS_PER_FILE))
    pq.write_table(pa.table({"x": values}, schema=FILE_SCHEMA), path)
    return path


def scanned_files(df):
    """The file names in the scan of the physical plan of ``df``."""
    plan = df.execution_plan().display_indent()
    return sorted(
        word.strip("[],{}").rsplit("/", 1)[-1]
        for word in plan.split()
        if ".parquet" in word
    )


def test_reads_only_the_listed_files(ctx, tmp_path):
    listed = [
        write_file(tmp_path / "0.parquet", 0),
        write_file(tmp_path / "1.parquet", 10),
    ]
    write_file(tmp_path / "replaced.parquet", 100)

    ctx.register_parquet_files("t", listed)

    assert ctx.table("t").schema() == FILE_SCHEMA
    assert ctx.sql("SELECT x FROM t ORDER BY x").to_pydict() == {
        "x": [0, 1, 2, 10, 11, 12]
    }


def test_partition_values_come_from_the_file_list(ctx, tmp_path):
    # The paths say nothing about the partition, and one value is null.
    files = [
        (write_file(tmp_path / "0.parquet", 0), [1, dt.date(2026, 1, 1)]),
        (str(write_file(tmp_path / "1.parquet", 10)), [None, dt.date(2026, 1, 2)]),
    ]

    ctx.register_parquet_files(
        "t", files, table_partition_cols=[("id", pa.int32()), ("day", pa.date32())]
    )

    assert ctx.table("t").schema() == pa.schema(
        [("x", pa.int64()), ("id", pa.int32()), ("day", pa.date32())]
    )
    result = ctx.sql("SELECT DISTINCT id, day FROM t ORDER BY day").to_pylist()
    assert result == [
        {"id": 1, "day": dt.date(2026, 1, 1)},
        {"id": None, "day": dt.date(2026, 1, 2)},
    ]
    assert ctx.sql("SELECT x FROM t WHERE id IS NULL ORDER BY x").to_pydict() == {
        "x": [10, 11, 12]
    }


def test_schema_and_sizes_register_without_reading(ctx, tmp_path):
    # Neither file exists, so registering and planning cannot have read one.
    files = [
        (tmp_path / "0.parquet", ["a"], 1024),
        (tmp_path / "1.parquet", ["b"], 2048),
    ]

    ctx.register_parquet_files(
        "t", files, table_partition_cols=[("part", pa.string())], schema=FILE_SCHEMA
    )

    df = ctx.sql("SELECT x, part FROM t")
    assert df.schema() == pa.schema([("x", pa.int64()), ("part", pa.string())])
    assert scanned_files(df) == ["0.parquet", "1.parquet"]


def test_file_without_a_size_is_looked_up(ctx, tmp_path):
    files = [
        (write_file(tmp_path / "0.parquet", 0), ["a"]),
        (tmp_path / "missing.parquet", ["b"], None),
    ]

    with pytest.raises(Exception, match=r"missing\.parquet"):
        ctx.register_parquet_files(
            "t", files, table_partition_cols=[("part", pa.string())], schema=FILE_SCHEMA
        )


def test_partition_filter_prunes_files(ctx, tmp_path):
    # The file of partition "b" does not exist: a scan that opens it fails.
    files = [
        (write_file(tmp_path / "0.parquet", 0), ["a"]),
        (tmp_path / "1.parquet", ["b"], 1024),
        (write_file(tmp_path / "2.parquet", 20), [None]),
    ]
    ctx.register_parquet_files(
        "t", files, table_partition_cols=[("part", pa.string())], schema=FILE_SCHEMA
    )

    df = ctx.sql("SELECT x FROM t WHERE part = 'a' ORDER BY x")
    assert scanned_files(df) == ["0.parquet"]
    assert df.to_pydict() == {"x": [0, 1, 2]}

    df = ctx.sql("SELECT x FROM t WHERE part IS NULL OR part < 'b' ORDER BY x")
    assert scanned_files(df) == ["0.parquet", "2.parquet"]
    assert df.to_pydict() == {"x": [0, 1, 2, 20, 21, 22]}

    df = ctx.sql("SELECT x FROM t WHERE part = 'c'")
    assert scanned_files(df) == []
    assert df.to_pydict() == {"x": []}

    with pytest.raises(Exception, match=r"1\.parquet"):
        ctx.sql("SELECT x FROM t").collect()


def test_top_k_on_a_partition_column_skips_files(ctx, tmp_path):
    # The first file fills the top 2 rows, so the filter the sort keeps on its
    # input rules out partition "b" before the scan gets to its file. That file
    # does not exist: the query fails if the scan opens it.
    files = [
        (write_file(tmp_path / "0.parquet", 0), ["a"]),
        (tmp_path / "1.parquet", ["b"], 1024),
    ]
    ctx.register_parquet_files(
        "t", files, table_partition_cols=[("part", pa.string())], schema=FILE_SCHEMA
    )

    df = ctx.sql("SELECT part, x FROM t ORDER BY part, x LIMIT 2")

    assert scanned_files(df) == ["0.parquet", "1.parquet"]
    assert df.to_pylist() == [{"part": "a", "x": 0}, {"part": "a", "x": 1}]


def test_no_files_is_an_empty_table(ctx):
    ctx.register_parquet_files(
        "t", [], table_partition_cols=[("part", pa.string())], schema=FILE_SCHEMA
    )

    assert ctx.sql("SELECT x, part FROM t").to_pydict() == {"x": [], "part": []}

    with pytest.raises(Exception, match="schema is required"):
        ctx.register_parquet_files("u", [])


@pytest.mark.parametrize(
    "partition_values",
    [[], ["a", "b"], "a"],
    ids=["too_few", "too_many", "bare_string"],
)
def test_rejects_wrong_number_of_partition_values(ctx, tmp_path, partition_values):
    path = write_file(tmp_path / "0.parquet", 0)

    with pytest.raises(ValueError, match="Expected 1 partition values"):
        ctx.register_parquet_files(
            "t",
            [(path, partition_values)],
            table_partition_cols=[("part", pa.string())],
        )


def test_rejects_partition_value_of_the_wrong_type(ctx, tmp_path):
    path = write_file(tmp_path / "0.parquet", 0)

    with pytest.raises((pa.ArrowInvalid, pa.ArrowTypeError)):
        ctx.register_parquet_files(
            "t", [(path, ["a"])], table_partition_cols=[("part", pa.int32())]
        )


def test_rejects_partition_column_in_the_file_schema(ctx, tmp_path):
    path = write_file(tmp_path / "0.parquet", 0)

    with pytest.raises(Exception, match="also a column of the file schema"):
        ctx.register_parquet_files(
            "t", [(path, [1])], table_partition_cols=[("x", pa.int64())]
        )


def test_rejects_a_folder(ctx, tmp_path):
    write_file(tmp_path / "0.parquet", 0)

    with pytest.raises(Exception, match="is a folder"):
        ctx.register_parquet_files("t", [tmp_path])


def test_rejects_a_glob(ctx, tmp_path):
    write_file(tmp_path / "0.parquet", 0)

    with pytest.raises(Exception, match="glob pattern"):
        ctx.register_parquet_files("t", [tmp_path / "*.parquet"])


def test_rejects_files_in_different_object_stores(ctx, tmp_path):
    files = [
        (tmp_path / "0.parquet", [], 1024),
        ("s3://bucket/1.parquet", [], 1024),
    ]

    with pytest.raises(Exception, match="same object store"):
        ctx.register_parquet_files("t", files, schema=FILE_SCHEMA)


def test_object_store_is_registered_for_the_first_path(ctx):
    store = MagicMock()
    files = [
        ("s3://bucket/t/0.parquet", [], 1024),
        ("s3://bucket/t/1.parquet", [], 1024),
    ]

    with patch.object(ctx, "register_object_store") as register:
        ctx.register_parquet_files("t", files, schema=FILE_SCHEMA, object_store=store)

    register.assert_called_once_with("s3://", store, host="bucket")


def test_reads_through_a_registered_object_store(ctx, tmp_path):
    path = write_file(tmp_path / "0.parquet", 0)

    ctx.register_parquet_files(
        "t",
        [(path.as_uri(), ["a"])],
        table_partition_cols=[("part", pa.string())],
        object_store=LocalFileSystem(),
    )

    assert ctx.sql("SELECT x, part FROM t ORDER BY x").to_pydict() == {
        "x": [0, 1, 2],
        "part": ["a", "a", "a"],
    }

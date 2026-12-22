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

from pathlib import Path

import pytest
from datafusion import SessionContext
from datafusion.object_store import (
    AmazonS3,
    GoogleCloud,
    LocalFileSystem,
    MicrosoftAzure,
)


@pytest.fixture
def ctx():
    return SessionContext()


def test_read_parquet(ctx):
    ctx.register_parquet(
        "test",
        f"file://{Path.cwd()}/parquet/data/alltypes_plain.parquet",
        table_partition_cols=[],
        parquet_pruning=True,
        file_extension=".parquet",
    )
    df = ctx.sql("SELECT * FROM test")
    assert isinstance(df.collect(), list)


@pytest.mark.parametrize(
    ("factory", "match"),
    [
        (lambda: LocalFileSystem(prefix="/nonexistent/dir"), "canonicalize"),
        (
            lambda: GoogleCloud("bucket", service_account_path="/nonexistent/sa.json"),
            "service account",
        ),
        (lambda: AmazonS3("bucket", access_key_id="AKIA"), "SecretAccessKey"),
        (lambda: MicrosoftAzure("container"), "Account must be specified"),
        (
            lambda: MicrosoftAzure("container", account="acct", client_id="id"),
            "must be all set or all None",
        ),
    ],
    ids=["local", "gcs", "s3", "azure", "azure-partial-credentials"],
)
def test_object_store_invalid_config_raises_value_error(factory, match, monkeypatch):
    # Builders read env vars; clear the ones that would make the config valid.
    for var in (
        "AWS_SECRET_ACCESS_KEY",
        "AZURE_STORAGE_ACCOUNT_NAME",
        "AZURE_STORAGE_USE_EMULATOR",
    ):
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(ValueError, match=match):
        factory()

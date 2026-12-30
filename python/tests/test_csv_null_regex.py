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

import pyarrow as pa
import pytest
from datafusion import CsvReadOptions
from datafusion.io import read_csv


@pytest.mark.parametrize("entry_point", ["read", "register", "global", "sql"])
@pytest.mark.parametrize("explicit_schema", [False, True], ids=["inferred", "explicit"])
def test_csv_null_regex(tmp_path, ctx, entry_point, explicit_schema):
    """Apply null patterns when reading both numeric and string fields."""
    path = tmp_path / "nulls.csv"
    path.write_text(
        "id,value,label\n"
        "1,10,plain\n"
        "2,N/A,N/A\n"
        "3,NULL,NULL\n"
        "4,-,-\n"
        "5,30,NULLable\n"
        "6,40,\n"
        "7,50,null\n",
        encoding="utf-8",
    )
    null_regex = "^(N/A|NULL|-)$"
    schema = pa.schema(
        [("id", pa.int64()), ("value", pa.int64()), ("label", pa.string())]
    )

    if entry_point == "sql":
        fields = "(id BIGINT, value BIGINT, label VARCHAR)" if explicit_schema else ""
        ctx.sql(
            f"CREATE EXTERNAL TABLE nulls {fields} "
            f"STORED AS CSV LOCATION '{path.as_posix()}' "
            f"OPTIONS ('format.has_header' 'true', 'format.null_regex' '{null_regex}')"
        ).collect()
        df = ctx.table("nulls")
    else:
        options = CsvReadOptions(has_header=True, null_regex=null_regex)
        if explicit_schema:
            options.with_schema(schema)
        if entry_point == "read":
            df = ctx.read_csv(path, options=options)
        elif entry_point == "global":
            df = read_csv(path, options=options)
        else:
            ctx.register_csv("nulls", path, options=options)
            df = ctx.table("nulls")

    result = df.sort("id").to_arrow_table()
    assert result.schema.field("value").type == pa.int64()
    assert result.to_pydict() == {
        "id": [1, 2, 3, 4, 5, 6, 7],
        "value": [10, None, None, None, 30, 40, 50],
        "label": ["plain", None, None, None, "NULLable", "", "null"],
    }

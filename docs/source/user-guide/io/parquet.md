<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

(io_parquet)=

# Parquet

It is quite simple to read a parquet file using the {py:func}`~datafusion.context.SessionContext.read_parquet` function.

```python
from datafusion import SessionContext

ctx = SessionContext()
df = ctx.read_parquet("file.parquet")
```

An alternative is to use {py:func}`~datafusion.context.SessionContext.register_parquet`

```python
ctx.register_parquet("file", "file.parquet")
df = ctx.table("file")
```

(io_parquet_files)=

## Registering an explicit list of files

{py:func}`~datafusion.context.SessionContext.register_parquet` reads every file it
finds under a path, and takes partition values from `key=value` folder names. A
table format that keeps its live files in a log, such as Delta Lake or Apache
Iceberg, fits neither. The folder also holds files that a later write replaced,
and the path of a file does not have to carry its partition values.

{py:func}`~datafusion.context.SessionContext.register_parquet_files` registers
exactly the files it is given. Each file comes with its partition values, one
per partition column, and a value can be `None`:

```python
import pyarrow as pa

ctx.register_parquet_files(
    "trips",
    [
        ("s3://bucket/trips/part-1.parquet", ["a"]),
        ("s3://bucket/trips/part-2.parquet", ["b"]),
        ("s3://bucket/trips/part-3.parquet", [None]),
    ],
    table_partition_cols=[("scenario", pa.string())],
)
```

The partition values reach the scan as partition columns, so they prune files
the same way they do for a partitioned folder. A filter that only uses partition
columns removes the files that cannot match while the query is planned. A query
such as `ORDER BY scenario LIMIT 10` skips the remaining files once its first
rows are known.

Registering the table reads the footer of the files to infer their schema, and
asks the object store for the size of each file. Both are usually known from the
log already. With a `schema` and a size for every file, nothing is read until a
query runs:

```python
ctx.register_parquet_files(
    "trips",
    [
        ("s3://bucket/trips/part-1.parquet", ["a"], 52_428_800),
        ("s3://bucket/trips/part-2.parquet", ["b"], 48_103_219),
    ],
    table_partition_cols=[("scenario", pa.string())],
    schema=pa.schema([("distance", pa.float64()), ("fare", pa.float64())]),
)
```

The `schema` holds the columns stored in the files, without the partition
columns. All files must be in the same object store. Column statistics of the
files are not collected when the table is registered, so a filter on a column
stored in the files prunes row groups as each file is opened, not files while
the query is planned.

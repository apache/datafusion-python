// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! A table over an explicit list of Parquet files.
//!
//! A `ListingTable` finds its files by listing a location and reads each
//! file's partition values from its path. A table format that keeps its live
//! files in a log (Delta, Iceberg) fits neither: the folder also holds files
//! the log no longer lists, and a file's path does not have to carry its
//! partition values. [`ParquetFilesTable`] takes both from the caller.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{DFSchema, Result, ScalarValue, Statistics, plan_err, project_schema};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::helpers::expr_applicable_for_cols;
use datafusion::datasource::listing::{ListingTableUrl, PartitionedFile};
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStoreExt};

/// A Parquet table whose files, and the partition values of each file, are
/// given by the caller instead of being found by listing a location.
#[derive(Debug)]
pub(crate) struct ParquetFilesTable {
    object_store_url: ObjectStoreUrl,
    format: Arc<ParquetFormat>,
    /// The columns stored in the files, followed by the partition columns.
    table_schema: TableSchema,
    files: Vec<PartitionedFile>,
    /// One array per partition column, with one value per file, in the order
    /// of `files`. Kept to evaluate a partition filter over every file at once.
    partition_values: Vec<ArrayRef>,
    partition_schema: DFSchema,
}

impl ParquetFilesTable {
    /// Build a table over `paths`.
    ///
    /// `sizes` holds one entry per path. A file without a size is looked up in
    /// the object store. `partition_values` holds one array per partition
    /// column, each with one value per path. When `schema` is `None` it is
    /// inferred from the files.
    pub(crate) async fn try_new(
        state: &dyn Session,
        paths: Vec<String>,
        sizes: Vec<Option<u64>>,
        table_partition_cols: Vec<(String, DataType)>,
        partition_values: Vec<ArrayRef>,
        schema: Option<SchemaRef>,
    ) -> Result<Self> {
        if sizes.len() != paths.len() {
            return plan_err!("Expected {} file sizes, got {}", paths.len(), sizes.len());
        }
        if partition_values.len() != table_partition_cols.len() {
            return plan_err!(
                "Expected partition values for {} partition columns, got {}",
                table_partition_cols.len(),
                partition_values.len()
            );
        }
        for ((name, data_type), values) in table_partition_cols.iter().zip(&partition_values) {
            if values.len() != paths.len() {
                return plan_err!(
                    "Partition column '{name}' has {} values for {} files",
                    values.len(),
                    paths.len()
                );
            }
            if values.data_type() != data_type {
                return plan_err!(
                    "Partition column '{name}' is declared as {data_type} but its values are {}",
                    values.data_type()
                );
            }
        }

        let (object_store_url, locations) = resolve_locations(&paths)?;
        let format =
            Arc::new(ParquetFormat::default().with_options(state.default_table_options().parquet));

        // The object store is only needed for what the caller left out, so a
        // table given every size and a schema is registered without touching it.
        let object_metas = if sizes.iter().all(Option::is_some) {
            locations
                .into_iter()
                .zip(sizes.into_iter().flatten())
                .map(|(location, size)| object_meta(location, size))
                .collect()
        } else {
            let store = state.runtime_env().object_store(&object_store_url)?;
            let store = &store;
            let concurrency = state
                .config_options()
                .execution
                .meta_fetch_concurrency
                .get();
            futures::stream::iter(locations.into_iter().zip(sizes))
                .map(|(location, size)| async move {
                    match size {
                        Some(size) => Ok(object_meta(location, size)),
                        None => store.head(&location).await,
                    }
                })
                .buffered(concurrency)
                .try_collect::<Vec<_>>()
                .await?
        };

        let file_schema = match schema {
            Some(schema) => schema,
            None if object_metas.is_empty() => {
                return plan_err!("A schema is required when no files are given");
            }
            None => {
                let store = state.runtime_env().object_store(&object_store_url)?;
                format.infer_schema(state, &store, &object_metas).await?
            }
        };

        let partition_fields = table_partition_cols
            .into_iter()
            .map(|(name, data_type)| {
                if file_schema.column_with_name(&name).is_some() {
                    return plan_err!(
                        "Partition column '{name}' is also a column of the file schema. \
                         The schema must only hold the columns stored in the files"
                    );
                }
                // Nullable, as a file can have a null partition value.
                Ok(Arc::new(Field::new(name, data_type, true)))
            })
            .collect::<Result<Vec<FieldRef>>>()?;

        // A file needs a statistics struct, even an empty one, for a dynamic
        // filter on a partition column to skip it when the scan opens it.
        let unknown_statistics = Arc::new(Statistics::new_unknown(&file_schema));
        let files = object_metas
            .into_iter()
            .enumerate()
            .map(|(row, object_meta)| {
                let values = partition_values
                    .iter()
                    .map(|values| ScalarValue::try_from_array(values, row))
                    .collect::<Result<Vec<_>>>()?;
                Ok(PartitionedFile::new_from_meta(object_meta)
                    .with_partition_values(values)
                    .with_statistics(Arc::clone(&unknown_statistics)))
            })
            .collect::<Result<Vec<_>>>()?;

        let partition_schema =
            DFSchema::from_unqualified_fields(partition_fields.clone().into(), HashMap::new())?;

        Ok(Self {
            object_store_url,
            format,
            table_schema: TableSchema::builder(file_schema)
                .with_table_partition_cols(partition_fields)
                .build(),
            files,
            partition_values,
            partition_schema,
        })
    }

    /// Whether `filter` only refers to partition columns, so it can be answered
    /// from the partition values without reading a file.
    fn is_partition_filter(&self, filter: &Expr) -> bool {
        let partition_cols = self.table_schema.table_partition_cols();
        if partition_cols.is_empty() {
            return false;
        }
        let names = partition_cols
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        expr_applicable_for_cols(&names, filter)
    }

    /// The files whose partition values pass every one of `partition_filters`.
    fn prune_files(
        &self,
        state: &dyn Session,
        partition_filters: Vec<Expr>,
    ) -> Result<Vec<PartitionedFile>> {
        let Some(filter) = conjunction(partition_filters) else {
            return Ok(self.files.clone());
        };
        let batch = RecordBatch::try_new(
            Arc::clone(self.partition_schema.inner()),
            self.partition_values.clone(),
        )?;
        let matches = state
            .create_physical_expr(filter, &self.partition_schema)?
            .evaluate(&batch)?
            .into_array(batch.num_rows())?;
        let matches = matches.as_boolean();
        // A null is not a match: `part = 1` is null for a null partition value.
        Ok(self
            .files
            .iter()
            .enumerate()
            .filter(|(row, _)| matches.is_valid(*row) && matches.value(*row))
            .map(|(_, file)| file.clone())
            .collect())
    }
}

#[async_trait]
impl TableProvider for ParquetFilesTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.table_schema.table_schema())
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let partition_filters = filters
            .iter()
            .filter(|filter| self.is_partition_filter(filter))
            .cloned()
            .collect();
        let files = self.prune_files(state, partition_filters)?;
        if files.is_empty() {
            let schema = project_schema(&self.schema(), projection)?;
            return Ok(Arc::new(EmptyExec::new(schema)));
        }

        let target_partitions = state.config().target_partitions().max(1);
        let file_source = self.format.file_source(self.table_schema.clone());
        let config = FileScanConfigBuilder::new(self.object_store_url.clone(), file_source)
            .with_file_groups(FileGroup::new(files).split_files(target_partitions))
            .with_projection_indices(projection.map(<[usize]>::to_vec))?
            .with_limit(limit)
            .build();
        self.format.create_physical_plan(state, config).await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| {
                if self.is_partition_filter(filter) {
                    // Answered in full by leaving files out of the scan.
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }
}

/// The object store every path belongs to, and each path's location in it.
fn resolve_locations(paths: &[String]) -> Result<(ObjectStoreUrl, Vec<Path>)> {
    let mut object_store_url: Option<ObjectStoreUrl> = None;
    let mut locations = Vec::with_capacity(paths.len());
    for path in paths {
        let url = ListingTableUrl::parse(path)?;
        if url.get_glob().is_some() {
            return plan_err!(
                "'{path}' is read as a glob pattern, but each file must be given by its own \
                 path. Use a file:// URL for a local file whose name contains '*', '?' or '['"
            );
        }
        if url.is_collection() {
            return plan_err!("'{path}' is a folder, but each path must be a file");
        }
        let store_url = url.object_store();
        match &object_store_url {
            Some(first) if first != &store_url => {
                return plan_err!(
                    "All files must be in the same object store, but found {} and {}",
                    first.as_str(),
                    store_url.as_str()
                );
            }
            Some(_) => {}
            None => object_store_url = Some(store_url),
        }
        locations.push(url.prefix().clone());
    }
    // With no files there is nothing to read, so the store is never looked up.
    let object_store_url = object_store_url.unwrap_or_else(ObjectStoreUrl::local_filesystem);
    Ok((object_store_url, locations))
}

/// The metadata of a file whose size the caller gave, so it is not fetched.
fn object_meta(location: Path, size: u64) -> ObjectMeta {
    ObjectMeta {
        location,
        last_modified: Utc.timestamp_nanos(0),
        size,
        e_tag: None,
        version: None,
    }
}

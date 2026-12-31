//! Data-definition and RBAC statements: schema/table/view/index creation and
//! drops, ALTER TABLE, CREATE ROLE, and GRANT/REVOKE.

use crate::aggregates::*;
use crate::error_fields::DbError;
use crate::*;
use anyhow::Result;
use bytes::Bytes;
use nodus_audit::{AuditEvent, AuditSink};
use nodus_authz::{Action, AuthzContext, AuthzEngine, AuthzRequest};
use nodus_catalog::{ColumnDescriptor, CreateTableRequest, DescriptorState};
use nodus_temporal::UtcTimestamp;

impl MemExecutor {
    // Use existing catalog operations so older Raft peers apply the same
    // ownership change. Level 6 publishes both changes in one catalog image.
    pub(crate) fn create_owned_relation(
        &self,
        ctx: &ExecutionContext,
        request: CreateTableRequest,
    ) -> Result<nodus_catalog::TableDescriptor> {
        let table = self.catalog_writer.create_table(request)?;
        self.catalog_writer.update_table_descriptor(
            nodus_catalog::TableDescriptorChange::SetOwner {
                table_id: table.id,
                owner_role_id: Some(nodus_catalog::RoleId(self.effective_principal(ctx).0)),
            },
        )
    }

    /// `CREATE TABLE`; with `materialized_query`, the table a materialized
    /// view stores its rows in.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn exec_create_table(
        &self,
        ctx: &ExecutionContext,
        name: String,
        mut columns: Vec<ColumnDef>,
        constraints: Vec<nodus_catalog::TableConstraint>,
        if_not_exists: bool,
        (unique_constraints, key_names, key_flags, key_includes, key_temporal): (
            Vec<Vec<String>>,
            Vec<(Vec<String>, String)>,
            Vec<(Vec<String>, bool, bool, bool)>,
            Vec<(Vec<String>, Vec<String>)>,
            Vec<(Vec<String>, String)>,
        ),
        materialized_query: Option<String>,
        inherits: Vec<String>,
        partition: (Option<String>, Option<String>, Option<String>),
    ) -> Result<QueryOutput> {
        // The name given to the key over `columns`, if any.
        let key_name = |columns: &[String]| -> Option<String> {
            key_names.iter().find_map(|(key, name)| {
                (key.len() == columns.len() && key.iter().all(|k| columns.contains(k)))
                    .then(|| name.clone())
            })
        };
        // The `(DEFERRABLE, INITIALLY DEFERRED, NULLS NOT DISTINCT)` of the
        // key over `columns`, if it was marked so.
        let key_flags = |columns: &[String]| -> (bool, bool, bool) {
            key_flags
                .iter()
                .find(|(key, _, _, _)| {
                    key.len() == columns.len() && key.iter().all(|k| columns.contains(k))
                })
                .map(|(_, deferrable, initially, nnd)| (*deferrable, *initially, *nnd))
                .unwrap_or((false, false, false))
        };
        let primary_columns: Vec<String> = columns
            .iter()
            .filter(|c| c.primary)
            .map(|c| c.name.clone())
            .collect();
        let primary_name =
            key_name(&primary_columns).unwrap_or_else(|| format!("{}_pkey", table_name_of(&name)));
        let (db_name, schema_name, table_only) = parse_object_name(&name)?;
        // A temporary relation's schema is made for the session on first use.
        let temp = crate::search_path::is_temp_schema(schema_name);
        if temp {
            self.ensure_temp_schema(ctx)?;
        }
        let db = self.catalog_reader.get_database(db_name)?;
        let sch = self.catalog_reader.get_schema(db_name, schema_name)?;
        if !temp {
            self.authorize(ctx, Action::CreateTable, ResourceRef::Schema(sch.id))?;
        }

        // Reject a duplicate name cleanly (creating over an existing table
        // otherwise leaves the catalog inconsistent), honoring IF NOT EXISTS.
        if self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)
            .is_ok()
        {
            if if_not_exists {
                self.notice(ctx, Self::exists_skipping(table_only));
                return Ok(QueryOutput::tag("CREATE TABLE"));
            }
            anyhow::bail!("relation \"{}\" already exists", table_only);
        }
        // `PARTITION BY` fixes the table's key; `PARTITION OF` makes the new
        // table a partition of the parent its bound names.
        let (partition_by, partition_of, for_values) = partition;
        let mut parents = self.resolve_parents(&inherits)?;
        let mut constraints = constraints;
        let mut partition_bound_text: Option<String> = None;
        if let Some(parent_name) = &partition_of {
            if !parents.is_empty() {
                anyhow::bail!("cannot use \"INHERITS\" with \"PARTITION OF\"");
            }
            if !columns.is_empty() {
                anyhow::bail!("cannot specify columns for a partition");
            }
            let (parent_db, parent_schema, parent_only) = parse_object_name(parent_name)?;
            let parent = self
                .catalog_reader
                .get_table(parent_db, parent_schema, parent_only)?;
            if parent.view_query.is_some() {
                anyhow::bail!(
                    "inherited relation \"{parent_only}\" is not a table or foreign table"
                );
            }
            // A partition and its parent are both temporary or both not.
            let parent_temp = crate::search_path::is_temp_schema(parent_schema);
            if parent_temp && !temp {
                anyhow::bail!(
                    "cannot create a permanent relation as partition of temporary relation \"{parent_only}\""
                );
            }
            if temp && !parent_temp {
                anyhow::bail!(
                    "cannot create a temporary relation as partition of permanent relation \"{parent_only}\""
                );
            }
            let Some(key_text) = parent.partition_by.clone() else {
                anyhow::bail!("\"{parent_only}\" is not partitioned");
            };
            let Some(bound_spec) = for_values else {
                anyhow::bail!("partition bound specification is missing");
            };
            let key = crate::partitioning::PartitionKey::parse(&key_text)?;
            let types = crate::partitioning::key_types(&parent, &key);
            let bound = crate::partitioning::parse_bound(&bound_spec, &key, &types)?;
            self.check_partition_bound(ctx, &parent, &key, &types, &bound, table_only, None)?;
            // The partition takes the parent's columns (and their defaults)
            // and CHECK constraints.
            columns = parent
                .columns
                .iter()
                .map(|c| ColumnDef {
                    name: c.name.clone(),
                    data_type: c.data_type.clone(),
                    nullable: c.nullable,
                    unique: false,
                    primary: false,
                    default: c
                        .default_expr
                        .as_deref()
                        .and_then(|e| serde_json::from_str(e).ok()),
                    sequence: None,
                })
                .collect();
            constraints.extend(
                parent
                    .constraints
                    .iter()
                    .filter(|c| matches!(c, nodus_catalog::TableConstraint::Check { .. }))
                    .cloned(),
            );
            parents = vec![parent];
            partition_bound_text = Some(crate::partitioning::render_bound(&bound));
        } else if !parents.is_empty() {
            // The parents' columns lead the new table's, and their CHECK
            // constraints come along; a conflict fails before anything is made.
            let (merged, inherited_checks) = self.merge_inherited(ctx, &parents, columns)?;
            columns = merged;
            constraints.extend(inherited_checks);
        }
        // Whether a column is generated — stored or virtual.
        let is_generated = |c: &ColumnDef| {
            c.default.as_ref().is_some_and(|d| {
                MemExecutor::generation_expr(d).is_some() || MemExecutor::virtual_expr(d).is_some()
            })
        };
        // A key of the new table's own: its columns must exist, no part may
        // be a generated column, and every unique constraint must cover it.
        if let Some(key_text) = &partition_by {
            let key = crate::partitioning::PartitionKey::parse(key_text)?;
            let generated_key_error = |column: &str| -> anyhow::Error {
                crate::error_fields::DbError::new("cannot use generated column in partition key")
                    .detail(format!("Column \"{column}\" is a generated column."))
                    .into()
            };
            for part in &key.columns {
                // A part is a column name or an expression; an expression's
                // references must exist.
                if let Some(column) = columns.iter().find(|c| &c.name == part) {
                    if is_generated(column) {
                        return Err(generated_key_error(&column.name));
                    }
                    continue;
                }
                let mut refs = Vec::new();
                if let Ok(expr) = crate::partitioning::key_expression(part) {
                    crate::filter_eval::scalar_column_refs(&expr, &mut refs);
                }
                for r in &refs {
                    if let Some(column) = columns.iter().find(|c| c.name.eq_ignore_ascii_case(r))
                        && is_generated(column)
                    {
                        return Err(generated_key_error(&column.name));
                    }
                }
                if refs.is_empty() || refs.iter().any(|r| !columns.iter().any(|c| &c.name == r)) {
                    anyhow::bail!("column \"{part}\" named in partition key does not exist");
                }
            }
            let mut uniques: Vec<(&str, Vec<String>)> = Vec::new();
            let primary: Vec<String> = columns
                .iter()
                .filter(|c| c.primary)
                .map(|c| c.name.clone())
                .collect();
            if !primary.is_empty() {
                uniques.push(("PRIMARY KEY", primary));
            }
            for c in columns.iter().filter(|c| c.unique && !c.primary) {
                uniques.push(("UNIQUE", vec![c.name.clone()]));
            }
            for group in &unique_constraints {
                uniques.push(("UNIQUE", group.clone()));
            }
            for (kind, columns) in uniques {
                if let Some(missing) = key.columns.iter().find(|column| !columns.contains(column)) {
                    anyhow::bail!(DbError::new(
                        "unique constraint on partitioned table must include all partitioning columns"
                    )
                    .detail(format!(
                        "{kind} constraint on table \"{table_only}\" lacks column \"{missing}\" which is part of the partition key."
                    ))
                    .into_text());
                }
            }
        }
        self.reject_type_name(schema_name, table_only)?;
        for column in &columns {
            crate::user_types::check_type_exists(&column.data_type)?;
        }
        // A temporal key's period is its last column, a range or multirange
        // type.
        for (key_columns, period) in &key_temporal {
            let _ = key_columns;
            let Some(column) = columns.iter().find(|c| &c.name == period) else {
                anyhow::bail!("column \"{period}\" named in WITHOUT OVERLAPS does not exist");
            };
            if !crate::ranges::is_range_type(&column.data_type)
                && !crate::multiranges::is_multirange_type(&column.data_type)
            {
                anyhow::bail!(
                    "column \"{period}\" in WITHOUT OVERLAPS is not a range or multirange type"
                );
            }
        }
        // A generation expression reads the table's columns: each must
        // exist and must not itself be generated.
        {
            let generated: Vec<(String, bool)> = columns
                .iter()
                .map(|c| (c.name.clone(), is_generated(c)))
                .collect();
            for column in &columns {
                if let Some(expr) = column.default.as_ref().and_then(|d| {
                    MemExecutor::generation_expr(d).or_else(|| MemExecutor::virtual_expr(d))
                }) {
                    crate::dml::check_generation_refs(expr, &generated)?;
                }
            }
        }
        let constraints = name_check_constraints(table_only, &columns, constraints);
        // Foreign keys get their names and referenced columns, checked
        // against the referenced table's keys (the new table's own, for one
        // referencing itself).
        let keys = crate::referential::Keys {
            name: table_only.to_string(),
            columns: columns.iter().map(|c| c.name.clone()).collect(),
            types: columns.iter().map(|c| c.data_type.clone()).collect(),
            primary: columns
                .iter()
                .filter(|c| c.primary)
                .map(|c| c.name.clone())
                .collect(),
            unique: columns
                .iter()
                .filter(|c| c.unique && !c.primary)
                .map(|c| vec![c.name.clone()])
                .chain(unique_constraints.iter().cloned())
                .collect(),
            temporal: key_temporal
                .iter()
                .map(|(columns, _)| columns.clone())
                .collect(),
        };
        let constraints = constraints
            .into_iter()
            .map(|c| self.prepare_foreign_key(ctx, &keys, schema_name, c))
            .collect::<Result<Vec<_>>>()?;
        // A `serial` or identity column's sequence, validated before anything
        // is created.
        let owned_sequences = columns
            .iter()
            .filter_map(|c| {
                let spec = c.sequence.as_ref()?;
                let sequence = c
                    .default
                    .as_ref()
                    .and_then(crate::sequences::default_sequence)?;
                Some(crate::sequences::SequenceState::new(spec).map(|state| (sequence, state)))
            })
            .collect::<Result<Vec<_>>>()?;
        let descriptors: Vec<_> = columns
            .iter()
            .map(|c| ColumnDescriptor {
                id: nodus_catalog::ColumnId::new(),
                name: c.name.clone(),
                version: 1,
                created_at: UtcTimestamp::now(),
                updated_at: UtcTimestamp::now(),
                state: DescriptorState::Public,
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                // The default is stored as opaque serialized ScalarExpr and
                // evaluated by the executor at INSERT/UPDATE time.
                default_expr: c
                    .default
                    .as_ref()
                    .and_then(|e| serde_json::to_string(e).ok()),
                comment: None,
                statistics_target: -1,
            })
            .collect();

        let mut unique_cols = Vec::new();
        for (c, d) in columns.iter().zip(descriptors.iter()) {
            if c.unique {
                unique_cols.push((d.clone(), c.primary));
            }
        }
        // A temporal key's period column, by id (resolved before the
        // descriptors are moved into the table).
        let temporal_columns: Vec<(Vec<String>, nodus_catalog::ColumnId)> = key_temporal
            .iter()
            .filter_map(|(names, period)| {
                descriptors
                    .iter()
                    .find(|d| &d.name == period)
                    .map(|d| (names.clone(), d.id))
            })
            .collect();
        let temporal_column = |names: &[String]| -> Option<nodus_catalog::ColumnId> {
            temporal_columns
                .iter()
                .find(|(key_columns, _)| key_columns == names)
                .map(|(_, id)| *id)
        };
        // A virtual generated column is computed on read, so a key over it
        // cannot be maintained.
        let is_virtual = |d: &nodus_catalog::ColumnDescriptor| {
            MemExecutor::generated_kind(d).is_some_and(|(_, virtual_column)| virtual_column)
        };
        for (column, primary) in &unique_cols {
            if is_virtual(column) {
                anyhow::bail!(if *primary {
                    "primary keys on virtual generated columns are not supported"
                } else {
                    "unique constraints on virtual generated columns are not supported"
                });
            }
        }
        if unique_constraints.iter().flatten().any(|name| {
            descriptors
                .iter()
                .find(|d| &d.name == name)
                .is_some_and(is_virtual)
        }) {
            anyhow::bail!("unique constraints on virtual generated columns are not supported");
        }
        // Multi-column UNIQUE constraints, resolved to column ids up front so an
        // unknown column fails before the table is created.
        let unique_groups = unique_constraints
            .iter()
            .map(|names| {
                names
                    .iter()
                    .map(|n| {
                        descriptors
                            .iter()
                            .find(|d| &d.name == n)
                            .map(|d| d.id)
                            .ok_or_else(|| {
                                anyhow::anyhow!("column \"{n}\" named in key does not exist")
                            })
                    })
                    .collect::<Result<Vec<_>>>()
                    .map(|ids| {
                        let name = key_name(names)
                            .unwrap_or_else(|| format!("{table_only}_{}_key", names.join("_")));
                        let flags = key_flags(names);
                        (name, ids, flags)
                    })
            })
            .collect::<Result<Vec<_>>>()?;

        // The `INCLUDE (...)` columns a key constraint declared, by its
        // columns, resolved before the table is created.
        let key_include_ids = key_includes
            .iter()
            .map(|(names, include)| {
                Self::include_columns(&descriptors, include).map(|ids| (names.clone(), ids))
            })
            .collect::<Result<Vec<_>>>()?;
        let key_include = |columns: &[String]| -> Vec<nodus_catalog::ColumnId> {
            key_include_ids
                .iter()
                .find(|(names, _)| names == columns)
                .map(|(_, ids)| ids.clone())
                .unwrap_or_default()
        };
        let tbl = self.create_owned_relation(
            ctx,
            CreateTableRequest {
                id: nodus_catalog::TableId::new(),
                database_id: db.id,
                schema_id: sch.id,
                name: table_only.to_string(),
                columns: descriptors,
                constraints,
                view_query: None,
                materialized_query,
                parents: parents.iter().map(|p| p.id).collect(),
                partition_by: partition_by.clone(),
                partition_bound: partition_bound_text.clone(),
            },
        )?;

        // A composite primary key is one index per column, but its
        // deferrability belongs to the whole key.
        let primary_flags = key_flags(&primary_columns);
        for (col, primary) in unique_cols {
            let (deferrable, initially_deferred, nulls_not_distinct) = if primary {
                primary_flags
            } else {
                key_flags(std::slice::from_ref(&col.name))
            };
            let include_columns = key_include(std::slice::from_ref(&col.name));
            let period = if primary {
                temporal_column(&primary_columns)
            } else {
                None
            };
            let index = nodus_catalog::IndexDescriptor {
                id: nodus_catalog::IndexId::new(),
                name: if primary {
                    primary_name.clone()
                } else {
                    key_name(std::slice::from_ref(&col.name))
                        .unwrap_or_else(|| format!("{table_only}_{}_key", col.name))
                },
                version: 1,
                created_at: UtcTimestamp::now(),
                updated_at: UtcTimestamp::now(),
                state: DescriptorState::Public,
                index_type: if primary {
                    nodus_catalog::IndexType::Primary
                } else {
                    nodus_catalog::IndexType::Unique
                },
                index_state: nodus_catalog::IndexState::Ready,
                key_columns: vec![nodus_catalog::IndexColumn {
                    column_id: col.id,
                    descending: false,
                }],
                include_columns,
                unique: true,
                constraint: true,
                key_version: 3,
                deferrable,
                initially_deferred,
                nulls_not_distinct,
                period,
                global: false,
                predicate: None,
                expressions: vec![],
                comment: None,
            };
            self.catalog_writer.update_table_descriptor(
                nodus_catalog::TableDescriptorChange::AddIndex {
                    table_id: tbl.id,
                    index,
                },
            )?;
        }
        let key_columns_by_id = |ids: &[nodus_catalog::ColumnId]| -> Vec<String> {
            ids.iter()
                .filter_map(|id| {
                    tbl.columns
                        .iter()
                        .find(|c| c.id == *id)
                        .map(|c| c.name.clone())
                })
                .collect()
        };
        for (name, column_ids, flags) in unique_groups {
            let include_columns = key_include(&key_columns_by_id(&column_ids));
            let period = temporal_column(&key_columns_by_id(&column_ids));
            let index = nodus_catalog::IndexDescriptor {
                id: nodus_catalog::IndexId::new(),
                name,
                version: 1,
                created_at: UtcTimestamp::now(),
                updated_at: UtcTimestamp::now(),
                state: DescriptorState::Public,
                index_type: nodus_catalog::IndexType::Unique,
                index_state: nodus_catalog::IndexState::Ready,
                key_columns: column_ids
                    .into_iter()
                    .map(|column_id| nodus_catalog::IndexColumn {
                        column_id,
                        descending: false,
                    })
                    .collect(),
                include_columns,
                unique: true,
                constraint: true,
                key_version: 3,
                deferrable: flags.0,
                initially_deferred: flags.1,
                nulls_not_distinct: flags.2,
                period,
                global: false,
                predicate: None,
                expressions: vec![],
                comment: None,
            };
            self.catalog_writer.update_table_descriptor(
                nodus_catalog::TableDescriptorChange::AddIndex {
                    table_id: tbl.id,
                    index,
                },
            )?;
        }
        for (sequence, state) in owned_sequences {
            self.create_sequence(ctx, &sequence, state)?;
        }
        // A partition carries a copy of each of its parent's indexes.
        if partition_bound_text.is_some()
            && let Some(parent) = parents.first()
        {
            self.create_partition_indexes(&tbl, parent)?;
        }

        Ok(QueryOutput::tag("CREATE TABLE"))
    }

    /// The partition copies of a parent's indexes, named as PostgreSQL names
    /// them: `<partition>_pkey`, `<partition>_<columns>_key` for a
    /// constraint's, `<partition>_<columns>_idx` for a plain one.
    pub(crate) fn create_partition_indexes(
        &self,
        partition: &nodus_catalog::TableDescriptor,
        parent: &nodus_catalog::TableDescriptor,
    ) -> Result<()> {
        let fresh = self.catalog_reader.get_table_by_id(partition.id)?;
        let partition = &fresh;
        for index in &parent.indexes {
            // An expression key part has no column of its own.
            let names: Vec<String> = index
                .key_columns
                .iter()
                .map(|k| {
                    if k.column_id == crate::index_keys::EXPRESSION_KEY {
                        "expr".to_string()
                    } else {
                        parent
                            .columns
                            .iter()
                            .find(|c| c.id == k.column_id)
                            .map(|c| c.name.clone())
                            .unwrap_or_default()
                    }
                })
                .collect();
            // A partition that already has an index over the same columns
            // keeps it, as PostgreSQL attaches it rather than making one —
            // but a constraint's own index belongs to that constraint.
            let covered = partition.indexes.iter().any(|existing| {
                let existing_names: Vec<String> = existing
                    .key_columns
                    .iter()
                    .filter_map(|k| {
                        partition
                            .columns
                            .iter()
                            .find(|c| c.id == k.column_id)
                            .map(|c| c.name.clone())
                    })
                    .collect();
                existing_names == names
                    && existing.constraint == index.constraint
                    && existing.unique == index.unique
                    && existing.predicate.as_ref().map(|p| &p.sql)
                        == index.predicate.as_ref().map(|p| &p.sql)
            });
            if covered {
                continue;
            }
            let name = match index.index_type {
                nodus_catalog::IndexType::Primary => format!("{}_pkey", partition.name),
                nodus_catalog::IndexType::Unique if index.constraint => {
                    format!("{}_{}_key", partition.name, names.join("_"))
                }
                _ => format!("{}_{}_idx", partition.name, names.join("_")),
            };
            let key_columns = index
                .key_columns
                .iter()
                .filter_map(|k| {
                    if k.column_id == crate::index_keys::EXPRESSION_KEY {
                        return Some(nodus_catalog::IndexColumn {
                            column_id: crate::index_keys::EXPRESSION_KEY,
                            descending: k.descending,
                        });
                    }
                    parent
                        .columns
                        .iter()
                        .find(|c| c.id == k.column_id)
                        .and_then(|c| {
                            partition
                                .columns
                                .iter()
                                .find(|p| p.name == c.name)
                                .map(|p| nodus_catalog::IndexColumn {
                                    column_id: p.id,
                                    descending: k.descending,
                                })
                        })
                })
                .collect();
            let mirror = nodus_catalog::IndexDescriptor {
                id: nodus_catalog::IndexId::new(),
                name,
                version: 1,
                created_at: UtcTimestamp::now(),
                updated_at: UtcTimestamp::now(),
                state: DescriptorState::Public,
                index_type: index.index_type.clone(),
                index_state: nodus_catalog::IndexState::Ready,
                key_columns,
                include_columns: vec![],
                unique: index.unique,
                constraint: index.constraint,
                key_version: index.key_version,
                deferrable: index.deferrable,
                initially_deferred: index.initially_deferred,
                nulls_not_distinct: index.nulls_not_distinct,
                period: index.period.and_then(|id| {
                    parent
                        .columns
                        .iter()
                        .find(|c| c.id == id)
                        .and_then(|c| partition.columns.iter().find(|p| p.name == c.name))
                        .map(|p| p.id)
                }),
                global: index.global,
                predicate: index.predicate.clone(),
                expressions: index.expressions.clone(),
                comment: index.comment.clone(),
            };
            self.catalog_writer.update_table_descriptor(
                nodus_catalog::TableDescriptorChange::AddIndex {
                    table_id: partition.id,
                    index: mirror,
                },
            )?;
        }
        Ok(())
    }

    /// `CREATE SEQUENCE`.
    pub(crate) fn exec_create_sequence(
        &self,
        ctx: &ExecutionContext,
        name: String,
        if_not_exists: bool,
        spec: crate::sequences::SequenceSpec,
    ) -> Result<QueryOutput> {
        let state = crate::sequences::SequenceState::new(&spec)?;
        let (db_name, schema_name, table_only) = parse_object_name(&name)?;
        // A temporary relation's schema is made for the session on first use.
        let temp = crate::search_path::is_temp_schema(schema_name);
        if temp {
            self.ensure_temp_schema(ctx)?;
        }
        if self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)
            .is_ok()
        {
            if if_not_exists {
                self.notice(ctx, Self::exists_skipping(table_only));
                return Ok(QueryOutput::tag("CREATE SEQUENCE"));
            }
            anyhow::bail!("relation \"{table_only}\" already exists");
        }
        self.reject_type_name(schema_name, table_only)?;
        self.create_sequence(ctx, &name, state)?;
        Ok(QueryOutput::tag("CREATE SEQUENCE"))
    }

    /// Creates the sequence descriptor and its initial row in the SQL transaction.
    pub(crate) fn create_sequence(
        &self,
        ctx: &ExecutionContext,
        name: &str,
        state: crate::sequences::SequenceState,
    ) -> Result<()> {
        let columns = crate::sequences::SEQUENCE_COLUMNS
            .iter()
            .map(|(column, data_type)| ColumnDef {
                name: column.to_string(),
                data_type: data_type.to_string(),
                nullable: false,
                unique: false,
                primary: false,
                default: None,
                sequence: None,
            })
            .collect();
        self.exec_create_table(
            ctx,
            name.to_string(),
            columns,
            vec![],
            false,
            Default::default(),
            None,
            Vec::new(),
            (None, None, None),
        )?;
        let (db_name, schema_name, table_only) = parse_object_name(name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        self.write_row(
            &ctx.session_id,
            format!("{}:0", tbl.id),
            serde_json::to_string(&state.to_row())?,
        )
    }

    /// `DROP SEQUENCE`.
    pub(crate) fn exec_drop_sequence(
        &self,
        ctx: &ExecutionContext,
        names: Vec<String>,
        if_exists: bool,
    ) -> Result<QueryOutput> {
        for name in &names {
            let (db_name, schema_name, table_only) = parse_object_name(name)?;
            match self
                .catalog_reader
                .get_table(db_name, schema_name, table_only)
            {
                Ok(tbl) if crate::sequences::is_sequence(&tbl) => {
                    self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
                    self.catalog_writer.drop_table(tbl.id)?;
                }
                Ok(_) => anyhow::bail!("\"{table_only}\" is not a sequence"),
                Err(_) if if_exists => self.notice(
                    ctx,
                    DbError::new(format!(
                        "sequence \"{table_only}\" does not exist, skipping"
                    )),
                ),
                Err(_) => anyhow::bail!("sequence \"{table_only}\" does not exist"),
            }
        }
        Ok(QueryOutput::tag("DROP SEQUENCE"))
    }
    /// `ALTER SEQUENCE [IF EXISTS] name options`.
    pub(crate) fn exec_alter_sequence(
        &self,
        ctx: &ExecutionContext,
        name: String,
        if_exists: bool,
        change: crate::sequences::SequenceChange,
    ) -> Result<QueryOutput> {
        let (db_name, schema_name, sequence) = parse_object_name(&name)?;
        let tbl = match self
            .catalog_reader
            .get_table(db_name, schema_name, sequence)
        {
            Ok(tbl) if crate::sequences::is_sequence(&tbl) => tbl,
            Ok(_) => anyhow::bail!("\"{sequence}\" is not a sequence"),
            Err(_) if if_exists => {
                self.notice(
                    ctx,
                    DbError::new(format!("relation \"{sequence}\" does not exist, skipping")),
                );
                return Ok(QueryOutput::tag("ALTER SEQUENCE"));
            }
            Err(_) => anyhow::bail!("relation \"{sequence}\" does not exist"),
        };
        self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
        self.sequences.alter(&ctx.session_id, &name, &change)?;
        if let Some(new_name) = change.rename {
            if self
                .catalog_reader
                .get_table(db_name, schema_name, &new_name)
                .is_ok()
            {
                anyhow::bail!("relation \"{new_name}\" already exists");
            }
            self.catalog_writer.update_table_descriptor(
                nodus_catalog::TableDescriptorChange::RenameTable {
                    table_id: tbl.id,
                    new_name,
                },
            )?;
        }
        Ok(QueryOutput::tag("ALTER SEQUENCE"))
    }

    /// `CREATE TABLE ... AS <query>` / `SELECT ... INTO` / `CREATE
    /// MATERIALIZED VIEW`: runs the query, then creates a table with its
    /// output columns and types and, unless `WITH NO DATA`, inserts its rows.
    /// The command tag is `SELECT <n>`, as in PostgreSQL. A materialized view
    /// keeps its query for `REFRESH`.
    /// The columns `CREATE TABLE ... (LIKE source)` copies: names, types,
    /// and NOT NULL, and with `INCLUDING DEFAULTS` their defaults (an
    /// identity column's generator is not one).
    pub(crate) fn like_columns(&self, source: &str, defaults: bool) -> Result<Vec<ColumnDef>> {
        let (db_name, schema_name, table_only) = parse_object_name(source)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        Ok(tbl
            .columns
            .iter()
            .map(|c| ColumnDef {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                unique: false,
                primary: false,
                default: Self::column_default(c).filter(|d| {
                    defaults
                        && !matches!(d, ScalarExpr::Function { name, .. } if name == "__IDENTITY__")
                }),
                sequence: None,
            })
            .collect())
    }

    pub(crate) fn exec_create_table_as(
        &self,
        ctx: &ExecutionContext,
        name: String,
        query: LogicalPlan,
        if_not_exists: bool,
        (with_data, materialized): (bool, bool),
    ) -> Result<QueryOutput> {
        let (db_name, schema_name, table_only) = parse_object_name(&name)?;
        // A temporary relation's schema is made for the session on first use.
        let temp = crate::search_path::is_temp_schema(schema_name);
        if temp {
            self.ensure_temp_schema(ctx)?;
        }
        let command = if materialized {
            "CREATE MATERIALIZED VIEW"
        } else {
            "CREATE TABLE AS"
        };
        if self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)
            .is_ok()
        {
            if if_not_exists {
                self.notice(ctx, Self::exists_skipping(table_only));
                return Ok(QueryOutput::tag(command));
            }
            anyhow::bail!("relation \"{}\" already exists", table_only);
        }
        self.reject_type_name(schema_name, table_only)?;
        let materialized_query = if materialized {
            Some(self.bind_view_plan(&serde_json::to_string(&query)?))
        } else {
            None
        };
        // Without data, only the query's shape is needed.
        let query = if with_data { query } else { shape_only(query) };
        let out = self.execute_logical_inner(ctx, query)?;
        let mut columns: Vec<ColumnDef> = Vec::with_capacity(out.columns.len());
        for (col, ty) in out.columns.iter().zip(&out.types) {
            if columns.iter().any(|c| &c.name == col) {
                anyhow::bail!("column \"{col}\" specified more than once");
            }
            columns.push(ColumnDef {
                name: col.clone(),
                data_type: ty.clone(),
                nullable: true,
                unique: false,
                primary: false,
                default: None,
                sequence: None,
            });
        }
        self.exec_create_table(
            ctx,
            name.clone(),
            columns,
            vec![],
            false,
            Default::default(),
            materialized_query,
            Vec::new(),
            (None, None, None),
        )?;
        if !with_data {
            return Ok(QueryOutput::tag(command));
        }
        let rows: Vec<Vec<Value>> = out.rows.into_iter().map(|r| r.values).collect();
        let count = rows.len();
        if count > 0 {
            self.exec_insert(
                ctx,
                name,
                vec![],
                rows,
                Default::default(),
                None,
                (vec![], None, None),
            )?;
        }
        Ok(QueryOutput::tag(&format!("SELECT {count}")))
    }

    /// `REFRESH MATERIALIZED VIEW`: replaces the view's rows with its query's
    /// (or with none, `WITH NO DATA`).
    /// `COMMENT ON`: sets or removes the comment on a relation of `kind`,
    /// or on its column.
    pub(crate) fn exec_comment(
        &self,
        ctx: &ExecutionContext,
        kind: &str,
        relation: &str,
        column: Option<String>,
        comment: Option<String>,
    ) -> Result<QueryOutput> {
        match kind {
            "SCHEMA" => return self.exec_comment_schema(ctx, relation, comment),
            "TYPE" | "DOMAIN" => return self.exec_comment_type(ctx, kind, relation, comment),
            "INDEX" => return self.exec_comment_index(ctx, relation, comment),
            _ => {}
        }
        let (db_name, schema_name, table_only) = parse_object_name(relation)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)
            .map_err(|_| anyhow::anyhow!("relation \"{table_only}\" does not exist"))?;
        let sequence = crate::sequences::is_sequence(&tbl);
        let view = tbl.view_query.is_some();
        let materialized = tbl.materialized_query.is_some();
        let (fits, noun) = match kind {
            "VIEW" => (view, "a view"),
            "MATERIALIZED VIEW" => (materialized, "a materialized view"),
            "SEQUENCE" => (sequence, "a sequence"),
            "COLUMN" => (!sequence, "a table"),
            _ => (!view && !materialized && !sequence, "a table"),
        };
        if !fits {
            anyhow::bail!("\"{table_only}\" is not {noun}");
        }
        self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
        if let Some(column) = &column
            && !tbl.columns.iter().any(|c| &c.name == column)
        {
            anyhow::bail!("column \"{column}\" of relation \"{table_only}\" does not exist");
        }
        self.catalog_writer.update_table_descriptor(
            nodus_catalog::TableDescriptorChange::SetComment {
                table_id: tbl.id,
                column,
                comment: comment.filter(|c| !c.is_empty()),
            },
        )?;
        Ok(QueryOutput::tag("COMMENT"))
    }

    /// `COMMENT ON INDEX`: sets or removes the comment on an index, which
    /// `pg_description` reports as a comment on the index's `pg_class` entry.
    pub(crate) fn exec_comment_index(
        &self,
        ctx: &ExecutionContext,
        name: &str,
        comment: Option<String>,
    ) -> Result<QueryOutput> {
        let parts: Vec<String> = name
            .split('.')
            .map(|part| part.trim_matches('"').to_string())
            .collect();
        let (schema, index_name) = match parts.as_slice() {
            [index] => (None, index.clone()),
            [schema, index] => (Some(schema.clone()), index.clone()),
            [_, schema, index] => (Some(schema.clone()), index.clone()),
            _ => anyhow::bail!("improper qualified name (too many dotted names): {name}"),
        };
        // The name as PostgreSQL prints it back: its words, dot-joined.
        let written = parts.join(".");
        // A schema-qualified name must name a schema that exists.
        let schema_id = match &schema {
            Some(schema) if !Self::is_virtual_schema(schema) => Some(self.schema_id(schema)?),
            _ => None,
        };
        let tables = self.catalog_reader.list_all_tables("default")?;
        let in_schema =
            |tbl: &nodus_catalog::TableDescriptor| schema_id.is_none_or(|id| tbl.schema_id == id);
        let holder = tables
            .iter()
            .find(|tbl| in_schema(tbl) && tbl.indexes.iter().any(|i| i.name == index_name));
        let Some(tbl) = holder else {
            // A relation of that name that is no index gets its own error.
            if tables
                .iter()
                .any(|tbl| in_schema(tbl) && tbl.name == index_name)
            {
                anyhow::bail!("\"{index_name}\" is not an index");
            }
            anyhow::bail!("relation \"{written}\" does not exist");
        };
        self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
        self.catalog_writer.update_table_descriptor(
            nodus_catalog::TableDescriptorChange::SetIndexComment {
                table_id: tbl.id,
                index_name,
                comment: comment.filter(|c| !c.is_empty()),
            },
        )?;
        Ok(QueryOutput::tag("COMMENT"))
    }

    /// `COMMENT ON {FUNCTION | PROCEDURE | ROUTINE | AGGREGATE}`: the
    /// function's signature must find one — PostgreSQL's errors when it does
    /// not — though the comment itself is not stored: there are no
    /// user-defined functions to comment, and the built-ins keep
    /// PostgreSQL's own.
    pub(crate) fn exec_comment_function(
        &self,
        _ctx: &ExecutionContext,
        kind: &str,
        name: &str,
        arg_types: Option<&str>,
        _comment: Option<String>,
    ) -> Result<QueryOutput> {
        let parts: Vec<&str> = name.split('.').map(|p| p.trim_matches('"')).collect();
        let (schema, function) = match parts.as_slice() {
            [function] => (None, *function),
            [schema, function] => (Some(*schema), *function),
            [_, schema, function] => (Some(*schema), *function),
            _ => anyhow::bail!("improper qualified name (too many dotted names): {name}"),
        };
        if let Some(schema) = schema
            && !Self::is_virtual_schema(schema)
        {
            self.schema_id(schema)?;
        }
        let matches_kind = |prokind: &str| match kind {
            "AGGREGATE" => prokind == "a",
            "PROCEDURE" => prokind == "p",
            // PostgreSQL's function lookup takes aggregates and window
            // functions too.
            "FUNCTION" => matches!(prokind, "f" | "a" | "w"),
            _ => true,
        };
        let functions = crate::pg_catalog::builtin_functions();
        let candidates: Vec<&crate::pg_catalog::BuiltinFunction> = functions
            .iter()
            .filter(|f| f.name == function && matches_kind(f.kind))
            .collect();
        // Without a signature the name alone must find one function.
        let Some(arg_types) = arg_types else {
            return match candidates.as_slice() {
                [] => Err(
                    DbError::new(format!("could not find a function named \"{function}\""))
                        .code("42883")
                        .into(),
                ),
                [_] => Ok(QueryOutput::tag("COMMENT")),
                _ => Err(
                    DbError::new(format!("function name \"{function}\" is not unique"))
                        .code("42725")
                        .into(),
                ),
            };
        };
        let args = function_arg_types(arg_types);
        // An aggregate's signature takes at least one argument type.
        if kind == "AGGREGATE" && args.is_empty() {
            anyhow::bail!("syntax error at or near \")\"");
        }
        let oids: Vec<i64> = args.iter().map(|t| Self::pg_type_oid(t)).collect();
        if candidates.iter().any(|f| f.arg_types == oids) {
            return Ok(QueryOutput::tag("COMMENT"));
        }
        let types = oids
            .iter()
            .map(|oid| crate::functions::format_type_name(*oid))
            .collect::<Vec<_>>()
            .join(", ");
        // A signature PostgreSQL has, under another kind, says so.
        if functions
            .iter()
            .any(|f| f.name == function && f.arg_types == oids)
        {
            return Err(match kind {
                "PROCEDURE" => DbError::new(format!("{function}({types}) is not a procedure")),
                "AGGREGATE" => {
                    DbError::new(format!("function {function}({types}) is not an aggregate"))
                }
                _ => DbError::new(format!("function {function}({types}) does not exist")),
            }
            .code("42809")
            .into());
        }
        let noun = match kind {
            "AGGREGATE" => "aggregate",
            "PROCEDURE" => "procedure",
            _ => "function",
        };
        Err(
            DbError::new(format!("{noun} {function}({types}) does not exist"))
                .code("42883")
                .into(),
        )
    }

    /// `ALTER TABLE [ONLY] table ALTER [COLUMN] column SET STATISTICS n`:
    /// the column's statistics target, which `ANALYZE` then honors. `n` is
    /// between 0 (the column is not analyzed) and 10000; `DEFAULT` restores
    /// the session's `default_statistics_target`.
    pub(crate) fn exec_alter_column_statistics(
        &self,
        ctx: &ExecutionContext,
        target: &str,
    ) -> Result<QueryOutput> {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let tokens: Vec<Token> = Tokenizer::new(&sqlparser::dialect::PostgreSqlDialect {}, target)
            .tokenize()
            .unwrap_or_default()
            .into_iter()
            .filter(|t| !matches!(t, Token::Whitespace(_) | Token::EOF))
            .collect();
        let mut at = 0;
        let is_word = |at: usize, w: &str| matches!(tokens.get(at), Some(Token::Word(word)) if word.value.eq_ignore_ascii_case(w));
        if !is_word(at, "alter") || !is_word(at + 1, "table") {
            return Err(statement_syntax_error(&tokens, at));
        }
        at += 2;
        if is_word(at, "if") && is_word(at + 1, "exists") {
            at += 2;
        }
        let table_name = read_object_name(&tokens, &mut at);
        if table_name.is_empty() {
            return Err(statement_syntax_error(&tokens, at));
        }
        if !is_word(at, "alter") {
            return Err(statement_syntax_error(&tokens, at));
        }
        at += 1;
        if is_word(at, "column") {
            at += 1;
        }
        let column_name = read_object_name(&tokens, &mut at);
        if column_name.is_empty() || !is_word(at, "set") || !is_word(at + 1, "statistics") {
            return Err(statement_syntax_error(&tokens, at));
        }
        at += 2;
        // `SET STATISTICS DEFAULT` restores the default; `-1` means unset.
        let target = match tokens.get(at) {
            Some(Token::Word(word)) if word.value.eq_ignore_ascii_case("default") => -1,
            Some(Token::Number(number, false)) => {
                let value: i64 = number.parse().unwrap_or(-1);
                if !(0..=10000).contains(&value) {
                    return Err(crate::error_fields::DbError::new(format!(
                        "statistics target {value} is too large"
                    ))
                    .hint("Lower the target size.")
                    .into());
                }
                value as i32
            }
            // A negative or otherwise unreadable target, as PostgreSQL
            // reports it.
            Some(Token::Minus) | Some(Token::Number(_, true)) => {
                return Err(
                    crate::error_fields::DbError::new("statistics target 0 is too small")
                        .hint("Lower the target size.")
                        .into(),
                );
            }
            other => return Err(statement_syntax_error(&tokens, other.map_or(at, |_| at))),
        };
        // The table and the column must exist.
        let name = table_name.join(".");
        let (db_name, schema_name, table_only) = crate::planner::parse_object_name(&name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
        let column = column_name.last().cloned().unwrap_or_default();
        if !tbl
            .columns
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(&column))
        {
            return Err(crate::error_fields::DbError::new(format!(
                "column \"{column}\" of relation \"{}\" does not exist",
                tbl.name
            ))
            .into());
        }
        self.catalog_writer.update_table_descriptor(
            nodus_catalog::TableDescriptorChange::SetColumnStatisticsTarget {
                table_id: tbl.id,
                column_name: column,
                target,
            },
        )?;
        Ok(QueryOutput::tag("ALTER TABLE"))
    }

    /// `CREATE STATISTICS [IF NOT EXISTS] name [(kinds)] ON {column |
    /// (expression)} [, ...] FROM [ONLY] table`: PostgreSQL's errors for a
    /// missing table or column, for more than one relation, and for fewer
    /// than two targets. Nothing else happens — there is no
    /// extended-statistics planner to feed, so the object is not kept.
    pub(crate) fn exec_create_statistics(
        &self,
        ctx: &ExecutionContext,
        target: &str,
    ) -> Result<QueryOutput> {
        use sqlparser::tokenizer::{Token, Tokenizer};
        let tokens: Vec<Token> = Tokenizer::new(&sqlparser::dialect::PostgreSqlDialect {}, target)
            .tokenize()
            .unwrap_or_default()
            .into_iter()
            .filter(|t| !matches!(t, Token::Whitespace(_) | Token::EOF))
            .collect();
        let mut at = 0;
        let is_word = |at: usize, w: &str| matches!(tokens.get(at), Some(Token::Word(word)) if word.value.eq_ignore_ascii_case(w));
        let mut if_not_exists = false;
        if is_word(at, "if") {
            if !is_word(at + 1, "not") || !is_word(at + 2, "exists") {
                return Err(statement_syntax_error(&tokens, at + 1));
            }
            if_not_exists = true;
            at += 3;
        }
        // The statistics object's name: its schema must exist.
        let name = read_object_name(&tokens, &mut at);
        if let Some(schema) = name.iter().rev().nth(1)
            && name.len() > 1
            && !Self::is_virtual_schema(schema)
        {
            self.schema_id(schema)?;
        }
        if name.is_empty() {
            return Err(statement_syntax_error(&tokens, at));
        }
        // `(kinds)`: which statistics to gather.
        let mut kinds: Vec<char> = Vec::new();
        if tokens.get(at) == Some(&Token::LParen) {
            let mut depth = 0usize;
            let mut closed = false;
            while at < tokens.len() {
                match &tokens[at] {
                    Token::LParen => depth += 1,
                    Token::RParen => {
                        depth -= 1;
                        if depth == 0 {
                            at += 1;
                            closed = true;
                            break;
                        }
                    }
                    Token::Word(word) if depth == 1 => {
                        let kind = match word.value.to_ascii_lowercase().as_str() {
                            "ndistinct" => 'd',
                            "dependencies" => 'f',
                            "mcv" => 'm',
                            other => {
                                return Err(DbError::new(format!(
                                    "unrecognized statistics kind \"{other}\""
                                ))
                                .code("42601")
                                .into());
                            }
                        };
                        kinds.push(kind);
                    }
                    _ => {}
                }
                at += 1;
            }
            if !closed {
                return Err(statement_syntax_error(&tokens, tokens.len()));
            }
        }
        if !is_word(at, "on") {
            return Err(statement_syntax_error(&tokens, at));
        }
        at += 1;
        // The keys: plain columns, or parenthesized expressions.
        let mut columns: Vec<String> = Vec::new();
        let mut expressions: Vec<String> = Vec::new();
        let mut targets = 0usize;
        loop {
            match tokens.get(at) {
                Some(Token::LParen) => {
                    let open = at;
                    let mut depth = 0usize;
                    while at < tokens.len() {
                        match tokens[at] {
                            Token::LParen => depth += 1,
                            Token::RParen => {
                                depth -= 1;
                                if depth == 0 {
                                    break;
                                }
                            }
                            _ => {}
                        }
                        at += 1;
                    }
                    if depth > 0 || at == open + 1 {
                        return Err(statement_syntax_error(&tokens, tokens.len()));
                    }
                    expressions.push(render_expression_tokens(&tokens[open + 1..at]));
                    at += 1;
                    targets += 1;
                }
                Some(Token::Word(word)) => {
                    columns.push(match word.quote_style {
                        Some(_) => word.value.clone(),
                        None => word.value.to_lowercase(),
                    });
                    targets += 1;
                    at += 1;
                }
                _ => return Err(statement_syntax_error(&tokens, at)),
            }
            if tokens.get(at) == Some(&Token::Comma) {
                at += 1;
            } else {
                break;
            }
        }
        if !is_word(at, "from") {
            return Err(statement_syntax_error(&tokens, at));
        }
        at += 1;
        if is_word(at, "only") {
            at += 1;
        }
        // The table, whose schema and then existence must hold.
        let table = read_object_name(&tokens, &mut at);
        if table.is_empty() {
            return Err(statement_syntax_error(&tokens, at));
        }
        if let Some(schema) = table.iter().rev().nth(1)
            && table.len() > 1
            && !Self::is_virtual_schema(schema)
        {
            self.schema_id(schema)?;
        }
        let written = table.join(".");
        let (db_name, schema_name, table_only) = parse_object_name(&written)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)
            .map_err(|_| anyhow::anyhow!("relation \"{written}\" does not exist"))?;
        if tokens.get(at) == Some(&Token::Comma) {
            return Err(
                DbError::new("only a single relation is allowed in CREATE STATISTICS")
                    .code("0A000")
                    .into(),
            );
        }
        if at < tokens.len() {
            return Err(statement_syntax_error(&tokens, at));
        }
        for column in &columns {
            if !tbl.columns.iter().any(|c| &c.name == column) {
                anyhow::bail!("column \"{column}\" does not exist");
            }
        }
        if columns.len() < 2 && expressions.len() != 1 {
            return Err(
                DbError::new("extended statistics require at least 2 columns")
                    .code("42P17")
                    .into(),
            );
        }
        if expressions.len() == 1 && columns.is_empty() && !kinds.is_empty() {
            return Err(DbError::new(
                "when building statistics on a single expression, statistics kinds may not be specified",
            )
            .code("0A000")
            .into());
        }
        // The keys in the order each is declared, resolved to attribute
        // numbers.
        let mut keys: Vec<crate::statistics::StatisticsKey> = Vec::new();
        for text in &expressions {
            keys.push(crate::statistics::StatisticsKey::Expression { text: text.clone() });
        }
        for column in &columns {
            let attnum = tbl
                .columns
                .iter()
                .position(|c| &c.name == column)
                .map(|index| index as i32 + 1)
                .unwrap_or(0);
            keys.push(crate::statistics::StatisticsKey::Column { attnum });
        }
        // The kinds in PostgreSQL's own order: ndistinct, dependencies, MCV,
        // and expression statistics whenever there are expressions. No kinds
        // means all three.
        let requested = kinds.clone();
        // Without kinds, all three are built — but only for an object of two
        // or more keys; a single expression gets its own statistics only.
        let all = requested.is_empty() && targets >= 2;
        let mut kinds: Vec<char> = Vec::new();
        if all || requested.contains(&'d') {
            kinds.push('d');
        }
        if all || requested.contains(&'f') {
            kinds.push('f');
        }
        if all || requested.contains(&'m') {
            kinds.push('m');
        }
        if !expressions.is_empty() {
            kinds.push('e');
        }
        let object_name = name.join(".");
        if if_not_exists && crate::statistics::find(&object_name).is_some() {
            self.notice(
                ctx,
                DbError::new(format!(
                    "statistics object \"{}\" already exists, skipping",
                    name.last().cloned().unwrap_or_default()
                )),
            );
            return Ok(QueryOutput::tag("CREATE STATISTICS"));
        }
        self.exec_create_statistics_full(ctx, object_name, keys, kinds, &tbl)
    }

    /// `REINDEX { INDEX | TABLE | SCHEMA | DATABASE | SYSTEM } [CONCURRENTLY]
    /// name`: the target must exist — PostgreSQL's errors when it does not —
    /// though no index is rebuilt (there is nothing to rebuild).
    pub(crate) fn exec_reindex(&self, ctx: &ExecutionContext, target: &str) -> Result<QueryOutput> {
        let (kind, concurrently, name) = parse_reindex_target(target)?;
        // `CONCURRENTLY`, and the whole-schema and whole-database forms, need
        // a transaction of their own.
        let in_transaction_block = self.in_transaction_block(ctx);
        if in_transaction_block && concurrently {
            return Err(
                DbError::new("REINDEX CONCURRENTLY cannot run inside a transaction block")
                    .code("25001")
                    .into(),
            );
        }
        let whole = match kind {
            ReindexKind::Schema => Some("SCHEMA"),
            ReindexKind::Database => Some("DATABASE"),
            ReindexKind::System => Some("SYSTEM"),
            _ => None,
        };
        if let Some(word) = whole
            && in_transaction_block
        {
            return Err(DbError::new(format!(
                "REINDEX {word} cannot run inside a transaction block"
            ))
            .code("25001")
            .into());
        }
        // The name as PostgreSQL prints it back: its words, lower-cased and
        // dot-joined as written.
        let written = name.join(".");
        match kind {
            ReindexKind::Index | ReindexKind::Table => {
                let (schema, object) = match name.as_slice() {
                    [object] => (None, object),
                    [schema, object] => (Some(schema), object),
                    [db, schema, object] => {
                        if db != "default" {
                            return Err(DbError::new(format!(
                                "cross-database references are not implemented: \"{written}\""
                            ))
                            .code("0A000")
                            .into());
                        }
                        (Some(schema), object)
                    }
                    _ => unreachable!("a REINDEX name has one to three words"),
                };
                // A schema-qualified name must name a schema that exists.
                let schema_id = match schema {
                    Some(schema) if !Self::is_virtual_schema(schema) => {
                        Some(self.schema_id(schema)?)
                    }
                    _ => None,
                };
                let found = if kind == ReindexKind::Index {
                    self.catalog_reader
                        .list_all_tables("default")?
                        .iter()
                        .any(|t| {
                            t.indexes.iter().any(|i| i.name == *object)
                                && schema_id.is_none_or(|id| t.schema_id == id)
                        })
                } else {
                    // A table, resolved as any relation name is — through
                    // the search path when it is not schema-qualified.
                    let (db, schema_name, table_only) = parse_object_name(&written)?;
                    self.catalog_reader
                        .get_table(db, schema_name, table_only)
                        .is_ok()
                        || Self::is_pg_catalog_virtual_table_name(table_only)
                };
                if !found {
                    anyhow::bail!("relation \"{written}\" does not exist");
                }
            }
            ReindexKind::Schema => {
                let name = written;
                if !Self::is_virtual_schema(&name) {
                    self.schema_id(&name)?;
                }
            }
            // `REINDEX SYSTEM` and `REINDEX DATABASE` name the database to
            // reindex: the open one, the only one there is.
            ReindexKind::System | ReindexKind::Database => {
                if concurrently && kind == ReindexKind::System {
                    return Err(DbError::new("cannot reindex system catalogs concurrently")
                        .code("0A000")
                        .into());
                }
                if !name.is_empty() && written != "default" {
                    return Err(DbError::new("can only reindex the currently open database")
                        .code("0A000")
                        .into());
                }
            }
        }
        Ok(QueryOutput::tag("REINDEX"))
    }

    /// The id of schema `name`, or PostgreSQL's error for a missing one.
    fn schema_id(&self, name: &str) -> Result<nodus_catalog::SchemaId> {
        self.catalog_reader
            .get_schema("default", name)
            .map(|schema| schema.id)
            .map_err(|_| crate::schemas::missing_schema(name))
    }

    pub(crate) fn exec_refresh_materialized_view(
        &self,
        ctx: &ExecutionContext,
        name: String,
        with_data: bool,
    ) -> Result<QueryOutput> {
        let (db_name, schema_name, table_only) = parse_object_name(&name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        let Some(query) = &tbl.materialized_query else {
            anyhow::bail!("\"{table_only}\" is not a materialized view");
        };
        self.authorize(ctx, Action::Insert, ResourceRef::Table(tbl.id))?;
        let rows: Vec<Vec<Value>> = if with_data {
            let plan: LogicalPlan = serde_json::from_str(query)?;
            crate::cte_scope::isolated(|| self.execute_logical_inner(ctx, plan))?
                .rows
                .into_iter()
                .map(|r| r.values)
                .collect()
        } else {
            Vec::new()
        };
        for (key, row) in self.scan_rows_keyed(tbl.id, &ctx.session_id)? {
            self.remove_row(ctx, &tbl, &key, &row)?;
        }
        if !rows.is_empty() {
            self.exec_insert(
                ctx,
                name,
                vec![],
                rows,
                Default::default(),
                None,
                (vec![], None, None),
            )?;
        }
        Ok(QueryOutput::tag("REFRESH MATERIALIZED VIEW"))
    }

    /// The error for changing a materialized view's rows directly.
    pub(crate) fn reject_materialized_view(tbl: &nodus_catalog::TableDescriptor) -> Result<()> {
        if tbl.materialized_query.is_some() {
            anyhow::bail!("cannot change materialized view \"{}\"", tbl.name);
        }
        Ok(())
    }
    pub(crate) fn exec_create_view(
        &self,
        ctx: &ExecutionContext,
        name: String,
        query: Box<LogicalPlan>,
        or_replace: bool,
    ) -> Result<QueryOutput> {
        if let Some(output) = self.register_iceberg(ctx, &name, &query, or_replace)? {
            return Ok(output);
        }
        let (db_name, schema_name, view_only) = parse_object_name(&name)?;
        // A temporary relation's schema is made for the session on first use.
        let temp = crate::search_path::is_temp_schema(schema_name);
        if temp {
            self.ensure_temp_schema(ctx)?;
        }
        let db = self.catalog_reader.get_database(db_name)?;
        let sch = self.catalog_reader.get_schema(db_name, schema_name)?;
        if !temp {
            self.authorize(ctx, Action::CreateTable, ResourceRef::Schema(sch.id))?;
        }
        let existing = self
            .catalog_reader
            .get_table(db_name, schema_name, view_only)
            .ok();
        match &existing {
            Some(tbl) if !or_replace => {
                anyhow::bail!("relation \"{}\" already exists", tbl.name)
            }
            Some(tbl) if tbl.view_query.is_none() => {
                anyhow::bail!("\"{}\" is not a view", tbl.name)
            }
            Some(tbl) => self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?,
            None => self.reject_type_name(schema_name, view_only)?,
        }

        // The view's columns are its query's; stored, the query runs on
        // every read.
        let view_query_json = self.bind_view_plan(&serde_json::to_string(&*query)?);
        let out =
            crate::session_env::describe(|| self.execute_logical_inner(ctx, shape_only(*query)))?;
        let view_cols = out
            .columns
            .iter()
            .enumerate()
            .map(|(i, cname)| ColumnDescriptor {
                id: nodus_catalog::ColumnId::new(),
                name: cname.clone(),
                version: 1,
                created_at: UtcTimestamp::now(),
                updated_at: UtcTimestamp::now(),
                state: DescriptorState::Public,
                data_type: out
                    .types
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| "VARCHAR".to_string()),
                nullable: true,
                default_expr: None,
                comment: None,
                statistics_target: -1,
            })
            .collect();
        if let Some(tbl) = existing {
            self.catalog_writer.drop_table(tbl.id)?;
        }
        self.create_owned_relation(
            ctx,
            CreateTableRequest {
                id: nodus_catalog::TableId::new(),
                database_id: db.id,
                schema_id: sch.id,
                name: view_only.to_string(),
                columns: view_cols,
                constraints: vec![],
                view_query: Some(view_query_json),
                materialized_query: None,
                parents: Vec::new(),
                partition_by: None,
                partition_bound: None,
            },
        )?;

        Ok(QueryOutput::tag("CREATE VIEW"))
    }
    /// `DROP TABLE`, `DROP VIEW`, or `DROP MATERIALIZED VIEW` of `names`,
    /// each only of its own kind. The foreign keys referencing a dropped
    /// relation and the views reading it depend on it: they must be dropped
    /// with it, and with `cascade` they are.
    pub(crate) fn exec_drop_relations(
        &self,
        ctx: &ExecutionContext,
        kind: RelationKind,
        names: Vec<String>,
        if_exists: bool,
        cascade: bool,
    ) -> Result<QueryOutput> {
        let mut targets: Vec<nodus_catalog::TableDescriptor> = Vec::new();
        for name in &names {
            let (db_name, schema_name, relation) = parse_object_name(name)?;
            let Ok(tbl) = self
                .catalog_reader
                .get_table(db_name, schema_name, relation)
            else {
                if if_exists {
                    self.notice(
                        ctx,
                        DbError::new(format!(
                            "{} \"{relation}\" does not exist, skipping",
                            kind.noun()
                        )),
                    );
                    continue;
                }
                anyhow::bail!("{} \"{relation}\" does not exist", kind.noun());
            };
            if RelationKind::of(&tbl) != Some(kind) {
                anyhow::bail!("\"{relation}\" is not {}", kind.article_noun());
            }
            self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
            if !targets.iter().any(|t| t.id == tbl.id) {
                targets.push(tbl);
            }
        }
        // A partitioned table takes its partitions with it.
        for target in targets.clone() {
            if target.partition_by.is_some() {
                for descendant in self.descendants("default", target.id)? {
                    if !targets.iter().any(|t| t.id == descendant.id) {
                        targets.push(descendant);
                    }
                }
            }
        }
        let dependents = self.dependents(&targets)?;
        if !dependents.is_empty() && !cascade {
            let message = match targets.as_slice() {
                [only] => format!(
                    "cannot drop {} {} because other objects depend on it",
                    kind.noun(),
                    only.name
                ),
                _ => {
                    "cannot drop desired object(s) because other objects depend on them".to_string()
                }
            };
            let detail: Vec<String> = dependents.iter().map(|d| d.description.clone()).collect();
            return Err(crate::error_fields::DbError::new(message)
                .detail(detail.join("\n"))
                .hint("Use DROP ... CASCADE to drop the dependent objects too.")
                .into());
        }
        match dependents.as_slice() {
            [] => {}
            [only] => self.notice(
                ctx,
                DbError::new(format!("drop cascades to {}", only.object_description())),
            ),
            many => self.notice(
                ctx,
                DbError::new(format!("drop cascades to {} other objects", many.len())).detail(
                    many.iter()
                        .map(|d| format!("drop cascades to {}", d.object_description()))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
            ),
        }
        for dependent in &dependents {
            match &dependent.object {
                Dependent::Constraint { table, name } => {
                    self.catalog_writer.update_table_descriptor(
                        nodus_catalog::TableDescriptorChange::DropConstraint {
                            table_id: *table,
                            name: name.clone(),
                        },
                    )?;
                }
                Dependent::View(view) => self.drop_relation(view)?,
                Dependent::ChildTable(child) => {
                    // The child's own descendants go first, deepest last; one
                    // an earlier dependent already dropped is skipped.
                    for descendant in self.descendants("default", child.id)?.into_iter().rev() {
                        if self.catalog_reader.get_table_by_id(descendant.id).is_ok() {
                            self.drop_relation(&descendant)?;
                        }
                    }
                    if self.catalog_reader.get_table_by_id(child.id).is_ok() {
                        self.drop_relation(child)?;
                    }
                }
            }
        }
        for tbl in &targets {
            // A table's extended statistics objects go with it, silently.
            for object in self.statistics_objects(tbl.id) {
                self.catalog_writer.drop_table(object.id)?;
            }
            self.drop_relation(tbl)?;
        }
        Ok(QueryOutput::tag(kind.tag()))
    }

    /// The notice for `CREATE ... IF NOT EXISTS` of a relation that exists.
    fn exists_skipping(relation: &str) -> DbError {
        DbError::new(format!("relation \"{relation}\" already exists, skipping")).code("42P07")
    }

    /// Drops `tbl` from the catalog, with the sequence a `serial` or
    /// identity column of it owns.
    pub(crate) fn drop_relation(&self, tbl: &nodus_catalog::TableDescriptor) -> Result<()> {
        self.catalog_writer.drop_table(tbl.id)?;
        for column in &tbl.columns {
            let Some(sequence) = crate::sequences::owned_by_column(&tbl.name, column) else {
                continue;
            };
            // An unqualified name is the table's schema's.
            let sequence = if sequence.contains('.') {
                sequence
            } else {
                format!("{}.{sequence}", self.schema_name_of(tbl))
            };
            let (db, schema, seq) = parse_object_name(&sequence)?;
            if let Ok(seq_tbl) = self.catalog_reader.get_table(db, schema, seq)
                && crate::sequences::is_sequence(&seq_tbl)
            {
                self.catalog_writer.drop_table(seq_tbl.id)?;
            }
        }
        Ok(())
    }

    /// The objects depending on `targets` that are not among them, as
    /// PostgreSQL lists them: the foreign keys referencing each target and
    /// the views reading it, each such view followed by those reading it.
    pub(crate) fn dependents(
        &self,
        targets: &[nodus_catalog::TableDescriptor],
    ) -> Result<Vec<DependentObject>> {
        let mut tables = self.catalog_reader.list_all_tables("default")?;
        tables.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.name.cmp(&b.name)));
        let mut found: Vec<DependentObject> = Vec::new();
        let mut seen: Vec<nodus_catalog::TableId> = targets.iter().map(|t| t.id).collect();
        fn views_of(
            relation: &nodus_catalog::TableDescriptor,
            tables: &[nodus_catalog::TableDescriptor],
            seen: &mut Vec<nodus_catalog::TableId>,
            found: &mut Vec<DependentObject>,
        ) {
            for view in tables {
                let Some(query) = view
                    .view_query
                    .as_ref()
                    .or(view.materialized_query.as_ref())
                else {
                    continue;
                };
                if seen.contains(&view.id) || !plan_reads(query, &relation.name) {
                    continue;
                }
                seen.push(view.id);
                let kind = RelationKind::of(view).unwrap_or(RelationKind::View);
                let relation_kind = RelationKind::of(relation).unwrap_or(RelationKind::Table);
                found.push(DependentObject {
                    description: format!(
                        "{} {} depends on {} {}",
                        kind.noun(),
                        view.name,
                        relation_kind.noun(),
                        relation.name
                    ),
                    object: Dependent::View(view.clone()),
                });
                views_of(view, tables, seen, found);
            }
        }
        for target in targets {
            // A child table depends on its parent.
            for child in self.descendants("default", target.id)? {
                if targets.iter().any(|t| t.id == child.id) || seen.contains(&child.id) {
                    continue;
                }
                seen.push(child.id);
                let parent = child
                    .parents
                    .first()
                    .and_then(|id| tables.iter().find(|t| t.id == *id))
                    .map(|t| t.name.clone())
                    .unwrap_or_else(|| target.name.clone());
                found.push(DependentObject {
                    description: format!("table {} depends on table {}", child.name, parent),
                    object: Dependent::ChildTable(child),
                });
            }
            for reference in self.references_to(target)? {
                if targets.iter().any(|t| t.id == reference.child.id) {
                    continue;
                }
                found.push(DependentObject {
                    description: format!(
                        "constraint {} on table {} depends on {} {}",
                        reference.name,
                        reference.child.name,
                        RelationKind::of(target)
                            .unwrap_or(RelationKind::Table)
                            .noun(),
                        target.name
                    ),
                    object: Dependent::Constraint {
                        table: reference.child.id,
                        name: reference.name.clone(),
                    },
                });
            }
            views_of(target, &tables, &mut seen, &mut found);
        }
        Ok(found)
    }

    /// `CREATE [UNIQUE] INDEX [name] ON table (columns) [WHERE predicate]`.
    pub(crate) fn exec_create_index(
        &self,
        ctx: &ExecutionContext,
        name: String,
        table_name: String,
        (columns, expressions, descending): (Vec<String>, Vec<Option<String>>, Vec<bool>),
        (unique, nulls_not_distinct, predicate): (bool, bool, Option<String>),
        if_not_exists: bool,
        include: Vec<String>,
        concurrently: bool,
    ) -> Result<QueryOutput> {
        if concurrently && self.in_transaction_block(ctx) {
            return Err(DbError::new(
                "CREATE INDEX CONCURRENTLY cannot run inside a transaction block",
            )
            .code("25001")
            .into());
        }
        let (db_name, schema_name, table_only) = parse_object_name(&table_name)?;
        let tbl = self
            .catalog_reader
            .get_table(db_name, schema_name, table_only)?;
        self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
        Self::reject_iceberg_mutation(&tbl)?;
        let name = if name.is_empty() {
            self.unused_relation_name(&format!("{table_only}_{}_idx", columns.join("_")))?
        } else {
            name
        };
        if self.relation_name_taken(&name)? {
            if if_not_exists {
                self.notice(ctx, Self::exists_skipping(&name));
                return Ok(QueryOutput::tag("CREATE INDEX"));
            }
            anyhow::bail!("relation \"{}\" already exists", name);
        }
        let index_type = if unique {
            nodus_catalog::IndexType::Unique
        } else {
            nodus_catalog::IndexType::LocalSecondary
        };
        // Key parts that are expressions have no column; the rest are
        // looked up by name.
        let plain: Vec<String> = columns
            .iter()
            .zip(expressions.iter().chain(std::iter::repeat(&None)))
            .filter(|(_, e)| e.is_none())
            .map(|(c, _)| c.clone())
            .collect();
        // A virtual generated column is computed on read, so no index — key,
        // expression, or INCLUDE — can hold it.
        let virtual_column = |name: &str| {
            let bare = name.rsplit('.').next().unwrap_or(name);
            tbl.columns
                .iter()
                .find(|c| c.name == bare)
                .is_some_and(|c| Self::generated_kind(c).is_some_and(|(_, virtual_)| virtual_))
        };
        if plain
            .iter()
            .chain(include.iter())
            .any(|column| virtual_column(column))
        {
            anyhow::bail!("indexes on virtual generated columns are not supported");
        }
        for sql in expressions.iter().flatten() {
            let lowered = sqlparser::parser::Parser::new(&sqlparser::dialect::PostgreSqlDialect {})
                .try_with_sql(sql)
                .and_then(|mut parser| parser.parse_expr())
                .ok()
                .and_then(|parsed| crate::planner::lower_scalar(&parsed, &[]));
            let Some(lowered) = lowered else { continue };
            let mut refs = Vec::new();
            crate::filter_eval::scalar_column_refs(&lowered, &mut refs);
            if refs.iter().any(|name| virtual_column(name)) {
                anyhow::bail!("indexes on virtual generated columns are not supported");
            }
        }
        // A geometric column has no default operator class for btree.
        for column in &plain {
            let data_type = tbl
                .columns
                .iter()
                .find(|c| c.name == *column)
                .map(|c| c.data_type.clone())
                .unwrap_or_default();
            let no_btree_class = crate::geometric::Kind::of(&data_type)
                .map(|kind| kind.name().to_string())
                .or_else(|| crate::jsonpath::is_type(&data_type).then(|| "jsonpath".to_string()));
            if let Some(name) = no_btree_class {
                anyhow::bail!(
                    "{}",
                    crate::error_fields::DbError::new(format!(
                        "data type {} has no default operator class for access method \"btree\"",
                        name
                    ))
                    .code("42704")
                    .hint(
                        "You must specify an operator class for the index or define a default operator class for the data type."
                    )
                    .into_text()
                );
            }
        }
        let mut index = Self::new_index(&tbl, name, index_type, &plain, predicate, false)?;
        index.nulls_not_distinct = nulls_not_distinct;
        index.include_columns = Self::include_columns(&tbl.columns, &include)?;
        if expressions.iter().any(Option::is_some) {
            let mut plain_keys = index.key_columns.into_iter();
            index.key_columns = expressions
                .iter()
                .map(|e| match e {
                    Some(_) => Some(nodus_catalog::IndexColumn {
                        column_id: crate::index_keys::EXPRESSION_KEY,
                        descending: false,
                    }),
                    None => plain_keys.next(),
                })
                .collect::<Option<Vec<_>>>()
                .unwrap_or_default();
            index.expressions = expressions
                .iter()
                .flatten()
                .map(|sql| nodus_catalog::Expression { sql: sql.clone() })
                .collect();
        }
        for (key, descending) in index.key_columns.iter_mut().zip(&descending) {
            key.descending = *descending;
        }
        // A unique index on a partitioned table must cover its key.
        if unique && let Some(key_text) = &tbl.partition_by {
            let key = crate::partitioning::PartitionKey::parse(key_text)?;
            if let Some(missing) = key.columns.iter().find(|column| !plain.contains(column)) {
                anyhow::bail!(DbError::new(
                    "unique constraint on partitioned table must include all partitioning columns"
                )
                .detail(format!(
                    "UNIQUE constraint on table \"{table_only}\" lacks column \"{missing}\" which is part of the partition key."
                ))
                .into_text());
            }
        }
        self.add_index(ctx, &tbl, index)?;
        // A partitioned table's new index reaches the partitions it has.
        if tbl.partition_by.is_some() {
            let fresh = self.catalog_reader.get_table_by_id(tbl.id)?;
            for partition in self.partition_children(db_name, tbl.id)? {
                self.create_partition_indexes(&partition, &fresh)?;
            }
        }
        Ok(QueryOutput::tag("CREATE INDEX"))
    }

    /// The include columns of an index, as PostgreSQL validates them: each
    /// must name a column of the table (PostgreSQL accepts a repeat, even
    /// of a key column, and keeps it in the definition).
    pub(crate) fn include_columns(
        columns: &[nodus_catalog::ColumnDescriptor],
        include: &[String],
    ) -> Result<Vec<nodus_catalog::ColumnId>> {
        include
            .iter()
            .map(|column| {
                columns
                    .iter()
                    .find(|c| &c.name == column)
                    .map(|c| c.id)
                    .ok_or_else(|| anyhow::anyhow!("column \"{column}\" does not exist"))
            })
            .collect()
    }

    /// An index of `tbl` named `name` over `columns`.
    pub(crate) fn new_index(
        tbl: &nodus_catalog::TableDescriptor,
        name: String,
        index_type: nodus_catalog::IndexType,
        columns: &[String],
        predicate: Option<String>,
        constraint: bool,
    ) -> Result<nodus_catalog::IndexDescriptor> {
        let key_columns = columns
            .iter()
            .map(|c| {
                tbl.columns
                    .iter()
                    .find(|tc| &tc.name == c)
                    .map(|col| nodus_catalog::IndexColumn {
                        column_id: col.id,
                        descending: false,
                    })
                    .ok_or_else(|| anyhow::anyhow!("column \"{c}\" does not exist"))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(nodus_catalog::IndexDescriptor {
            id: nodus_catalog::IndexId::new(),
            name,
            version: 1,
            created_at: UtcTimestamp::now(),
            updated_at: UtcTimestamp::now(),
            state: DescriptorState::Public,
            unique: index_type != nodus_catalog::IndexType::LocalSecondary,
            constraint,
            key_version: 3,
            deferrable: false,
            initially_deferred: false,
            nulls_not_distinct: false,
            period: None,
            index_type,
            index_state: nodus_catalog::IndexState::Creating,
            key_columns,
            include_columns: vec![],
            global: false,
            predicate: predicate.map(|sql| nodus_catalog::Expression { sql }),
            expressions: vec![],
            comment: None,
        })
    }

    /// Adds `index` to `tbl` and fills it from the rows `tbl` has. A unique
    /// index is refused when two rows share a key (rows its predicate leaves
    /// out, and keys with a NULL, aside).
    pub(crate) fn add_index(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        index: nodus_catalog::IndexDescriptor,
    ) -> Result<()> {
        if index.unique {
            let predicate = index.predicate.as_ref().map(|p| p.sql.as_str());
            self.check_unique_key(ctx, tbl, &index, predicate)?;
        }
        self.install_index(ctx, tbl, index)
    }

    /// Rejects unique key `positions` of `tbl`, for index `name`, when two
    /// of its rows share it (rows `predicate` leaves out, and keys with a
    /// NULL, aside).
    pub(crate) fn check_unique_key(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        index: &nodus_catalog::IndexDescriptor,
        predicate: Option<&str>,
    ) -> Result<()> {
        let name = &index.name;
        let predicate = match predicate {
            Some(sql) => Some(self.index_predicate(sql)?),
            None => None,
        };
        let names: Vec<String> = tbl.columns.iter().map(|c| c.name.clone()).collect();
        let parts = crate::index_keys::index_parts(tbl, index);
        // A temporal key conflicts pairwise: equal on the other columns with
        // overlapping periods.
        if let Some(period) = Self::period_position(tbl, index) {
            let positions: Vec<usize> = index
                .key_columns
                .iter()
                .filter_map(|key| {
                    tbl.columns
                        .iter()
                        .position(|column| column.id == key.column_id)
                })
                .collect();
            let rows: Vec<Vec<Value>> = self
                .scan_rows(tbl.id, &ctx.session_id)?
                .into_iter()
                .filter(|row| {
                    predicate.as_ref().is_none_or(|filter| {
                        self.eval_filter(ctx, row, &names, &tbl.columns, Some(filter)) == Some(true)
                    })
                })
                .collect();
            for (i, row) in rows.iter().enumerate() {
                for other in &rows[i + 1..] {
                    if crate::constraints::temporal_conflict(
                        tbl,
                        row,
                        other,
                        &positions,
                        period,
                        index.nulls_not_distinct,
                    ) {
                        let columns = crate::index_keys::key_names(tbl, &parts);
                        let rendered = |values: &[Value]| {
                            positions
                                .iter()
                                .map(|&p| match values.get(p) {
                                    Some(Value::Null) => "null".to_string(),
                                    Some(value) => render(value),
                                    None => String::new(),
                                })
                                .collect::<Vec<_>>()
                                .join(", ")
                        };
                        return Err(DbError::new(format!(
                            "could not create exclusion constraint \"{name}\""
                        ))
                        .detail(format!(
                            "Key ({})=({}) conflicts with key ({})=({}).",
                            columns.join(", "),
                            rendered(row),
                            columns.join(", "),
                            rendered(other)
                        ))
                        .schema(self.schema_name_of(tbl))
                        .table(&tbl.name)
                        .constraint(name)
                        .into());
                    }
                }
            }
            return Ok(());
        }
        let mut seen = std::collections::HashSet::new();
        for row in self.scan_rows(tbl.id, &ctx.session_id)? {
            if let Some(filter) = &predicate
                && self.eval_filter(ctx, &row, &names, &tbl.columns, Some(filter)) != Some(true)
            {
                continue;
            }
            let key = crate::index_keys::key_values(tbl, &parts, &row);
            if key.iter().any(|v| matches!(v, Value::Null)) {
                continue;
            }
            let rendered: Vec<String> = key
                .iter()
                .map(|v| render(&crate::value::key_form(v)))
                .collect();
            if !seen.insert(rendered.join("\u{1}")) {
                let columns = crate::index_keys::key_names(tbl, &parts);
                let values: Vec<String> = key.iter().map(render).collect();
                return Err(
                    DbError::new(format!("could not create unique index \"{name}\""))
                        .detail(format!(
                            "Key ({})=({}) is duplicated.",
                            columns.join(", "),
                            values.join(", ")
                        ))
                        .schema(self.schema_name_of(tbl))
                        .table(&tbl.name)
                        .constraint(name)
                        .into(),
                );
            }
        }
        Ok(())
    }

    /// Adds `index` to `tbl`'s descriptor and writes its entries for the
    /// rows `tbl` has, under their stored keys.
    pub(crate) fn install_index(
        &self,
        ctx: &ExecutionContext,
        tbl: &nodus_catalog::TableDescriptor,
        index: nodus_catalog::IndexDescriptor,
    ) -> Result<()> {
        self.catalog_writer.update_table_descriptor(
            nodus_catalog::TableDescriptorChange::AddIndex {
                table_id: tbl.id,
                index: index.clone(),
            },
        )?;
        let prefix = format!("{}:", tbl.id);
        let rows = self.scan_rows_keyed(tbl.id, &ctx.session_id)?;
        // Use the same bounded intent batches as INSERT. Finish the buffer on
        // every return path and never publish Ready until all writes succeed.
        self.begin_insert_buffering(&ctx.session_id);
        let backfill = rows.into_iter().try_for_each(|(key, row)| -> Result<()> {
            crate::runtime_limits::step()?;
            let pk = key.strip_prefix(&prefix).unwrap_or(&key);
            if let Some(value) = Self::index_leading_value(tbl, &index, &row) {
                self.write_row_index_entry(&ctx.session_id, tbl, &index, &value, pk, &row)?;
            }
            Ok(())
        });
        let flushed = self.finish_insert_buffering(&ctx.session_id);
        backfill?;
        flushed?;
        self.catalog_writer.update_index_state(
            tbl.id,
            index.id,
            nodus_catalog::IndexState::Ready,
        )?;
        Ok(())
    }

    /// Whether a relation (table, view, sequence, or index) is named `name`.
    pub(crate) fn relation_name_taken(&self, name: &str) -> Result<bool> {
        Ok(self
            .catalog_reader
            .list_all_tables("default")?
            .iter()
            .any(|t| t.name == name || t.indexes.iter().any(|i| i.name == name)))
    }

    /// `base`, or with the first number after it that makes it no
    /// relation's name, as PostgreSQL names an index.
    pub(crate) fn unused_relation_name(&self, base: &str) -> Result<String> {
        let mut name = base.to_string();
        let mut n = 0;
        while self.relation_name_taken(&name)? {
            n += 1;
            name = format!("{base}{n}");
        }
        Ok(name)
    }

    pub(crate) fn exec_drop_index(
        &self,
        ctx: &ExecutionContext,
        name: String,
        if_exists: bool,
        concurrently: bool,
    ) -> Result<QueryOutput> {
        if concurrently && self.in_transaction_block(ctx) {
            return Err(DbError::new(
                "DROP INDEX CONCURRENTLY cannot run inside a transaction block",
            )
            .code("25001")
            .into());
        }
        // DROP INDEX names the index, not its table, so locate the owning table.
        let tables = self.catalog_reader.list_all_tables("default")?;
        for tbl in tables {
            if tbl.indexes.iter().any(|i| i.name == name) {
                self.authorize(ctx, Action::Ownership, ResourceRef::Table(tbl.id))?;
                self.catalog_writer.update_table_descriptor(
                    nodus_catalog::TableDescriptorChange::DropIndex {
                        table_id: tbl.id,
                        index_name: name.clone(),
                    },
                )?;
                return Ok(QueryOutput::tag("DROP INDEX"));
            }
        }
        if if_exists {
            self.notice(
                ctx,
                DbError::new(format!("index \"{name}\" does not exist, skipping")),
            );
            Ok(QueryOutput::tag("DROP INDEX"))
        } else {
            Err(DbError::new(format!("index \"{name}\" does not exist"))
                .code("42704")
                .into())
        }
    }
}

/// The kinds of relation `DROP` removes, each only by its own statement.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RelationKind {
    Table,
    View,
    MaterializedView,
}

impl RelationKind {
    /// The kind of `tbl`; `None` for a sequence.
    pub(crate) fn of(tbl: &nodus_catalog::TableDescriptor) -> Option<RelationKind> {
        if crate::sequences::is_sequence(tbl) {
            None
        } else if tbl.view_query.is_some() {
            Some(RelationKind::View)
        } else if tbl.materialized_query.is_some() {
            Some(RelationKind::MaterializedView)
        } else {
            Some(RelationKind::Table)
        }
    }

    pub(crate) fn noun(self) -> &'static str {
        match self {
            RelationKind::Table => "table",
            RelationKind::View => "view",
            RelationKind::MaterializedView => "materialized view",
        }
    }

    fn article_noun(self) -> &'static str {
        match self {
            RelationKind::Table => "a table",
            RelationKind::View => "a view",
            RelationKind::MaterializedView => "a materialized view",
        }
    }

    fn tag(self) -> &'static str {
        match self {
            RelationKind::Table => "DROP TABLE",
            RelationKind::View => "DROP VIEW",
            RelationKind::MaterializedView => "DROP MATERIALIZED VIEW",
        }
    }
}

/// An object that depends on a relation being dropped.
pub(crate) struct DependentObject {
    /// As PostgreSQL's DETAIL lists it: `view v depends on table t`.
    pub(crate) description: String,
    pub(crate) object: Dependent,
}

impl DependentObject {
    /// The object as a notice names it: `view v`, `constraint c on table t`.
    pub(crate) fn object_description(&self) -> String {
        self.description
            .split(" depends on ")
            .next()
            .unwrap_or(&self.description)
            .to_string()
    }
}

pub(crate) enum Dependent {
    /// A foreign key of another table.
    Constraint {
        table: nodus_catalog::TableId,
        name: String,
    },
    View(nodus_catalog::TableDescriptor),
    /// A child table (`INHERITS`).
    ChildTable(nodus_catalog::TableDescriptor),
}

/// Whether the stored plan `query` of a view reads relation `name`.
pub(crate) fn plan_reads(query: &str, name: &str) -> bool {
    fn walk(value: &serde_json::Value, name: &str) -> bool {
        match value {
            serde_json::Value::Object(map) => map.iter().any(|(key, v)| {
                let reads = key == "table_name"
                    && v.as_str().is_some_and(|t| {
                        t.rsplit('.').next().map(|t| t.trim_matches('"')) == Some(name)
                    });
                reads || walk(v, name)
            }),
            serde_json::Value::Array(items) => items.iter().any(|v| walk(v, name)),
            _ => false,
        }
    }
    serde_json::from_str::<serde_json::Value>(query).is_ok_and(|plan| walk(&plan, name))
}

/// Names each unnamed CHECK constraint as PostgreSQL does:
/// `<table>_<column>_check` when it names one column, else `<table>_check`,
/// numbered when the name is taken.
fn name_check_constraints(
    table: &str,
    columns: &[ColumnDef],
    constraints: Vec<nodus_catalog::TableConstraint>,
) -> Vec<nodus_catalog::TableConstraint> {
    use nodus_catalog::TableConstraint;
    let mut taken: Vec<String> = constraints
        .iter()
        .filter_map(|c| match c {
            TableConstraint::Check { name, .. } | TableConstraint::ForeignKey { name, .. } => {
                name.clone()
            }
        })
        .collect();
    constraints
        .into_iter()
        .map(|constraint| match constraint {
            TableConstraint::Check {
                name: None,
                expr,
                enforced,
            } => {
                let column_names: Vec<String> = columns.iter().map(|c| c.name.clone()).collect();
                let name = check_constraint_name(table, &column_names, &expr, &taken);
                taken.push(name.clone());
                TableConstraint::Check {
                    name: Some(name),
                    expr,
                    enforced,
                }
            }
            other => other,
        })
        .collect()
}

/// A relation name without its schema.
fn table_name_of(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name).trim_matches('"')
}

/// The argument types of a `COMMENT ON FUNCTION` signature: its top-level
/// comma-separated parts (`numeric(10,2)` is one, its own comma nested).
fn function_arg_types(args: &str) -> Vec<String> {
    let mut types = Vec::new();
    let mut depth = 0usize;
    let mut current = String::new();
    for c in args.chars() {
        match c {
            '(' => {
                depth += 1;
                current.push(c);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                current.push(c);
            }
            ',' if depth == 0 => types.push(std::mem::take(&mut current)),
            _ => current.push(c),
        }
    }
    types.push(current);
    types
        .iter()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .collect()
}

/// A dotted object name at `at`: its words, folded as PostgreSQL folds an
/// unquoted one, with `at` left just past the last of them. A trailing
/// period is no part of a name, so `at` stays on it for the caller to
/// report.
pub(crate) fn read_object_name(
    tokens: &[sqlparser::tokenizer::Token],
    at: &mut usize,
) -> Vec<String> {
    use sqlparser::tokenizer::Token;
    let mut parts: Vec<String> = Vec::new();
    let mut after_period = false;
    loop {
        match tokens.get(*at) {
            Some(Token::Word(word)) if parts.is_empty() || after_period => {
                let value = match word.quote_style {
                    Some(_) => word.value.clone(),
                    None => word.value.to_lowercase(),
                };
                // `ONLY t` arrives as the mark the token rewriter left on
                // the name.
                match value.strip_prefix(nodus_sql::ONLY_MARK) {
                    Some(rest) => parts.extend(
                        rest.split('.')
                            .map(|part| part.trim_matches('"').to_string()),
                    ),
                    None => parts.push(value),
                }
                after_period = false;
                *at += 1;
            }
            Some(Token::Period) if !parts.is_empty() && !after_period => {
                after_period = true;
                *at += 1;
            }
            _ => break,
        }
    }
    if after_period {
        *at -= 1;
    }
    parts
}

/// What a `REINDEX` target names.
#[derive(Clone, Copy, PartialEq)]
enum ReindexKind {
    Index,
    Table,
    Schema,
    Database,
    System,
}

/// The `{ INDEX | TABLE | SCHEMA | DATABASE | SYSTEM } [CONCURRENTLY] name`
/// part of a `REINDEX`: its kind, whether it says `CONCURRENTLY`, and the
/// words of its name, the last of which is the object's (`SCHEMA` and
/// `DATABASE` take a bare one). The name is absent when the statement leaves
/// it out, as `REINDEX DATABASE` and `REINDEX SYSTEM` may (they mean the open
/// database). A target the grammar has no place for gets PostgreSQL's syntax
/// error for it.
fn parse_reindex_target(target: &str) -> Result<(ReindexKind, bool, Vec<String>)> {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let tokens: Vec<Token> = Tokenizer::new(&sqlparser::dialect::PostgreSqlDialect {}, target)
        .tokenize()
        .unwrap_or_default()
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_) | Token::EOF))
        .collect();
    let mut at = 0;
    // `( options )`: which details REINDEX reports, which decide nothing here.
    if tokens.first() == Some(&Token::LParen) {
        let mut depth = 0usize;
        let mut closed = false;
        while at < tokens.len() {
            match tokens[at] {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        at += 1;
                        closed = true;
                        break;
                    }
                }
                _ => {}
            }
            at += 1;
        }
        if !closed {
            return Err(statement_syntax_error(&tokens, tokens.len()));
        }
    }
    let word_at = |at: usize| match tokens.get(at) {
        Some(Token::Word(w)) => Some(w.value.as_str()),
        _ => None,
    };
    let kind = match word_at(at).map(str::to_lowercase).as_deref() {
        Some("index") => ReindexKind::Index,
        Some("table") => ReindexKind::Table,
        Some("schema") => ReindexKind::Schema,
        Some("database") => ReindexKind::Database,
        Some("system") => ReindexKind::System,
        _ => return Err(statement_syntax_error(&tokens, at)),
    };
    at += 1;
    let concurrently = word_at(at).is_some_and(|w| w.eq_ignore_ascii_case("concurrently"));
    if concurrently {
        at += 1;
    }
    // The name: words joined by periods, an unquoted one folded as PostgreSQL
    // folds it. `SCHEMA`, `DATABASE`, and `SYSTEM` take a bare name, so a
    // period there is the syntax error PostgreSQL reports for it.
    let plain_name = matches!(
        kind,
        ReindexKind::Schema | ReindexKind::Database | ReindexKind::System
    );
    let mut name: Vec<String> = Vec::new();
    let mut after_period = false;
    loop {
        match tokens.get(at) {
            // `CONCURRENTLY` is no name: unquoted, the grammar has no place
            // for it in one.
            Some(Token::Word(w))
                if (name.is_empty() || after_period)
                    && !(w.quote_style.is_none()
                        && (w.value.eq_ignore_ascii_case("concurrently")
                            || w.value.eq_ignore_ascii_case("only"))) =>
            {
                name.push(match w.quote_style {
                    Some(_) => w.value.clone(),
                    None => w.value.to_lowercase(),
                });
                after_period = false;
                at += 1;
            }
            Some(Token::Period) if !name.is_empty() && !after_period && !plain_name => {
                after_period = true;
                at += 1;
            }
            _ => break,
        }
    }
    if after_period || at < tokens.len() {
        return Err(statement_syntax_error(&tokens, at));
    }
    if name.len() > 3 {
        anyhow::bail!(
            "improper qualified name (too many dotted names): {}",
            name.join(".")
        );
    }
    if name.is_empty() && !matches!(kind, ReindexKind::Database | ReindexKind::System) {
        return Err(statement_syntax_error(&tokens, at));
    }
    Ok((kind, concurrently, name))
}

/// PostgreSQL's message for a statement's text that ends, or holds a token
/// the grammar has no place for.
/// A key expression's tokens as SQL text: the parser's own printing of each
/// token, spaced so the expression parses back the same way.
fn render_expression_tokens(tokens: &[sqlparser::tokenizer::Token]) -> String {
    use sqlparser::tokenizer::Token;
    let mut out = String::new();
    let mut previous: Option<&Token> = None;
    for token in tokens {
        let text = token.to_string();
        let attaches = matches!(token, Token::Comma | Token::RParen | Token::Period)
            || matches!(previous, Some(Token::LParen | Token::Period));
        if !out.is_empty() && !attaches {
            out.push(' ');
        }
        out.push_str(&text);
        previous = Some(token);
    }
    out
}

pub(crate) fn statement_syntax_error(
    tokens: &[sqlparser::tokenizer::Token],
    at: usize,
) -> anyhow::Error {
    use sqlparser::tokenizer::Token;
    match tokens.get(at) {
        Some(Token::Word(w)) if w.quote_style.is_none() => {
            anyhow::anyhow!("syntax error at or near \"{}\"", w.value)
        }
        Some(token) => anyhow::anyhow!("syntax error at or near \"{token}\""),
        None => anyhow::anyhow!("syntax error at end of input"),
    }
}

/// The name PostgreSQL gives an unnamed CHECK constraint `expr` of `table`:
/// `<table>_<column>_check` when it names one of `columns`, else
/// `<table>_check`, numbered when the name is `taken`.
pub(crate) fn check_constraint_name(
    table: &str,
    columns: &[String],
    expr: &str,
    taken: &[String],
) -> String {
    let mut named: Vec<&str> = expr
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|word| columns.iter().any(|c| c == word))
        .collect();
    named.sort_unstable();
    named.dedup();
    let base = match named.as_slice() {
        [column] => format!("{table}_{column}_check"),
        _ => format!("{table}_check"),
    };
    let mut name = base.clone();
    let mut n = 0;
    while taken.contains(&name) {
        n += 1;
        name = format!("{base}{n}");
    }
    name
}

/// A query that yields its result's columns and types but no rows, when it
/// is a SELECT (other queries run in full).
fn shape_only(query: LogicalPlan) -> LogicalPlan {
    match query {
        LogicalPlan::Select {
            ctes,
            table_name,
            table_alias,
            joins,
            projection,
            group_by,
            filter,
            having,
            grouping_sets,
            order_by,
            offset,
            distinct,
            sort,
            group_exprs,
            distinct_on,
            sample,
            ..
        } => LogicalPlan::Select {
            cte_hints: Vec::new(),
            only: false,
            ctes,
            table_name,
            table_alias,
            joins,
            projection,
            group_by,
            filter,
            having,
            grouping_sets,
            order_by,
            limit: Some(0),
            offset,
            distinct,
            sort,
            group_exprs,
            distinct_on,
            sample,
        },
        other => other,
    }
}

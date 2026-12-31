use super::{Row, render};

fn render_row(row: &Row) -> Vec<String> {
    row.values.iter().map(render).collect()
}

use super::*;
use crate::tests::cols;
use nodus_audit::MemoryAuditSink;

fn test_ctx(admin_id: PrincipalId) -> ExecutionContext {
    ExecutionContext {
        session_id: "test".into(),
        principal_id: admin_id,
        active_roles: vec![],
        authz_catalog_version: 1,
        ..Default::default()
    }
}

#[test]
fn test_ddl_and_subqueries() {
    let (exec, cat) = MemExecutor::shared(Arc::new(MemoryAuditSink::new()));
    let admin = cat
        .create_role(nodus_catalog::CreateRoleRequest {
            id: nodus_catalog::PrincipalId::new(),
            name: "admin".into(),
            principal_type: nodus_catalog::PrincipalType::User,
            database_id: None,

            attributes: Default::default(),
        })
        .unwrap();
    cat.grant_privilege(nodus_catalog::GrantPrivilegeRequest {
        id: nodus_catalog::GrantId::new(),
        principal_id: admin.id,
        resource: nodus_catalog::ResourceRef::System,
        privilege: "ALL".into(),

        grantable: false,
        grantor: None,
    })
    .unwrap();
    let ctx = test_ctx(admin.id);

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateTable {
            inherits: Vec::new(),
            on_commit: None,
            like: Vec::new(),
            unique_constraints: vec![],
            key_names: vec![],
            if_not_exists: false,
            constraints: vec![],
            name: "employees".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    data_type: "INT".into(),
                    nullable: false,
                    unique: true,
                    primary: true,
                    default: None,
                    sequence: None,
                },
                ColumnDef {
                    name: "name".into(),
                    data_type: "TEXT".into(),
                    nullable: false,
                    unique: false,
                    primary: false,
                    default: None,
                    sequence: None,
                },
                ColumnDef {
                    name: "dept_id".into(),
                    data_type: "INT".into(),
                    nullable: true,
                    unique: false,
                    primary: false,
                    default: None,
                    sequence: None,
                },
            ],
            partition_by: None,
            partition_of: None,
            for_values: None,
            key_flags: vec![],
            key_includes: Vec::new(),
            key_temporal: Vec::new(),
        },
    )
    .unwrap();

    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "employees".into(),
            columns: vec![],
            values_list: vec![
                vec![
                    Value::Text("1".into()),
                    Value::Text("Alice".into()),
                    Value::Text("100".into()),
                ],
                vec![
                    Value::Text("2".into()),
                    Value::Text("Bob".into()),
                    Value::Text("200".into()),
                ],
            ],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    exec.execute_logical(
        &ctx,
        LogicalPlan::AlterTable {
            only: false,
            table_name: "employees".into(),
            operations: vec![AlterTableOp::AddColumn {
                name: "salary".into(),
                data_type: "INT".into(),
                nullable: true,
                default: None,
                if_not_exists: false,
                sequence: None,
                identity: None,
            }],
            if_exists: false,
        },
    )
    .unwrap();

    let tbl = cat.get_table("default", "public", "employees").unwrap();
    assert_eq!(tbl.columns.len(), 4);
    assert_eq!(tbl.columns[3].name, "salary");
    assert_eq!(tbl.indexes.len(), 1);

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateIndex {
            name: "idx_emp_dept".into(),
            table_name: "employees".into(),
            columns: vec!["dept_id".into()],
            unique: false,
            if_not_exists: false,
            predicate: None,
            expressions: vec![],
            descending: vec![],
            include: Vec::new(),
            concurrently: false,
            nulls_not_distinct: false,
        },
    )
    .unwrap();

    let tbl = cat.get_table("default", "public", "employees").unwrap();
    assert_eq!(tbl.indexes.len(), 2);
    assert_eq!(tbl.indexes[1].name, "idx_emp_dept");

    exec.execute_logical(
        &ctx,
        LogicalPlan::AlterTable {
            only: false,
            table_name: "employees".into(),
            operations: vec![AlterTableOp::RenameTable {
                new_name: "staff".into(),
            }],
            if_exists: false,
        },
    )
    .unwrap();

    assert!(cat.get_table("default", "public", "employees").is_err());
    assert!(cat.get_table("default", "public", "staff").is_ok());

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateTable {
            inherits: Vec::new(),
            on_commit: None,
            like: Vec::new(),
            unique_constraints: vec![],
            key_names: vec![],
            if_not_exists: false,
            constraints: vec![],
            name: "departments".into(),
            columns: cols(&[("id", "int"), ("name", "text")]),
            partition_by: None,
            partition_of: None,
            for_values: None,
            key_flags: vec![],
            key_includes: Vec::new(),
            key_temporal: Vec::new(),
        },
    )
    .unwrap();

    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "departments".into(),
            columns: vec![],
            values_list: vec![vec![
                Value::Text("200".into()),
                Value::Text("Engineering".into()),
            ]],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    let subquery = LogicalPlan::Select {
        cte_hints: Vec::new(),
        only: false,
        sample: None,
        ctes: vec![],
        table_alias: None,
        group_by: vec![],
        table_name: "departments".into(),
        joins: vec![],
        projection: vec![ProjectionItem::Column("id".into())],
        filter: None,
        having: None,
        grouping_sets: None,
        sort: vec![],
        group_exprs: vec![],
        distinct_on: vec![],
        order_by: vec![],
        limit: None,
        offset: None,
        distinct: false,
    };

    let _check_out = exec.execute_logical(&ctx, subquery.clone()).unwrap();
    // Debugging output removed

    let filter = FilterExpr::InSubquery {
        left: "dept_id".into(),
        subquery: Box::new(subquery),
        negated: false,
        left_value: None,
    };

    let out = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                group_by: vec![],
                table_name: "staff".into(),
                joins: vec![],
                projection: vec![ProjectionItem::Column("name".into())],
                filter: Some(filter),
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();

    assert_eq!(out.rows.len(), 1);
    assert_eq!(render_row(&out.rows[0])[0], "Bob");
}

#[test]
fn test_unique_constraints() {
    use super::*;
    let (exec, cat) = MemExecutor::shared(Arc::new(MemoryAuditSink::new()));
    let admin = cat
        .create_role(nodus_catalog::CreateRoleRequest {
            id: nodus_catalog::PrincipalId::new(),
            name: "admin".into(),
            principal_type: nodus_catalog::PrincipalType::User,
            database_id: None,

            attributes: Default::default(),
        })
        .unwrap();
    cat.grant_privilege(nodus_catalog::GrantPrivilegeRequest {
        id: nodus_catalog::GrantId::new(),
        principal_id: admin.id,
        resource: nodus_catalog::ResourceRef::System,
        privilege: "ALL".into(),

        grantable: false,
        grantor: None,
    })
    .unwrap();
    let ctx = test_ctx(admin.id);

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateTable {
            inherits: Vec::new(),
            on_commit: None,
            like: Vec::new(),
            unique_constraints: vec![],
            key_names: vec![],
            if_not_exists: false,
            constraints: vec![],
            name: "users".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    data_type: "INT".into(),
                    nullable: false,
                    unique: true,
                    primary: true,
                    default: None,
                    sequence: None,
                },
                ColumnDef {
                    name: "email".into(),
                    data_type: "TEXT".into(),
                    nullable: false,
                    unique: true,
                    primary: false,
                    default: None,
                    sequence: None,
                },
            ],
            partition_by: None,
            partition_of: None,
            for_values: None,
            key_flags: vec![],
            key_includes: Vec::new(),
            key_temporal: Vec::new(),
        },
    )
    .unwrap();

    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "users".into(),
            columns: vec![],
            values_list: vec![
                vec![Value::Int(1), Value::Text("a@a.com".into())],
                vec![Value::Int(2), Value::Text("b@b.com".into())],
            ],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    let res = exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "users".into(),
            columns: vec![],
            values_list: vec![vec![Value::Int(1), Value::Text("c@c.com".into())]],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    );
    assert!(res.is_err());
    assert!(
        res.unwrap_err()
            .to_string()
            .starts_with("duplicate key value violates unique constraint")
    );

    let res2 = exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "users".into(),
            columns: vec![],
            values_list: vec![vec![Value::Int(3), Value::Text("b@b.com".into())]],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    );
    assert!(res2.is_err());

    let res3 = exec.execute_logical(
        &ctx,
        LogicalPlan::Update {
            only: false,
            table_name: "users".into(),
            assignments: vec![(
                "email".into(),
                ScalarExpr::Literal(Value::Text("a@a.com".into())),
            )],
            filter: Some(FilterExpr::Predicate(Predicate {
                left: "id".into(),
                op: CompareOp::Eq,
                right: Operand::Literal(Value::Int(2)),
            })),
            returning: vec![],
            table_alias: None,
            from: None,
            joins: vec![],
            returning_exprs: vec![],
        },
    );
    assert!(res3.is_err());

    let res4 = exec.execute_logical(
        &ctx,
        LogicalPlan::Update {
            only: false,
            table_name: "users".into(),
            assignments: vec![(
                "email".into(),
                ScalarExpr::Literal(Value::Text("b@b.com".into())),
            )],
            filter: Some(FilterExpr::Predicate(Predicate {
                left: "id".into(),
                op: CompareOp::Eq,
                right: Operand::Literal(Value::Int(2)),
            })),
            returning: vec![],
            table_alias: None,
            from: None,
            joins: vec![],
            returning_exprs: vec![],
        },
    );
    assert!(res4.is_ok());
}

#[test]
fn test_secondary_indexing() {
    use super::*;
    let (exec, cat) = MemExecutor::shared(Arc::new(MemoryAuditSink::new()));
    let admin = cat
        .create_role(nodus_catalog::CreateRoleRequest {
            id: nodus_catalog::PrincipalId::new(),
            name: "admin".into(),
            principal_type: nodus_catalog::PrincipalType::User,
            database_id: None,

            attributes: Default::default(),
        })
        .unwrap();
    cat.grant_privilege(nodus_catalog::GrantPrivilegeRequest {
        id: nodus_catalog::GrantId::new(),
        principal_id: admin.id,
        resource: nodus_catalog::ResourceRef::System,
        privilege: "ALL".into(),

        grantable: false,
        grantor: None,
    })
    .unwrap();
    let ctx = test_ctx(admin.id);

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateTable {
            inherits: Vec::new(),
            on_commit: None,
            like: Vec::new(),
            unique_constraints: vec![],
            key_names: vec![],
            if_not_exists: false,
            constraints: vec![],
            name: "products".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    data_type: "INT".into(),
                    nullable: false,
                    unique: true,
                    primary: true,
                    default: None,
                    sequence: None,
                },
                ColumnDef {
                    name: "category".into(),
                    data_type: "TEXT".into(),
                    nullable: false,
                    unique: false,
                    primary: false,
                    default: None,
                    sequence: None,
                },
            ],
            partition_by: None,
            partition_of: None,
            for_values: None,
            key_flags: vec![],
            key_includes: Vec::new(),
            key_temporal: Vec::new(),
        },
    )
    .unwrap();

    // 1. Insert rows before indexing
    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "products".into(),
            columns: vec![],
            values_list: vec![
                vec![Value::Int(1), Value::Text("A".into())],
                vec![Value::Int(2), Value::Text("B".into())],
                vec![Value::Int(3), Value::Text("A".into())],
            ],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    // 2. Create index on category (should backfill)
    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateIndex {
            name: "idx_cat".into(),
            table_name: "products".into(),
            columns: vec!["category".into()],
            unique: false,
            if_not_exists: false,
            predicate: None,
            expressions: vec![],
            descending: vec![],
            include: Vec::new(),
            concurrently: false,
            nulls_not_distinct: false,
        },
    )
    .unwrap();

    // 3. Insert rows after indexing (should synchronously maintain index)
    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "products".into(),
            columns: vec![],
            values_list: vec![
                vec![Value::Int(4), Value::Text("C".into())],
                vec![Value::Int(5), Value::Text("A".into())],
            ],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    // 4. Query using index
    let out = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "products".into(),
                joins: vec![],
                projection: vec![ProjectionItem::Column("id".into())],
                group_by: vec![],
                filter: Some(FilterExpr::Predicate(Predicate {
                    left: "category".into(),
                    op: CompareOp::Eq,
                    right: Operand::Literal(Value::Text("A".into())),
                })),
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![("id".into(), true, None)],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();

    assert_eq!(out.rows.len(), 3);
    assert_eq!(render_row(&out.rows[0])[0], "1");
    assert_eq!(render_row(&out.rows[1])[0], "3");
    assert_eq!(render_row(&out.rows[2])[0], "5");

    // 5. Update row (change category from A to B)
    exec.execute_logical(
        &ctx,
        LogicalPlan::Update {
            only: false,
            table_name: "products".into(),
            assignments: vec![(
                "category".into(),
                ScalarExpr::Literal(Value::Text("B".into())),
            )],
            filter: Some(FilterExpr::Predicate(Predicate {
                left: "id".into(),
                op: CompareOp::Eq,
                right: Operand::Literal(Value::Int(1)),
            })),
            returning: vec![],
            table_alias: None,
            from: None,
            joins: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    // Query category A again
    let out_a = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "products".into(),
                joins: vec![],
                projection: vec![ProjectionItem::Column("id".into())],
                group_by: vec![],
                filter: Some(FilterExpr::Predicate(Predicate {
                    left: "category".into(),
                    op: CompareOp::Eq,
                    right: Operand::Literal(Value::Text("A".into())),
                })),
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![("id".into(), true, None)],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();
    assert_eq!(out_a.rows.len(), 2); // 3 and 5

    // Query category B
    let out_b = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "products".into(),
                joins: vec![],
                projection: vec![ProjectionItem::Column("id".into())],
                group_by: vec![],
                filter: Some(FilterExpr::Predicate(Predicate {
                    left: "category".into(),
                    op: CompareOp::Eq,
                    right: Operand::Literal(Value::Text("B".into())),
                })),
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![("id".into(), true, None)],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();
    assert_eq!(out_b.rows.len(), 2); // 1 and 2

    // 6. Delete row
    exec.execute_logical(
        &ctx,
        LogicalPlan::Delete {
            only: false,
            table_name: "products".into(),
            filter: Some(FilterExpr::Predicate(Predicate {
                left: "id".into(),
                op: CompareOp::Eq,
                right: Operand::Literal(Value::Int(2)),
            })),
            returning: vec![],
            table_alias: None,
            using: None,
            joins: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    // Query category B again
    let out_b2 = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "products".into(),
                joins: vec![],
                projection: vec![ProjectionItem::Column("id".into())],
                group_by: vec![],
                filter: Some(FilterExpr::Predicate(Predicate {
                    left: "category".into(),
                    op: CompareOp::Eq,
                    right: Operand::Literal(Value::Text("B".into())),
                })),
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![("id".into(), true, None)],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();
    assert_eq!(out_b2.rows.len(), 1); // Only 1 should be left
    assert_eq!(render_row(&out_b2.rows[0])[0], "1");
}

/// An index value containing the `:` key separator must not over-match a prefix
/// lookup: `category = 'a'` must not return the row whose category is `'a:b'`.
#[test]
fn test_index_value_containing_separator_does_not_overmatch() {
    use super::*;
    let (exec, cat) = MemExecutor::shared(Arc::new(MemoryAuditSink::new()));
    let admin = cat
        .create_role(nodus_catalog::CreateRoleRequest {
            id: nodus_catalog::PrincipalId::new(),
            name: "admin".into(),
            principal_type: nodus_catalog::PrincipalType::User,
            database_id: None,

            attributes: Default::default(),
        })
        .unwrap();
    cat.grant_privilege(nodus_catalog::GrantPrivilegeRequest {
        id: nodus_catalog::GrantId::new(),
        principal_id: admin.id,
        resource: nodus_catalog::ResourceRef::System,
        privilege: "ALL".into(),

        grantable: false,
        grantor: None,
    })
    .unwrap();
    let ctx = test_ctx(admin.id);

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateTable {
            inherits: Vec::new(),
            on_commit: None,
            like: Vec::new(),
            unique_constraints: vec![],
            key_names: vec![],
            if_not_exists: false,
            constraints: vec![],
            name: "labels".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    data_type: "INT".into(),
                    nullable: false,
                    unique: true,
                    primary: true,
                    default: None,
                    sequence: None,
                },
                ColumnDef {
                    name: "tag".into(),
                    data_type: "TEXT".into(),
                    nullable: false,
                    unique: false,
                    primary: false,
                    default: None,
                    sequence: None,
                },
            ],
            partition_by: None,
            partition_of: None,
            for_values: None,
            key_flags: vec![],
            key_includes: Vec::new(),
            key_temporal: Vec::new(),
        },
    )
    .unwrap();
    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "labels".into(),
            columns: vec![],
            // "a:b" would, unescaped, share the `i:{id}:a:` scan prefix of "a".
            values_list: vec![
                vec![Value::Int(1), Value::Text("a:b".into())],
                vec![Value::Int(2), Value::Text("a".into())],
            ],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();
    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateIndex {
            name: "idx_tag".into(),
            table_name: "labels".into(),
            columns: vec!["tag".into()],
            unique: false,
            if_not_exists: false,
            predicate: None,
            expressions: vec![],
            descending: vec![],
            include: Vec::new(),
            concurrently: false,
            nulls_not_distinct: false,
        },
    )
    .unwrap();

    let lookup = |needle: &str| {
        exec.execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "labels".into(),
                joins: vec![],
                projection: vec![ProjectionItem::Column("id".into())],
                group_by: vec![],
                filter: Some(FilterExpr::Predicate(Predicate {
                    left: "tag".into(),
                    op: CompareOp::Eq,
                    right: Operand::Literal(Value::Text(needle.into())),
                })),
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![("id".into(), true, None)],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap()
    };

    let a = lookup("a");
    assert_eq!(a.rows.len(), 1, "lookup 'a' must not match 'a:b'");
    assert_eq!(render_row(&a.rows[0])[0], "2");

    let ab = lookup("a:b");
    assert_eq!(ab.rows.len(), 1, "lookup 'a:b' returns exactly its row");
    assert_eq!(render_row(&ab.rows[0])[0], "1");
}

#[test]
fn test_alter_table_migrations() {
    use super::*;
    let (exec, cat) = MemExecutor::shared(Arc::new(MemoryAuditSink::new()));
    let admin = cat
        .create_role(nodus_catalog::CreateRoleRequest {
            id: nodus_catalog::PrincipalId::new(),
            name: "admin".into(),
            principal_type: nodus_catalog::PrincipalType::User,
            database_id: None,

            attributes: Default::default(),
        })
        .unwrap();
    cat.grant_privilege(nodus_catalog::GrantPrivilegeRequest {
        id: nodus_catalog::GrantId::new(),
        principal_id: admin.id,
        resource: nodus_catalog::ResourceRef::System,
        privilege: "ALL".into(),

        grantable: false,
        grantor: None,
    })
    .unwrap();
    let ctx = test_ctx(admin.id);

    exec.execute_logical(
        &ctx,
        LogicalPlan::CreateTable {
            inherits: Vec::new(),
            on_commit: None,
            like: Vec::new(),
            unique_constraints: vec![],
            key_names: vec![],
            if_not_exists: false,
            constraints: vec![],
            name: "users".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    data_type: "INT".into(),
                    nullable: false,
                    unique: true,
                    primary: true,
                    default: None,
                    sequence: None,
                },
                ColumnDef {
                    name: "name".into(),
                    data_type: "TEXT".into(),
                    nullable: false,
                    unique: false,
                    primary: false,
                    default: None,
                    sequence: None,
                },
            ],
            partition_by: None,
            partition_of: None,
            for_values: None,
            key_flags: vec![],
            key_includes: Vec::new(),
            key_temporal: Vec::new(),
        },
    )
    .unwrap();

    exec.execute_logical(
        &ctx,
        LogicalPlan::Insert {
            source: None,
            overriding: None,
            alias: None,
            table_name: "users".into(),
            columns: vec![],
            values_list: vec![vec![Value::Int(1), Value::Text("Alice".into())]],
            returning: vec![],
            on_conflict: None,
            default_cells: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    // Add column
    exec.execute_logical(
        &ctx,
        LogicalPlan::AlterTable {
            only: false,
            table_name: "users".into(),
            operations: vec![AlterTableOp::AddColumn {
                name: "age".into(),
                data_type: "INT".into(),
                nullable: true,
                default: None,
                if_not_exists: false,
                sequence: None,
                identity: None,
            }],
            if_exists: false,
        },
    )
    .unwrap();

    // Read to ensure column exists and is NULL
    let out1 = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "users".into(),
                joins: vec![],
                projection: vec![],
                group_by: vec![],
                filter: None,
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();
    assert_eq!(out1.rows[0].values.len(), 3);
    assert_eq!(out1.rows[0].values[2], Value::Null);

    // Update the new column
    exec.execute_logical(
        &ctx,
        LogicalPlan::Update {
            only: false,
            table_name: "users".into(),
            assignments: vec![("age".into(), ScalarExpr::Literal(Value::Int(30)))],
            filter: None,
            returning: vec![],
            table_alias: None,
            from: None,
            joins: vec![],
            returning_exprs: vec![],
        },
    )
    .unwrap();

    let out2 = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "users".into(),
                joins: vec![],
                projection: vec![],
                group_by: vec![],
                filter: None,
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();
    assert_eq!(render_row(&out2.rows[0])[2], "30");

    // Drop the column
    exec.execute_logical(
        &ctx,
        LogicalPlan::AlterTable {
            only: false,
            table_name: "users".into(),
            operations: vec![AlterTableOp::DropColumn {
                name: "age".into(),
                if_exists: false,
                cascade: false,
            }],
            if_exists: false,
        },
    )
    .unwrap();

    let out3 = exec
        .execute_logical(
            &ctx,
            LogicalPlan::Select {
                cte_hints: Vec::new(),
                only: false,
                sample: None,
                ctes: vec![],
                table_alias: None,
                table_name: "users".into(),
                joins: vec![],
                projection: vec![],
                group_by: vec![],
                filter: None,
                having: None,
                grouping_sets: None,
                sort: vec![],
                group_exprs: vec![],
                distinct_on: vec![],
                order_by: vec![],
                limit: None,
                offset: None,
                distinct: false,
            },
        )
        .unwrap();
    assert_eq!(out3.rows[0].values.len(), 2);
}

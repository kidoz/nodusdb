//! OID, type, and descriptor helpers shared by the synthesized catalog views.
use crate::{MemExecutor, Value, parse_object_name};
use anyhow::Result;
use nodus_catalog::ColumnDescriptor;
use nodus_temporal::UtcTimestamp;

impl MemExecutor {
    /// Builds a column descriptor for a synthesized pg_catalog table.
    pub(crate) fn virtual_column(name: &str, data_type: &str) -> ColumnDescriptor {
        ColumnDescriptor {
            id: nodus_catalog::ColumnId::new(),
            name: name.into(),
            version: 1,
            created_at: UtcTimestamp::now(),
            updated_at: UtcTimestamp::now(),
            state: nodus_catalog::DescriptorState::Public,
            data_type: data_type.into(),
            nullable: true,
            default_expr: None,
            comment: None,
            statistics_target: -1,
        }
    }

    pub(crate) fn virtual_columns(columns: &[(&str, &str)]) -> Vec<ColumnDescriptor> {
        columns
            .iter()
            .map(|(name, data_type)| Self::virtual_column(name, data_type))
            .collect()
    }

    pub(crate) fn stable_oid(seed: &str, base: i64) -> i64 {
        let mut hash = 0xcbf29ce484222325_u64;
        for byte in seed.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        base + (hash % 1_000_000_000) as i64
    }

    pub(crate) fn database_oid(db_name: &str) -> i64 {
        Self::stable_oid(&format!("database:{db_name}"), 10_000)
    }

    pub(crate) fn schema_oid(db_name: &str, schema_name: &str) -> i64 {
        match schema_name {
            "pg_catalog" => 11,
            "public" => 2200,
            "information_schema" => 13_337,
            _ => Self::stable_oid(&format!("schema:{db_name}.{schema_name}"), 20_000),
        }
    }

    /// The OID `pg_roles` and friends show for a principal; the bootstrap
    /// `nodus` is PostgreSQL's 10.
    pub(crate) fn principal_oid(name: &str) -> i64 {
        if name == "nodus" {
            return 10;
        }
        Self::stable_oid(&format!("role:{name}"), 30_000)
    }

    pub(crate) fn table_oid(db_name: &str, schema_name: &str, table_name: &str) -> i64 {
        Self::stable_oid(
            &format!("table:{db_name}.{schema_name}.{table_name}"),
            100_000,
        )
    }

    /// The OID `tableoid` shows for a row of `table`.
    pub(crate) fn tableoid_of(&self, table: &nodus_catalog::TableDescriptor) -> i64 {
        let schemas = self
            .catalog_reader
            .list_schemas("default")
            .unwrap_or_default();
        let schema = Self::schema_name_by_id("default", &schemas, table.schema_id);
        Self::table_oid("default", &schema, &table.name)
    }

    /// The OID of a relation's row type (`pg_class.reltype`,
    /// `pg_type.typrelid`).
    pub(crate) fn row_type_oid(db_name: &str, schema_name: &str, table_name: &str) -> i64 {
        Self::stable_oid(
            &format!("rowtype:{db_name}.{schema_name}.{table_name}"),
            100_000,
        )
    }

    /// The OID of a relation's row type's array type.
    pub(crate) fn row_type_array_oid(db_name: &str, schema_name: &str, table_name: &str) -> i64 {
        Self::stable_oid(
            &format!("rowtypearray:{db_name}.{schema_name}.{table_name}"),
            100_000,
        )
    }

    pub(crate) fn index_oid(
        db_name: &str,
        schema_name: &str,
        table_name: &str,
        index_name: &str,
    ) -> i64 {
        Self::stable_oid(
            &format!("index:{db_name}.{schema_name}.{table_name}.{index_name}"),
            2_000_000_000,
        )
    }

    pub(crate) fn constraint_oid(
        db_name: &str,
        schema_name: &str,
        table_name: &str,
        constraint_name: &str,
    ) -> i64 {
        Self::stable_oid(
            &format!("constraint:{db_name}.{schema_name}.{table_name}.{constraint_name}"),
            1_000_000_000,
        )
    }

    pub(crate) fn pg_type_oid(data_type: &str) -> i64 {
        let normalized = data_type
            .trim()
            .trim_matches('"')
            .to_ascii_uppercase()
            .replace("CHARACTER VARYING", "VARCHAR")
            .replace("DOUBLE PRECISION", "DOUBLE")
            .replace("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ")
            .replace("TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMP");
        // `_int4` is PostgreSQL's internal name for `int4[]`.
        let normalized = match normalized.strip_prefix('_') {
            Some(base) if !normalized.ends_with("[]") => format!("{base}[]"),
            _ => normalized,
        };
        let is_array = normalized.ends_with("[]");
        let base = normalized
            .trim_end_matches("[]")
            .split('(')
            .next()
            .unwrap_or("TEXT")
            .trim();
        if is_array {
            return match base {
                "BOOL" | "BOOLEAN" => 1000,
                "BYTEA" => 1001,
                "PG_CHAR" => 1002,
                "CHAR" | "CHARACTER" | "BPCHAR" => 1014,
                "INT2" | "SMALLINT" => 1005,
                "INT4" | "INT" | "INTEGER" | "SERIAL" => 1007,
                "INT8" | "BIGINT" => 1016,
                "TEXT" => 1009,
                "VARCHAR" => 1015,
                "OID" => 1028,
                "FLOAT4" | "REAL" => 1021,
                "FLOAT8" | "FLOAT" | "DOUBLE" => 1022,
                "NUMERIC" | "DECIMAL" => 1231,
                "DATE" => 1182,
                "TIME" => 1183,
                "TIMESTAMP" => 1115,
                "TIMESTAMPTZ" => 1185,
                "INTERVAL" => 1187,
                "TIMETZ" => 1270,
                "UUID" => 2951,
                "JSON" => 199,
                "JSONB" => 3807,
                "JSONPATH" => 4073,
                "XML" => 143,
                "TSVECTOR" => 3643,
                "TSQUERY" => 3645,
                "REGTYPE" => 2211,
                "INET" => 1041,
                "CIDR" => 651,
                "MACADDR" => 1040,
                "MACADDR8" => 775,
                "MONEY" => 791,
                "POINT" => 1017,
                "LSEG" => 1018,
                "PATH" => 1019,
                "BOX" => 1020,
                "POLYGON" => 1027,
                "LINE" => 629,
                "CIRCLE" => 719,
                "INT4MULTIRANGE" => 6150,
                "INT8MULTIRANGE" => 6157,
                "NUMMULTIRANGE" => 6151,
                "DATEMULTIRANGE" => 6155,
                "TSMULTIRANGE" => 6152,
                "TSTZMULTIRANGE" => 6153,
                "INT4RANGE" => 3905,
                "INT8RANGE" => 3927,
                "NUMRANGE" => 3907,
                "DATERANGE" => 3913,
                "TSRANGE" => 3909,
                "TSTZRANGE" => 3911,
                _ => crate::user_types::type_oid(data_type).unwrap_or(1009),
            };
        }
        match base {
            "BOOL" | "BOOLEAN" => 16,
            "BYTEA" => 17,
            "PG_CHAR" => 18,
            "CHAR" | "CHARACTER" | "BPCHAR" => 1042,
            "INT2" | "SMALLINT" => 21,
            "INT4" | "INT" | "INTEGER" | "SERIAL" => 23,
            "INT8" | "BIGINT" => 20,
            "TEXT" => 25,
            "OID" => 26,
            "FLOAT4" | "REAL" => 700,
            "FLOAT8" | "FLOAT" | "DOUBLE" => 701,
            "VARCHAR" => 1043,
            "BIT" => 1560,
            "VARBIT" | "BIT VARYING" => 1562,
            "DATE" => 1082,
            "TIME" => 1083,
            "TIMESTAMP" => 1114,
            "TIMESTAMPTZ" => 1184,
            "INTERVAL" => 1186,
            "TIMETZ" => 1266,
            "VOID" => 2278,
            "NUMERIC" | "DECIMAL" => 1700,
            "UUID" => 2950,
            "JSON" => 114,
            "JSONB" => 3802,
            "JSONPATH" => 4072,
            "XML" => 142,
            "TSVECTOR" => 3614,
            "TSQUERY" => 3615,
            "NAME" => 19,
            "REGPROC" => 24,
            "REGOPER" => 2203,
            "REGOPERATOR" => 2204,
            "REGCLASS" => 2205,
            "REGCONFIG" => 3734,
            "REGTYPE" => 2206,
            "REGROLE" => 4096,
            "REGNAMESPACE" => 4089,
            "REGDICTIONARY" => 3769,
            "INET" => 869,
            "CIDR" => 650,
            "MACADDR" => 829,
            "MACADDR8" => 774,
            "MONEY" => 790,
            "INT4RANGE" => 3904,
            "INT8RANGE" => 3926,
            "NUMRANGE" => 3906,
            "DATERANGE" => 3912,
            "TSRANGE" => 3908,
            "TSTZRANGE" => 3910,
            "POINT" => 600,
            "LSEG" => 601,
            "PATH" => 602,
            "BOX" => 603,
            "POLYGON" => 604,
            "LINE" => 628,
            "CIRCLE" => 718,
            "INT4MULTIRANGE" => 4451,
            "INT8MULTIRANGE" => 4536,
            "NUMMULTIRANGE" => 4532,
            "DATEMULTIRANGE" => 4535,
            "TSMULTIRANGE" => 4533,
            "TSTZMULTIRANGE" => 4534,
            _ => crate::user_types::type_oid(data_type).unwrap_or(25),
        }
    }

    pub(crate) fn pg_type_name(data_type: &str) -> String {
        match Self::pg_type_oid(data_type) {
            16 => "bool",
            17 => "bytea",
            18 => "char",
            19 => "name",
            20 => "int8",
            21 => "int2",
            23 => "int4",
            25 => "text",
            26 => "oid",
            700 => "float4",
            701 => "float8",
            1042 => "bpchar",
            1043 => "varchar",
            1560 => "bit",
            1562 => "varbit",
            1082 => "date",
            1083 => "time",
            1114 => "timestamp",
            1184 => "timestamptz",
            1700 => "numeric",
            2206 => "regtype",
            2950 => "uuid",
            3802 => "jsonb",
            142 => "xml",
            _ => "text",
        }
        .to_string()
    }

    /// A declared type's modifier as `pg_attribute.atttypmod` stores it:
    /// `numeric(p,s)` packs precision and scale, `varchar(n)`/`char(n)` the
    /// length, each offset by 4; -1 without one.
    pub(crate) fn pg_type_modifier(data_type: &str) -> i64 {
        let upper = data_type.trim().to_ascii_uppercase();
        if upper.ends_with("[]") {
            return -1;
        }
        let Some((base, rest)) = upper.split_once('(') else {
            return -1;
        };
        let numbers: Vec<i64> = rest
            .trim_end_matches(')')
            .split(',')
            .filter_map(|n| n.trim().parse().ok())
            .collect();
        match (base.trim(), numbers.as_slice()) {
            ("NUMERIC" | "DECIMAL", [p]) => (p << 16) + 4,
            ("NUMERIC" | "DECIMAL", [p, s]) => ((p << 16) | s) + 4,
            ("VARCHAR" | "CHARACTER VARYING" | "CHAR" | "CHARACTER" | "BPCHAR", [n]) => n + 4,
            _ => -1,
        }
    }

    /// `pg_attribute.attstorage` for a declared type: fixed-width types are
    /// stored plain, numeric in the main tuple, and varlena types extended.
    pub(crate) fn pg_type_storage(data_type: &str) -> &'static str {
        if let Some(kind) = crate::geometric::Kind::of(data_type) {
            return kind.tystorage();
        }
        match Self::pg_type_oid(data_type) {
            16 | 18 | 20 | 21 | 23 | 26 | 700 | 701 | 1082 | 1083 | 1114 | 1184 | 1186 | 1266
            | 2950 => "p",
            1700 => "m",
            _ => "x",
        }
    }

    pub(crate) fn pg_type_length(data_type: &str) -> i64 {
        if let Some(kind) = crate::geometric::Kind::of(data_type) {
            return kind.typlen();
        }
        match Self::pg_type_oid(data_type) {
            16 => 1,
            20 | 701 | 1083 | 1114 | 1184 => 8,
            18 => 1,
            21 => 2,
            23 | 26 | 700 | 1082 | 2206 => 4,
            2950 => 16,
            _ => -1,
        }
    }

    /// `pg_attribute.attalign`: every geometric type aligns on a double.
    pub(crate) fn pg_attribute_align(data_type: &str) -> &'static str {
        if crate::geometric::is_geometric_type(data_type) {
            return "d";
        }
        "i"
    }

    pub(crate) fn is_virtual_schema(schema_name: &str) -> bool {
        schema_name.eq_ignore_ascii_case("pg_catalog")
            || schema_name.eq_ignore_ascii_case("information_schema")
    }

    pub(crate) fn is_pg_catalog_virtual_table_name(table_name: &str) -> bool {
        matches!(
            table_name.to_ascii_lowercase().as_str(),
            "pg_database"
                | "pg_namespace"
                | "pg_class"
                | "pg_attribute"
                | "pg_index"
                | "pg_constraint"
                | "pg_type"
                | "pg_proc"
                | "pg_range"
                | "pg_settings"
                | "pg_roles"
                | "pg_user"
                | "pg_tables"
                | "pg_views"
                | "pg_matviews"
                | "pg_sequences"
                | "pg_stat_user_tables"
                | "pg_stat_all_tables"
                | "pg_stat_user_indexes"
                | "pg_stat_all_indexes"
                | "pg_stat_database"
                | "pg_stat_bgwriter"
                | "pg_stat_checkpointer"
                | "pg_stat_wal"
                | "pg_stat_archiver"
                | "pg_stat_slru"
                | "pg_stat_io"
                | "pg_stat_replication"
                | "pg_stat_subscription"
                | "pg_stat_user_functions"
                | "pg_stat_sys_functions"
                | "pg_stat_all_functions"
                | "pg_stat_progress_vacuum"
                | "pg_stat_progress_analyze"
                | "pg_stat_progress_create_index"
                | "pg_stat_progress_basebackup"
                | "pg_stat_progress_cluster"
                | "pg_stat_progress_copy"
                | "pg_statio_user_tables"
                | "pg_statio_sys_tables"
                | "pg_statio_all_tables"
                | "pg_statio_user_indexes"
                | "pg_statio_sys_indexes"
                | "pg_statio_all_indexes"
                | "pg_statio_user_sequences"
                | "pg_statio_sys_sequences"
                | "pg_statio_all_sequences"
                | "pg_statistic"
                | "pg_stats"
                | "pg_statistic_ext"
                | "pg_statistic_ext_data"
                | "pg_stats_ext"
                | "pg_stats_ext_exprs"
                | "pg_indexes"
                | "pg_attrdef"
                | "pg_description"
                | "pg_shdescription"
                | "pg_largeobject"
                | "pg_largeobject_metadata"
                | "pg_enum"
                | "pg_collation"
                | "pg_am"
                | "pg_operator"
                | "pg_cast"
                | "pg_locks"
                | "pg_stat_activity"
                | "pg_prepared_statements"
                | "pg_cursors"
                | "pg_timezone_names"
                | "pg_timezone_abbrevs"
                | "pg_auth_members"
                | "pg_db_role_setting"
                | "pg_tablespace"
                | "pg_event_trigger"
                | "pg_extension"
                | "pg_language"
                | "pg_depend"
                | "pg_foreign_data_wrapper"
                | "pg_foreign_server"
                | "pg_user_mapping"
                | "pg_available_extensions"
                | "pg_available_extension_versions"
                | "pg_opclass"
                | "pg_opfamily"
                | "pg_amop"
                | "pg_amproc"
                | "pg_aggregate"
                | "pg_sequence"
                | "pg_foreign_table"
                | "pg_rewrite"
                | "pg_policy"
                | "pg_trigger"
                | "pg_statistic_ext"
                | "pg_publication"
                | "pg_publication_namespace"
                | "pg_publication_rel"
                | "pg_inherits"
                | "pg_partitioned_table"
                | "pg_ts_config"
                | "pg_ts_config_map"
                | "pg_ts_dict"
                | "pg_ts_parser"
                | "pg_ts_template"
        )
    }

    pub(crate) fn schema_name_by_id(
        db_name: &str,
        schemas: &[nodus_catalog::SchemaDescriptor],
        schema_id: nodus_catalog::SchemaId,
    ) -> String {
        schemas
            .iter()
            .find(|schema| schema.id == schema_id)
            .map(|schema| schema.name.clone())
            .unwrap_or_else(|| {
                let _ = db_name;
                "public".to_string()
            })
    }
}

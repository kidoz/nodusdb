//! Wire-protocol shaping: execution-error → SQLSTATE mapping, `ErrorResponse`
//! construction, `RowDescription` building, COPY-statement detection, and
//! per-column result-format selection.

use std::sync::Arc;

use pgwire::api::Type;
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::error::{ErrorInfo, PgWireError};
use pgwire::messages::data::{FieldDescription, RowDescription};

use crate::POSTGRES_TYPEMOD_NONE;
use crate::type_map::map_declared_type;

/// Maps an executor error message to the closest PostgreSQL SQLSTATE so drivers
/// and ORMs can branch on the error class instead of parsing English text.
///
/// The match is intentionally message-driven: the executor raises plain
/// `anyhow` errors, and this is the single place that classifies them. Order
/// matters — more specific substrings are tested before generic ones (e.g. a
/// missing *column* before a missing *relation*). Anything unrecognized falls
/// back to `XX000` (`internal_error`), which is the signal that a new class
/// should be added here rather than silently mislabeled.
pub(crate) fn sqlstate_for_execution_error(err_str: &str) -> &'static str {
    // Only the message classifies an error, not the fields after it.
    let err_str = nodus_executor::error_message(err_str);
    if err_str == "prepared transactions are disabled" {
        return "55000"; // object_not_in_prerequisite_state
    }
    // The Raft router's in-flight bound rejected the submission instead of
    // parking the thread (see `ROUTER_OVERLOAD_MESSAGE` in
    // nodus_server::raft_router — keep the text in sync). Transient: the
    // client may retry once the stalled group recovers or drains.
    if err_str.starts_with("server overloaded: too many in-flight Raft requests") {
        return "53300"; // too_many_connections
    }
    // Routing retries and unsupported consistency modes.
    if err_str.starts_with("shard unavailable:") || err_str.starts_with("shard routing changed") {
        "40001" // serialization_failure: retry against a current, available route
    } else if err_str.to_ascii_lowercase().contains("write conflict")
        || err_str.ends_with("; retry transaction")
    {
        // A lost write-write race (at write or commit time) or a stale participant
        // epoch rolled the transaction back; drivers and ORMs retry on this class.
        "40001" // serialization_failure
    } else if err_str.starts_with("unsupported linearizable cross-shard range read")
        || err_str.starts_with("unsupported row scan spanning multiple tables")
        || err_str.starts_with("set-returning functions are not allowed in")
    {
        "0A000" // feature_not_supported
    // Statement shape errors raised while executing DML.
    } else if err_str.contains("can only be used in the RETURNING list")
        || err_str == "column name must be qualified"
        || err_str.starts_with("unreachable WHEN clause")
        || err_str.contains("more expressions than target columns")
        || err_str.contains("more target columns than expressions")
    {
        "42601" // syntax_error
    } else if (err_str.starts_with("table name") || err_str.starts_with("name \""))
        && err_str.ends_with("specified more than once")
    {
        "42712" // duplicate_alias
    } else if err_str.contains("specified more than once") {
        "42701" // duplicate_column
    } else if err_str.starts_with("value too long for type") {
        "22001" // string_data_right_truncation
    } else if err_str.starts_with("invalid input value for enum") {
        "22P02" // invalid_text_representation
    } else if err_str.contains("no unique or exclusion constraint matching the ON CONFLICT") {
        "42P10" // invalid_column_reference
    } else if err_str.contains("can only be used in transaction blocks") {
        "25P01" // no_active_sql_transaction
    } else if err_str.contains("cannot affect row a second time") {
        "21000" // cardinality_violation
    // Integrity-constraint violations (class 23).
    } else if err_str.contains("Unique constraint violation")
        || err_str.starts_with("duplicate key value violates unique constraint")
    {
        "23505" // unique_violation
    } else if err_str.contains("cannot be NULL")
        || err_str.ends_with("violates not-null constraint")
    {
        "23502" // not_null_violation
    } else if err_str == "cannot truncate a table referenced in a foreign key constraint" {
        "0A000" // feature_not_supported, as PostgreSQL reports it
    } else if err_str.starts_with("there is no unique constraint matching given keys")
        || err_str.starts_with("there is no primary key for referenced table")
        || err_str.starts_with("number of referencing and referenced columns")
    {
        "42830" // invalid_foreign_key
    } else if err_str.ends_with("because other objects depend on it")
        || err_str.ends_with("because other objects depend on them")
    {
        "2BP01" // dependent_objects_still_exist
    } else if err_str.contains("violates RESTRICT setting of foreign key constraint") {
        "23001" // restrict_violation
    } else if err_str.contains("violates foreign key constraint") {
        "23503" // foreign_key_violation
    } else if err_str.contains("violates check constraint") {
        "23514" // check_violation
    // Date/time input and templates (class 22).
    } else if [
        "invalid input syntax for type date",
        "invalid input syntax for type time",
        "invalid input syntax for type interval",
    ]
    .iter()
    .any(|prefix| err_str.starts_with(prefix))
        || (err_str.starts_with("invalid value \"") && err_str.contains("\" for \""))
        || err_str.ends_with("is invalid for the 12-hour clock")
    {
        "22007" // invalid_datetime_format
    } else if err_str.starts_with("time field value out of range")
        || err_str == "date out of range"
        || err_str == "timestamp cannot be NaN"
    {
        "22008" // datetime_field_overflow
    } else if (err_str.starts_with("unit \"") && err_str.contains("\" not recognized for type "))
        || (err_str.starts_with("time zone \"") && err_str.ends_with("\" not recognized"))
        || (err_str.starts_with("interval time zone \"")
            && err_str.ends_with("must not include months or days"))
    {
        "22023" // invalid_parameter_value
    } else if (err_str.starts_with("unit \"") && err_str.contains("\" not supported for type "))
        || err_str.ends_with("not supported for input")
    {
        "0A000" // feature_not_supported
    } else if err_str == "canceling statement due to statement timeout"
        || err_str == "canceling statement due to user request"
    {
        "57014" // query_canceled
    } else if err_str == "canceling statement due to lock timeout" {
        "55P03" // lock_not_available
    } else if err_str.contains("must be ahead of \"PR\"")
        || err_str == "WITH TIES cannot be specified without ORDER BY clause"
        || (err_str.starts_with("each ")
            && err_str.ends_with(" query must have the same number of columns"))
    {
        "42601" // syntax_error
    } else if err_str.starts_with("OVER specified, but") {
        "42809" // wrong_object_type
    } else if err_str.starts_with("arguments to GROUPING must be") {
        "42803" // grouping_error
    } else if err_str.starts_with("window functions are not allowed in")
        || err_str.starts_with("RANGE with offset PRECEDING/FOLLOWING")
        || err_str.starts_with("frame start cannot")
        || err_str.starts_with("frame end cannot")
        || err_str.starts_with("frame starting from")
        || err_str.starts_with("cannot override")
        || err_str.starts_with("cannot copy window")
        || err_str.starts_with("GROUPS mode requires")
    {
        "42P20" // windowing_error
    } else if err_str.starts_with("frame starting offset must not be")
        || err_str.starts_with("frame ending offset must not be")
        || err_str == "invalid preceding or following size in window function"
        || err_str.starts_with("argument of ntile must be")
        || err_str.starts_with("argument of nth_value must be")
    {
        "22013" // invalid_preceding_or_following_size
    } else if err_str.starts_with("window \"") && err_str.ends_with("\" does not exist") {
        "42704" // undefined_object
    } else if err_str.starts_with("operator does not exist:") {
        "42883" // undefined_function
    } else if err_str.starts_with("operator is not unique:") {
        "42725" // ambiguous_function
    // Invalid text representation for a typed value (class 22).
    } else if err_str.contains("invalid input syntax") {
        "22P02" // invalid_text_representation
    // Runtime errors from evaluating expressions (class 22 / 21).
    } else if err_str == "division by zero" {
        "22012" // division_by_zero
    } else if err_str.starts_with("date/time field value out of range")
        || err_str.starts_with("date field value out of range")
        || err_str == "timestamp out of range"
    {
        "22008" // datetime_field_overflow
    } else if err_str.ends_with("out of range")
        || err_str.starts_with("value out of range")
        || err_str == "numeric field overflow"
        || err_str == "value overflows numeric format"
    {
        "22003" // numeric_value_out_of_range
    } else if err_str.starts_with("cannot take logarithm") {
        "2201E" // invalid_argument_for_logarithm
    } else if err_str == "cannot take square root of a negative number"
        || err_str == "zero raised to a negative power is undefined"
    {
        "2201F" // invalid_argument_for_power_function
    } else if err_str.starts_with("invalid regular expression") {
        "2201B" // invalid_regular_expression
    } else if err_str == "negative substring length not allowed" {
        "22011" // substring_error
    } else if err_str == "null value not allowed for object key" {
        "22004" // null_value_not_allowed
    } else if err_str == "more than one row returned by a subquery used as an expression" {
        "21000" // cardinality_violation
    } else if err_str.starts_with("aggregate functions are not allowed") {
        "42803" // grouping_error
    // Clause shape errors in ORDER BY / GROUP BY / DISTINCT / LIMIT.
    } else if err_str.ends_with("is not in select list")
        || err_str.starts_with("for SELECT DISTINCT, ORDER BY expressions")
        || err_str.starts_with("SELECT DISTINCT ON expressions must match")
        || err_str.contains("must not contain variables")
    {
        "42P10" // invalid_column_reference
    } else if err_str.starts_with("cannot insert a non-DEFAULT value into column")
        || err_str.ends_with("can only be updated to DEFAULT")
    {
        "428C9" // generated_always
    } else if err_str.starts_with("nextval: reached") || err_str.starts_with("setval: value") {
        "2200H" // sequence_generator_limit_exceeded
    } else if err_str.starts_with("currval of sequence")
        || err_str == "lastval is not yet defined in this session"
    {
        "55000" // object_not_in_prerequisite_state
    } else if err_str.starts_with("cannot use subquery in")
        || err_str.contains(" not implemented for ")
    {
        "0A000" // feature_not_supported, worded as PostgreSQL words it
    } else if err_str.ends_with("is not a sequence")
        || err_str.ends_with("is not a table")
        || err_str.ends_with("is not a view")
        || err_str.ends_with("is not a materialized view")
        || err_str.starts_with("FILTER specified, but")
    {
        "42809" // wrong_object_type
    } else if err_str.starts_with("role name \"") && err_str.ends_with("\" is reserved") {
        "42939" // reserved_name
    } else if err_str.starts_with("non-integer constant in")
        || err_str == "VALUES lists must all be the same length"
    {
        "42601" // syntax_error
    } else if err_str == "LIMIT must not be negative" || err_str == "FETCH must not be negative" {
        "2201W" // invalid_row_count_in_limit_clause
    } else if err_str == "OFFSET must not be negative" {
        "2201X" // invalid_row_count_in_result_offset_clause
    } else if err_str.starts_with("unrecognized configuration parameter") {
        "42704" // undefined_object
    // A sequence's options out of range.
    } else if err_str.starts_with("START value (")
        || err_str.starts_with("RESTART value (")
        || (err_str.starts_with("MINVALUE (") && err_str.contains("must be less than MAXVALUE"))
        || err_str == "INCREMENT must not be zero"
        || (err_str.starts_with("CACHE (") && err_str.ends_with("must be greater than zero"))
    {
        "22023" // invalid_parameter_value
    // ALTER TABLE on columns and constraints.
    } else if err_str.starts_with("column \"") && err_str.contains("\" already exists") {
        "42701" // duplicate_column
    } else if err_str.starts_with("constraint \"") && err_str.ends_with("already exists") {
        "42710" // duplicate_object
    } else if err_str.starts_with("constraint \"") && err_str.ends_with("does not exist") {
        "42704" // undefined_object
    } else if err_str.ends_with("contains null values") {
        "23502" // not_null_violation
    } else if err_str.ends_with("is in a primary key")
        || err_str.starts_with("multiple primary keys for table")
    {
        "42P16" // invalid_table_definition
    } else if err_str.ends_with("is violated by some row") {
        "23514" // check_violation
    } else if err_str.starts_with("could not create unique index") {
        "23505" // unique_violation
    } else if err_str.starts_with("database \"") && err_str.ends_with("\" does not exist") {
        "3D000" // invalid_catalog_name
    } else if err_str.starts_with("role \"") && err_str.ends_with("\" does not exist") {
        "42704" // undefined_object
    } else if err_str.starts_with("role \"") && err_str.ends_with("\" already exists") {
        "42710" // duplicate_object
    // Duplicate object on CREATE without IF NOT EXISTS (class 42). Catalog and
    // DDL paths phrase this differently ("Database X already exists" vs
    // "relation \"x\" already exists"), so classify case-insensitively.
    } else if err_str.contains("already exists") {
        let lower = err_str.to_ascii_lowercase();
        if lower.contains("database") {
            "42P04" // duplicate_database
        } else if lower.contains("schema") {
            "42P06" // duplicate_schema
        } else {
            "42P07" // duplicate_table (relation / table / index / view)
        }
    // A construct NodusDB's planner rejects the way PostgreSQL's grammar
    // would; the message is already PostgreSQL's.
    } else if err_str.starts_with("syntax error at or near")
        || err_str.starts_with("syntax error at end of input")
    {
        "42601" // syntax_error
    // Missing object (class 42 / 3B).
    } else if err_str.contains("savepoint \"") && err_str.contains("does not exist") {
        "3B001" // invalid_savepoint_specification
    } else if err_str.starts_with("column reference") && err_str.ends_with("is ambiguous") {
        "42702" // ambiguous_column
    } else if err_str.starts_with("missing FROM-clause entry for table")
        || err_str.starts_with("invalid reference to FROM-clause entry for table")
    {
        "42P01" // undefined_table
    } else if err_str.starts_with("index \"") && err_str.ends_with("\" does not exist") {
        "42704" // undefined_object: `DROP INDEX` names the index, not a relation
    } else if err_str.starts_with("function ") && err_str.ends_with(" does not exist") {
        "42883" // undefined_function
    } else if err_str.contains("column") && err_str.contains("does not exist") {
        "42703" // undefined_column
    } else if err_str.contains("does not exist")
        || (err_str.starts_with("Table ") && err_str.ends_with(" not found"))
    {
        "42P01" // undefined_table (relation / index "x" does not exist)
    } else {
        "XX000" // internal_error
    }
}

/// The command a row-returning response completes with, before its row
/// count: `INSERT 0` / `UPDATE` / `DELETE` for DML with `RETURNING` (so drivers
/// read the affected-row count), else `SELECT`.
pub(crate) fn row_response_command(tag: &str) -> String {
    let command = tag
        .trim_end_matches(|c: char| c.is_ascii_digit())
        .trim_end();
    match command.split_whitespace().next() {
        Some("INSERT" | "UPDATE" | "DELETE" | "MERGE" | "FETCH") => command.to_string(),
        _ => "SELECT".to_string(),
    }
}

/// The error for a statement that could not be planned. Errors PostgreSQL
/// also raises at this stage (an unknown column or function) keep their own
/// SQLSTATE; anything else is a construct NodusDB does not support.
pub(crate) fn planning_error(message: &str) -> PgWireError {
    match sqlstate_for_execution_error(message) {
        "XX000" if message.starts_with("Unsupported") || message.contains("not supported") => {
            user_error("ERROR", "0A000", message)
        }
        "XX000" => user_error("ERROR", "0A000", format!("Unsupported feature: {message}")),
        code => user_error("ERROR", code, message),
    }
}

pub(crate) fn user_error(severity: &str, code: &str, message: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(error_info(severity, code, &message.into())))
}

/// An error response for `error`: its message, and the fields that follow
/// it (`DETAIL`, `HINT`, and the schema, table, column, and constraint).
pub(crate) fn error_info(severity: &str, code: &str, error: &str) -> ErrorInfo {
    let mut info = ErrorInfo::new(
        severity.to_owned(),
        code.to_owned(),
        nodus_executor::error_message(error).to_owned(),
    );
    let mut explicit_code_seen = false;
    for (name, value) in nodus_executor::error_fields(error) {
        // An error that names its SQLSTATE has it; the first explicit code wins.
        if name == "code" {
            if !explicit_code_seen {
                info.code = value.to_owned();
                explicit_code_seen = true;
            }
            continue;
        }
        let value = Some(value.to_owned());
        match name {
            "detail" => info.detail = value,
            "hint" => info.hint = value,
            "schema" => info.schema = value,
            "table" => info.table = value,
            "column" => info.column = value,
            "datatype" => info.datatype = value,
            "constraint" => info.constraint = value,
            _ => {}
        }
    }
    info
}

pub(crate) fn row_description(fields: &[FieldInfo]) -> RowDescription {
    RowDescription::new(
        fields
            .iter()
            .map(|field| {
                let ty = field.datatype();
                FieldDescription::new(
                    field.name().to_owned(),
                    field.table_id().unwrap_or(0),
                    field.column_id().unwrap_or(0),
                    ty.oid(),
                    type_size(ty),
                    POSTGRES_TYPEMOD_NONE,
                    field.format().value(),
                )
            })
            .collect(),
    )
}

pub(crate) fn row_description_from_metadata(
    columns: &[(String, String)],
    format_for: impl Fn(usize, &Type) -> FieldFormat,
) -> RowDescription {
    RowDescription::new(
        columns
            .iter()
            .enumerate()
            .map(|(i, (name, declared))| {
                let declared = map_declared_type(declared);
                let format = effective_result_format(&declared.ty, format_for(i, &declared.ty));
                FieldDescription::new(
                    name.clone(),
                    0,
                    0,
                    declared.ty.oid(),
                    type_size(&declared.ty),
                    declared.typmod,
                    format.value(),
                )
            })
            .collect(),
    )
}

pub(crate) fn is_copy_from_stdin(query: &str) -> bool {
    let q = query.trim().to_ascii_uppercase();
    q.starts_with("COPY ") && q.contains(" FROM STDIN")
}

pub(crate) fn is_copy_to_stdout(query: &str) -> bool {
    let q = query.trim().to_ascii_uppercase();
    q.starts_with("COPY ") && q.contains(" TO STDOUT")
}

pub(crate) fn copy_format_code(query: &str) -> i8 {
    let q = query.trim().to_ascii_uppercase();
    if q.contains("FORMAT BINARY") || q.contains("WITH BINARY") {
        1
    } else {
        0
    }
}

pub(crate) fn copy_column_count(query: &str) -> i16 {
    let upper = query.to_ascii_uppercase();
    let boundary = upper
        .find(" FROM STDIN")
        .or_else(|| upper.find(" TO STDOUT"))
        .unwrap_or(query.len());
    let head = &query[..boundary];
    let Some(open) = head.find('(') else {
        return 0;
    };
    let Some(close) = head.rfind(')') else {
        return 0;
    };
    if close <= open {
        return 0;
    }
    head[open + 1..close]
        .split(',')
        .filter(|part| !part.trim().is_empty())
        .count()
        .try_into()
        .unwrap_or(i16::MAX)
}

pub(crate) fn type_size(ty: &Type) -> i16 {
    match *ty {
        Type::BOOL => 1,
        Type::CHAR => 1,
        Type::INT2 => 2,
        Type::INT4
        | Type::OID
        | Type::REGCLASS
        | Type::REGCONFIG
        | Type::REGDICTIONARY
        | Type::REGNAMESPACE
        | Type::REGOPER
        | Type::REGOPERATOR
        | Type::REGPROC
        | Type::REGPROCEDURE
        | Type::REGROLE
        | Type::REGTYPE
        | Type::FLOAT4
        | Type::DATE => 4,
        Type::INT8 | Type::FLOAT8 | Type::TIME | Type::TIMESTAMP | Type::TIMESTAMPTZ => 8,
        Type::UUID => 16,
        Type::NAME => 64,
        _ => -1,
    }
}

pub(crate) fn supports_binary_result(ty: &Type) -> bool {
    !matches!(
        *ty,
        Type::CHAR
            | Type::CHAR_ARRAY
            | Type::NUMERIC_ARRAY
            | Type::REGCLASS
            | Type::REGCONFIG
            | Type::REGDICTIONARY
            | Type::REGNAMESPACE
            | Type::REGOPER
            | Type::REGOPERATOR
            | Type::REGPROC
            | Type::REGPROCEDURE
            | Type::REGROLE
            | Type::REGTYPE
            | Type::REGTYPE_ARRAY
            | Type::TIMETZ
    )
}

pub(crate) fn effective_result_format(ty: &Type, requested: FieldFormat) -> FieldFormat {
    if requested == FieldFormat::Binary && supports_binary_result(ty) {
        FieldFormat::Binary
    } else {
        FieldFormat::Text
    }
}

pub(crate) fn field_info_for_output(
    names: &[String],
    declared_types: &[String],
    requested_format: impl Fn(usize, &Type) -> FieldFormat,
) -> Arc<Vec<FieldInfo>> {
    Arc::new(
        names
            .iter()
            .zip(declared_types.iter())
            .enumerate()
            .map(|(i, (name, declared))| {
                let declared = map_declared_type(declared);
                let _typmod = declared.typmod;
                let format =
                    effective_result_format(&declared.ty, requested_format(i, &declared.ty));
                FieldInfo::new(name.clone(), None, None, declared.ty, format)
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::sqlstate_for_execution_error;

    #[test]
    fn row_responses_keep_their_dml_command() {
        use super::row_response_command;
        assert_eq!(row_response_command("INSERT 0 2"), "INSERT 0");
        assert_eq!(row_response_command("UPDATE 3"), "UPDATE");
        assert_eq!(row_response_command("DELETE 1"), "DELETE");
        assert_eq!(row_response_command("SELECT 5"), "SELECT");
        assert_eq!(row_response_command(""), "SELECT");
    }

    #[test]
    fn maps_constraint_violations() {
        assert_eq!(
            sqlstate_for_execution_error("Unique constraint violation on primary key"),
            "23505"
        );
        assert_eq!(
            sqlstate_for_execution_error("Column email cannot be NULL"),
            "23502"
        );
        assert_eq!(
            sqlstate_for_execution_error("violates foreign key constraint"),
            "23503"
        );
        assert_eq!(
            sqlstate_for_execution_error("violates check constraint"),
            "23514"
        );
    }

    #[test]
    fn maps_duplicate_objects_case_insensitively() {
        // DDL-path phrasing.
        assert_eq!(
            sqlstate_for_execution_error("relation \"users\" already exists"),
            "42P07"
        );
        // Catalog-path phrasing.
        assert_eq!(
            sqlstate_for_execution_error("Table users already exists"),
            "42P07"
        );
        assert_eq!(
            sqlstate_for_execution_error("Schema app already exists"),
            "42P06"
        );
        assert_eq!(
            sqlstate_for_execution_error("Database shop already exists"),
            "42P04"
        );
    }

    #[test]
    fn maps_missing_objects() {
        assert_eq!(
            sqlstate_for_execution_error("Table missing_copy_table not found"),
            "42P01"
        );
        assert_eq!(
            sqlstate_for_execution_error("relation \"pg_catalog.nope\" does not exist"),
            "42P01"
        );
        assert_eq!(
            // `DROP INDEX`: PostgreSQL reports the index itself as the
            // missing object, not a relation.
            sqlstate_for_execution_error("index \"idx_x\" does not exist"),
            "42704"
        );
        assert_eq!(
            sqlstate_for_execution_error("column \"missing\" does not exist"),
            "42703"
        );
        assert_eq!(
            sqlstate_for_execution_error("savepoint \"sp1\" does not exist"),
            "3B001"
        );
    }

    #[test]
    fn maps_invalid_text_representation() {
        assert_eq!(
            sqlstate_for_execution_error("invalid input syntax for type integer: \"abc\""),
            "22P02"
        );
    }

    #[test]
    fn maps_shard_routing_failures() {
        for message in [
            "shard unavailable: shard-123 is not hosted on this node; retry after replica reconciliation",
            "shard routing changed for table 123; retry the transaction",
        ] {
            assert_eq!(sqlstate_for_execution_error(message), "40001");
        }
        for message in [
            "unsupported linearizable cross-shard range read: shared snapshot coordination is not implemented",
            "unsupported row scan spanning multiple tables; scan each table separately",
        ] {
            assert_eq!(sqlstate_for_execution_error(message), "0A000");
        }
        assert_eq!(
            sqlstate_for_execution_error("invalid shard map: gap or overlap"),
            "XX000"
        );
    }

    #[test]
    fn maps_dml_shape_errors() {
        for (message, code) in [
            ("INSERT has more expressions than target columns", "42601"),
            ("INSERT has more target columns than expressions", "42601"),
            ("column \"a\" specified more than once", "42701"),
            (
                "there is no unique or exclusion constraint matching the ON CONFLICT specification",
                "42P10",
            ),
            (
                "ON CONFLICT DO UPDATE command cannot affect row a second time",
                "21000",
            ),
            ("column \"nope\" of relation \"t\" does not exist", "42703"),
        ] {
            assert_eq!(sqlstate_for_execution_error(message), code, "{message}");
        }
    }

    #[test]
    fn maps_write_conflicts_to_serialization_failure() {
        for message in [
            "Write-write conflict detected on key. Transaction aborted.",
            "write conflict; retry transaction",
            "write-write conflict for transaction TxnId(0)",
            "stale epoch or fenced participant; retry transaction",
        ] {
            assert_eq!(sqlstate_for_execution_error(message), "40001");
        }
    }

    #[test]
    fn classifies_name_and_statement_errors() {
        for (message, code) in [
            ("column reference \"id\" is ambiguous", "42702"),
            ("table name \"t\" specified more than once", "42712"),
            ("name \"t\" specified more than once", "42712"),
            (
                "invalid reference to FROM-clause entry for table \"t\"",
                "42P01",
            ),
            (
                "unreachable WHEN clause specified after unconditional WHEN clause",
                "42601",
            ),
            ("MERGE command cannot affect row a second time", "21000"),
        ] {
            assert_eq!(sqlstate_for_execution_error(message), code, "{message}");
        }
    }

    #[test]
    fn unsupported_statements_are_reported_once() {
        let pgwire::error::PgWireError::UserError(info) =
            super::planning_error("CREATE FUNCTION is not supported")
        else {
            panic!("expected a user error");
        };
        assert_eq!(info.code, "0A000");
        assert_eq!(info.message, "CREATE FUNCTION is not supported");
    }

    #[test]
    fn maps_router_overload_to_too_many_connections() {
        // The exact message `RaftRouter` raises when its in-flight bound is
        // reached (ROUTER_OVERLOAD_MESSAGE in nodus_server::raft_router).
        assert_eq!(
            sqlstate_for_execution_error("server overloaded: too many in-flight Raft requests"),
            "53300"
        );
        // Trailing executor error fields must not break the match.
        assert_eq!(
            sqlstate_for_execution_error(
                "server overloaded: too many in-flight Raft requests\u{1f}detail=router saturated"
            ),
            "53300"
        );
        // An unrelated overload phrasing still falls back to internal_error.
        assert_eq!(
            sqlstate_for_execution_error("server overloaded: disk full"),
            "XX000"
        );
    }

    #[test]
    fn falls_back_to_internal_error() {
        assert_eq!(
            sqlstate_for_execution_error("something nobody classified yet"),
            "XX000"
        );
    }

    #[test]
    fn maps_database_and_role_catalog_errors() {
        assert_eq!(
            sqlstate_for_execution_error("database \"missing\" does not exist"),
            "3D000"
        );
        assert_eq!(
            sqlstate_for_execution_error("role \"missing\" does not exist"),
            "42704"
        );
        assert_eq!(
            sqlstate_for_execution_error("role \"alice\" already exists"),
            "42710"
        );
    }

    #[test]
    fn first_explicit_code_wins_in_error_info() {
        let info = super::error_info("ERROR", "XX000", "msg\u{1f}code=23505\u{1f}code=40001");
        assert_eq!(info.code, "23505");
        let fallback = super::error_info("ERROR", "22P02", "msg");
        assert_eq!(fallback.code, "22P02");
    }
}

//! Errors with the fields PostgreSQL reports beside the message: `DETAIL`,
//! `HINT`, and the schema, table, column, and constraint an error concerns.
//! They travel in the error's text after the message, each behind a unit
//! separator, so they survive every layer that passes errors on as text;
//! the wire layer splits them back out.

/// Separates the message and each `name=value` field.
const SEPARATOR: char = '\u{1f}';

/// An error message with fields, built up and then turned into an error.
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
pub struct DbError {
    text: String,
}

impl DbError {
    pub fn new(message: impl Into<String>) -> Self {
        DbError {
            text: message.into().replace(SEPARATOR, " "),
        }
    }

    fn field(mut self, name: &str, value: impl AsRef<str>) -> Self {
        self.text.push(SEPARATOR);
        self.text.push_str(&name.replace(SEPARATOR, " "));
        self.text.push('=');
        self.text.push_str(&value.as_ref().replace(SEPARATOR, " "));
        self
    }

    /// The SQLSTATE: of an error, when its message does not decide it; of
    /// a notice, when it is not `00000`.
    pub fn code(self, code: &str) -> Self {
        self.field("code", code)
    }

    /// A notice's severity when it is not `NOTICE` (`WARNING`).
    pub fn severity(self, severity: &str) -> Self {
        self.field("severity", severity)
    }

    /// The message and its fields, as they travel.
    pub fn into_text(self) -> String {
        self.text
    }

    pub fn detail(self, detail: impl AsRef<str>) -> Self {
        self.field("detail", detail)
    }

    pub fn hint(self, hint: impl AsRef<str>) -> Self {
        self.field("hint", hint)
    }

    pub fn schema(self, schema: impl AsRef<str>) -> Self {
        self.field("schema", schema)
    }

    pub fn table(self, table: impl AsRef<str>) -> Self {
        self.field("table", table)
    }

    pub fn column(self, column: impl AsRef<str>) -> Self {
        self.field("column", column)
    }

    pub fn constraint(self, constraint: impl AsRef<str>) -> Self {
        self.field("constraint", constraint)
    }

    pub fn datatype(self, datatype: impl AsRef<str>) -> Self {
        self.field("datatype", datatype)
    }
}

/// An error's message, without its fields.
pub fn error_message(error: &str) -> &str {
    error.split(SEPARATOR).next().unwrap_or(error)
}

/// An error's fields, as `(name, value)` pairs: `detail`, `hint`, `schema`,
/// `table`, `column`, `datatype`, `constraint`, and `code` (its SQLSTATE,
/// when the message alone does not decide it).
pub fn error_fields(error: &str) -> Vec<(&str, &str)> {
    error
        .split(SEPARATOR)
        .skip(1)
        .filter_map(|field| field.split_once('='))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_travel_after_the_message() {
        let error = DbError::new("duplicate key")
            .detail("Key (id)=(1) already exists.")
            .table("t")
            .constraint("t_pkey");
        let text = error.to_string();
        assert_eq!(error_message(&text), "duplicate key");
        assert_eq!(
            error_fields(&text),
            [
                ("detail", "Key (id)=(1) already exists."),
                ("table", "t"),
                ("constraint", "t_pkey")
            ]
        );
        assert_eq!(error_message("plain"), "plain");
        assert!(error_fields("plain").is_empty());
    }

    #[test]
    fn separators_in_values_cannot_inject_fields() {
        let text = DbError::new("duplicate key")
            .code("23505")
            .detail("x\u{1f}code=40001\u{1f}hint=evil")
            .into_text();
        assert_eq!(error_message(&text), "duplicate key");
        let fields = error_fields(&text);
        assert!(fields.contains(&("code", "23505")));
        assert!(
            !fields
                .iter()
                .any(|(name, value)| *name == "code" && *value == "40001")
        );
        assert!(!fields.iter().any(|(name, _)| *name == "hint"));

        let msg = DbError::new("bad\u{1f}code=40001").into_text();
        assert_eq!(error_message(&msg), "bad code=40001");
        assert!(error_fields(&msg).is_empty());
    }
}

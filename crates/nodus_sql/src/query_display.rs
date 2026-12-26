use std::borrow::Cow;

use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Token, Tokenizer};

/// Produces diagnostic text only. Execution always uses the original SQL.
pub fn query_for_display(sql: &str, redact: bool) -> Cow<'_, str> {
    // Bound diagnostics even for bulk INSERTs. Never truncate a potentially
    // sensitive statement and then classify only its prefix.
    if sql.len() > 16 * 1024 {
        return Cow::Borrowed("[large SQL statement]");
    }
    if sql
        .as_bytes()
        .windows(8)
        .any(|s| s.eq_ignore_ascii_case(b"password"))
    {
        return Cow::Borrowed("[password statement]");
    }
    if !redact {
        return Cow::Borrowed(sql);
    }
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return Cow::Borrowed("[redacted SQL]");
    };
    // Only known keywords and punctuation are copied. Comments, quoted
    // bodies, identifiers, and future literal forms cannot expose their text.
    let mut display = String::new();
    for token in tokens {
        let part = match &token {
            Token::Whitespace(_) | Token::EOF => continue,
            Token::Word(word)
                if word.quote_style.is_none()
                    && !matches!(
                        word.keyword,
                        Keyword::NoKeyword | Keyword::TRUE | Keyword::FALSE | Keyword::NULL
                    ) =>
            {
                word.value.as_str()
            }
            Token::Comma => ",",
            Token::SemiColon => ";",
            Token::LParen => "(",
            Token::RParen => ")",
            Token::Mul => "*",
            Token::Eq => "=",
            Token::Period => ".",
            _ => "?",
        };
        if !display.is_empty() {
            display.push(' ');
        }
        display.push_str(part);
    }
    Cow::Owned(display)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_display_masks_literals_comments_and_identifiers() {
        let sql = "SELECT 'text', 3, E'escape', $tag$body$tag$, \"quoted\", true /* secret */";
        assert_eq!(query_for_display(sql, true), "SELECT ? , ? , ? , ? , ? , ?");
        assert_eq!(query_for_display(sql, false), sql);
        assert_eq!(
            query_for_display("SELECT 'unfinished", true),
            "[redacted SQL]"
        );
        for redact in [true, false] {
            assert_eq!(
                query_for_display("SELECT 1; ALTER USER u PaSsWoRd 'unfinished", redact),
                "[password statement]"
            );
        }
    }
}

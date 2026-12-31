//! Where a `$n` placeholder or a `;` can stand depends on how the warehouse quotes strings and names.

use crate::query::_helpers::statement::params::{
    Lexing, highest_placeholder, one_statement, renamed,
};
use crate::query::tests::test_types::{OneStatementTestCase, PlaceholderTestCase};

#[test]
fn given_a_warehouse_dialect_when_counting_placeholders_then_only_those_outside_its_strings_names_and_comments_count()
 {
    let test_cases = [
        PlaceholderTestCase {
            description: "a backslash escapes a GoogleSQL quote, so the string holds $1",
            sql: r"SELECT 'it\'s $1'",
            expected: [(Lexing::Postgres, 1), (Lexing::GoogleSql, 0), (Lexing::Databricks, 0)],
        },
        PlaceholderTestCase {
            description: "a backtick quotes a name on BigQuery and Databricks",
            sql: "SELECT `$1` FROM t",
            expected: [(Lexing::Postgres, 1), (Lexing::GoogleSql, 0), (Lexing::Databricks, 0)],
        },
        PlaceholderTestCase {
            description: "# starts a line comment only in GoogleSQL",
            sql: "SELECT $1 # $2\n",
            expected: [(Lexing::Postgres, 2), (Lexing::GoogleSql, 1), (Lexing::Databricks, 2)],
        },
        PlaceholderTestCase {
            description: "a GoogleSQL triple-quoted string runs to its tripled quote",
            sql: "SELECT '''a'$2''', $1",
            expected: [(Lexing::Postgres, 2), (Lexing::GoogleSql, 1), (Lexing::Databricks, 2)],
        },
        PlaceholderTestCase {
            description: "GoogleSQL comments don't nest, so the first */ ends the comment",
            sql: "SELECT /* /* */ $1 */ 2",
            expected: [(Lexing::Postgres, 0), (Lexing::GoogleSql, 1), (Lexing::Databricks, 0)],
        },
        PlaceholderTestCase {
            description: "a Databricks raw string takes no escapes, so it ends at the quote after the backslash",
            sql: r"SELECT r'\' || $1 || '$2'",
            expected: [(Lexing::Postgres, 1), (Lexing::GoogleSql, 2), (Lexing::Databricks, 1)],
        },
        PlaceholderTestCase {
            description: "a doubled backtick stands for itself in a Databricks name, and a backslash there is plain",
            sql: r"SELECT `a``$2`, `b\` + $1",
            expected: [(Lexing::Postgres, 2), (Lexing::GoogleSql, 0), (Lexing::Databricks, 1)],
        },
        PlaceholderTestCase {
            description: "a $ after a word character is part of the word, and $10 is one placeholder",
            sql: "SELECT a$3, $10",
            expected: [(Lexing::Postgres, 10), (Lexing::GoogleSql, 10), (Lexing::Databricks, 10)],
        },
    ];
    for test_case in test_cases {
        for (lexing, expected) in test_case.expected {
            assert_eq!(
                highest_placeholder(test_case.sql, lexing),
                expected,
                "{} ({lexing:?})",
                test_case.description
            );
        }
    }
}

#[test]
fn given_placeholders_when_renaming_them_then_only_those_outside_strings_names_and_comments_change()
{
    let sql = "SELECT $1 + $1, '$1', `$2` # $2\n, $10, a$2 /* $3 */";
    assert_eq!(
        renamed(sql, Lexing::GoogleSql, |n| format!("@p{n}")),
        "SELECT @p1 + @p1, '$1', `$2` # $2\n, @p10, a$2 /* $3 */"
    );
    assert_eq!(
        renamed(r"SELECT r'\' || $1", Lexing::Databricks, |n| format!(":p{n}")),
        r"SELECT r'\' || :p1"
    );
}

#[test]
fn given_a_warehouse_dialect_when_reading_one_statement_then_a_semicolon_in_its_strings_or_comments_does_not_end_it()
 {
    let test_cases = [
        OneStatementTestCase {
            description: "a ; in an escaped GoogleSQL string and a trailing # comment",
            sql: r"SELECT 'a\';' ; # done",
            lexing: Lexing::GoogleSql,
            expected: Some(r"SELECT 'a\';' "),
        },
        OneStatementTestCase {
            description: "a ; in a Databricks backtick name",
            sql: "SELECT 1 AS `a;b`;",
            lexing: Lexing::Databricks,
            expected: Some("SELECT 1 AS `a;b`"),
        },
        OneStatementTestCase {
            description: "a second statement after the ;",
            sql: "SELECT 1; SELECT 2",
            lexing: Lexing::GoogleSql,
            expected: None,
        },
        OneStatementTestCase {
            description: "a # line is not a comment on Databricks",
            sql: "SELECT 1; # x",
            lexing: Lexing::Databricks,
            expected: None,
        },
    ];
    for test_case in test_cases {
        assert_eq!(
            one_statement(test_case.sql, test_case.lexing).ok(),
            test_case.expected,
            "{}",
            test_case.description
        );
    }
}

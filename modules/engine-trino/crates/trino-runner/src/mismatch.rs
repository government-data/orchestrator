//! A load whose columns' types are not the table's (`TYPE_MISMATCH`): which
//! column. Trino says `Insert query has mismatched column types: Table:
//! [varchar, integer], Query: [varchar, varchar]`, the types in the
//! insert's order and no value; the insert names its columns. Together
//! they name the column a source changed (its bronze keeps the first
//! types), which the run's log says instead of a bare failure.

/// The table's and the query's types, as Trino listed them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    pub table: Vec<String>,
    pub query: Vec<String>,
}

impl Mismatch {
    /// The two lists of Trino's `TYPE_MISMATCH` message; `None` for any
    /// other message. Only types are kept: nothing else of the message.
    #[must_use]
    pub fn parse(message: &str) -> Option<Self> {
        let table = list_after(message, "Table: [")?;
        let query = list_after(message, "Query: [")?;
        (table.len() == query.len()).then_some(Self { table, query })
    }

    /// `column: what is read, table` for each column whose types differ,
    /// by the insert's column list; empty when the insert names none or
    /// another number of them.
    #[must_use]
    pub fn columns(&self, sql: &str) -> Vec<(String, String, String)> {
        let Some(names) = insert_columns(sql) else {
            return Vec::new();
        };
        if names.len() != self.table.len() {
            return Vec::new();
        }
        let differ: Vec<(String, String, String)> = names
            .into_iter()
            .zip(self.query.iter().zip(&self.table))
            .filter(|(_, (q, t))| q != t)
            .map(|(n, (q, t))| (n, q.clone(), t.clone()))
            .collect();
        // `varchar(36)` goes into `varchar`: Trino refused another base type.
        let base = |t: &str| t.split('(').next().unwrap_or(t).trim().to_owned();
        let other: Vec<_> = differ
            .iter()
            .filter(|(_, q, t)| base(q) != base(t))
            .cloned()
            .collect();
        if other.is_empty() {
            differ
        } else {
            other
        }
    }
}

/// The comma-separated list from `start` to its closing `]`, split at the
/// top level only (`decimal(10, 2)` is one type).
fn list_after(text: &str, start: &str) -> Option<Vec<String>> {
    let rest = &text[text.find(start)? + start.len()..];
    let mut depth = 0usize;
    let mut items = Vec::new();
    let mut item = String::new();
    for c in rest.chars() {
        match c {
            '(' | '[' => depth += 1,
            ')' if depth > 0 => depth -= 1,
            ']' if depth > 0 => depth -= 1,
            ']' => {
                items.push(item.trim().to_owned());
                return Some(items.into_iter().filter(|i| !i.is_empty()).collect());
            }
            ',' if depth == 0 => {
                items.push(item.trim().to_owned());
                item.clear();
                continue;
            }
            _ => {}
        }
        item.push(c);
    }
    None
}

/// The column list of `INSERT INTO table (a, "b", …)`, unquoted.
fn insert_columns(sql: &str) -> Option<Vec<String>> {
    let head = sql.trim_start();
    if !head.get(..11)?.eq_ignore_ascii_case("insert into") {
        return None;
    }
    let mut names = Vec::new();
    let mut name = String::new();
    let mut quoted = false;
    let mut open = false;
    let mut chars = head[11..].chars().peekable();
    while let Some(c) = chars.next() {
        match (open, quoted, c) {
            (false, false, '"') => quoted = true,
            (false, true, '"') => quoted = false,
            (false, false, '(') => open = true,
            (false, _, _) => {}
            (true, true, '"') if chars.peek() == Some(&'"') => {
                chars.next();
                name.push('"');
            }
            (true, true, '"') => quoted = false,
            (true, false, '"') => quoted = true,
            (true, false, ',') => names.push(std::mem::take(&mut name).trim().to_owned()),
            (true, false, ')') => {
                names.push(name.trim().to_owned());
                return Some(names);
            }
            (true, _, c) => name.push(c),
        }
    }
    None
}

/// The column a `COLUMN_NOT_FOUND` names: Trino says `line 1:8: Column
/// 'nombre' cannot be resolved`; `None` for any other message. Only the
/// name between the quotes is kept.
#[must_use]
pub fn column_named(message: &str) -> Option<String> {
    let rest = message.split_once("Column '")?.1;
    let (name, after) = rest.split_once('\'')?;
    (after.starts_with(" cannot be resolved") && !name.is_empty() && name.len() <= 128)
        .then(|| name.to_owned())
}

/// Whether `sql` names `column` (quoted or not, in any case): a name taken
/// from Trino's message is logged only when the statement itself has it.
#[must_use]
pub(crate) fn names(sql: &str, column: &str) -> bool {
    let sql = sql.to_lowercase();
    let c = column.to_lowercase();
    sql.contains(&format!("\"{c}\""))
        || sql
            .split(|ch: char| !(ch.is_alphanumeric() || ch == '_'))
            .any(|w| w == c)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MESSAGE: &str = "Insert query has mismatched column types: Table: [varchar(20), integer, decimal(10, 2), date, varchar], Query: [varchar(20), varchar, decimal(10, 2), date, varchar(36)]";

    #[test]
    fn the_column_whose_type_changed_is_named_by_the_insert() {
        let m = Mismatch::parse(MESSAGE).unwrap();
        assert_eq!(m.table.len(), 5);
        let sql = "INSERT INTO \"lake\".\"b\".\"t\" (\"id\", \"perjuridica\", \"amount\", cut, \"_load\") SELECT 1";
        assert_eq!(
            m.columns(sql),
            [(
                "perjuridica".to_owned(),
                "varchar".to_owned(),
                "integer".to_owned()
            )]
        );
    }

    #[test]
    fn a_column_only_narrower_is_named_when_no_other_is() {
        let m =
            Mismatch::parse("Table: [varchar, integer], Query: [varchar(36), integer]").unwrap();
        assert_eq!(
            m.columns("INSERT INTO t (a, b) SELECT 1"),
            [(
                "a".to_owned(),
                "varchar(36)".to_owned(),
                "varchar".to_owned()
            )]
        );
    }

    #[test]
    fn a_column_not_found_is_named_only_as_the_statement_has_it() {
        let m = "line 1:8: Column 'nombre' cannot be resolved";
        assert_eq!(column_named(m).as_deref(), Some("nombre"));
        assert_eq!(column_named("Table 'x' does not exist"), None);
        let sql = "SELECT \"Id\", \"Nombre\" FROM src";
        assert!(names(sql, "nombre"));
        assert!(!names(sql, "secret"));
        assert!(names("SELECT nombre, id FROM t", "NOMBRE"));
        assert!(!names("SELECT nombres FROM t", "nombre"));
    }

    #[test]
    fn another_message_or_an_insert_without_its_columns_names_none() {
        assert!(Mismatch::parse("Table not found").is_none());
        let m = Mismatch::parse(MESSAGE).unwrap();
        assert!(m.columns("INSERT INTO t SELECT 1").is_empty());
        assert!(m.columns("SELECT 1").is_empty());
        assert!(m.columns("INSERT INTO t (a, b) SELECT 1").is_empty());
    }

    #[test]
    fn a_quoted_name_may_hold_a_comma_or_a_quote() {
        assert_eq!(
            insert_columns("insert into t (\"a,b\", \"c\"\"d\", e) select 1").unwrap(),
            ["a,b", "c\"d", "e"]
        );
    }
}

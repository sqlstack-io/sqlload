//! What a full `replace` leaves out of the table it builds when the model no longer has a column: the column, the skip indexes and projections that use it, and the keys it can't leave.

use crate::adapters::clickhouse::constants::{
    CLAUSE_BY, CLICKHOUSE_TRUE, PROJECTION_CLAUSES, SELECT_CLAUSE, UNREAD_CLAUSES,
};
use crate::adapters::clickhouse::models::{ClickHouseSql, ObjectFacts, TableObjects};
use crate::adapters::contract::types::SqlAdapter;
use crate::loader::models::TableLayout;
use crate::schema_plan::models::{ColumnChange, Removal, TableKey};

/// The query listing what a table's removed columns may be used by, one row per object, its kind first: each column (`column`, name, how ClickHouse computes it, that expression, then whether its sort, primary, partition and sampling keys use it), each skip index (`index`, name, expression), each projection (`projection`, name, query, its first sort or group column) and the table's keys (`table`, sort, primary, partition and sampling key).
pub(crate) fn table_objects_query(database: &str, table: &str) -> String {
    let (database, name) = (
        ClickHouseSql.render_loader_value_literal(database),
        ClickHouseSql.render_loader_value_literal(table),
    );
    let at = format!("database = {database} AND table = {name}");
    format!(
        "SELECT 'column', name, default_kind, default_expression, toString(is_in_sorting_key), toString(is_in_primary_key), toString(is_in_partition_key), toString(is_in_sampling_key) FROM system.columns WHERE {at} \
         UNION ALL SELECT 'index', name, expr, '', '', '', '', '' FROM system.data_skipping_indices WHERE {at} \
         UNION ALL SELECT 'projection', name, query, sorting_key[1], '', '', '', '' FROM system.projections WHERE {at} \
         UNION ALL SELECT 'table', sorting_key, primary_key, partition_key, sampling_key, '', '', '' FROM system.tables WHERE database = {database} AND name = {name}"
    )
}

/// The table's objects from the rows of [`table_objects_query`].
pub(crate) fn table_objects(rows: &[Vec<Option<String>>]) -> TableObjects {
    let mut objects = TableObjects::default();
    for row in rows {
        let text = |index: usize| row.get(index).cloned().flatten().unwrap_or_default();
        let flag = |index: usize| text(index) == CLICKHOUSE_TRUE;
        match text(0).as_str() {
            "column" => objects.columns.push(ObjectFacts {
                name: text(1),
                computed: text(2),
                expression: text(3),
                keys: [
                    (TableKey::Sort, flag(4)),
                    (TableKey::Primary, flag(5)),
                    (TableKey::Partition, flag(6)),
                ]
                .into_iter()
                .filter_map(|(key, used)| used.then_some(key))
                .collect(),
                sampled: flag(7),
            }),
            "index" => objects.indexes.push((text(1), text(2))),
            "projection" => objects.projections.push((text(1), text(2), text(3))),
            "table" => {
                objects.sort_key = text(1);
                objects.primary_key = text(2);
                objects.partition_key = text(3);
                objects.sampling_key = text(4);
            }
            _ => {}
        }
    }
    objects
}

/// The changes a full `replace` makes to leave `removed`, the columns the model no longer has, out of the table it builds from `objects`, laid out as the sink's `layout` asks; or why it can't, which stops the plan with the table as it was. A column ClickHouse computes itself (`DEFAULT`, `MATERIALIZED`, `ALIAS`) is kept. A key using a removed column takes the sink's own setting for it when that leaves the column out, a primary key equal to the sort key following the sort key; otherwise the plan stops naming the key, as does a computed column or sampling key using it. A skip index using it is dropped, as is a projection sorted or grouped first by it, or using it in an expression; a projection only listing it is built anew without it.
pub(crate) fn planned_removals(
    objects: &TableObjects,
    removed: &[String],
    layout: &TableLayout,
) -> Result<Vec<ColumnChange>, Vec<String>> {
    let removed: Vec<&ObjectFacts> = objects
        .columns
        .iter()
        .filter(|column| column.computed.is_empty() && removed.contains(&column.name))
        .collect();
    let names: Vec<&str> = removed.iter().map(|column| column.name.as_str()).collect();
    let used = |text: &str| names.iter().find(|name| uses(text, name)).copied();
    let mut problems: Vec<String> = Vec::new();
    for computed in objects
        .columns
        .iter()
        .filter(|column| !column.computed.is_empty())
    {
        if let Some(name) = used(&computed.expression) {
            problems.push(format!(
                "cannot drop column {name}: column {} is {} {}, which uses it; keep {name} in the model, or change {} yourself",
                computed.name, computed.computed, computed.expression, computed.name
            ));
        }
    }
    for column in removed.iter().filter(|column| column.sampled) {
        problems.push(format!(
            "cannot drop column {}: the sampling key ({}) uses it; keep {} in the model, or remove the sampling key yourself",
            column.name, objects.sampling_key, column.name
        ));
    }
    let mut changes: Vec<ColumnChange> = Vec::new();
    let mut new_sort: Option<String> = None;
    for key in [TableKey::Sort, TableKey::Partition, TableKey::Primary] {
        let Some(column) = removed.iter().find(|column| column.keys.contains(&key)) else {
            continue;
        };
        let from = key_text(objects.key_text(key));
        let follows = key == TableKey::Primary
            && objects.primary_key == objects.sort_key
            && layout.primary_key.is_none();
        let to = match follows {
            true => new_sort.clone(),
            false => sink_key(layout, key).filter(|to| used(to).is_none()),
        };
        match (to, follows) {
            (Some(to), _) => {
                if key == TableKey::Sort {
                    new_sort = Some(to.clone());
                }
                changes.push(ColumnChange::Rekey { key, from, to });
            }
            (None, true) => {}
            (None, false) => problems.push(format!(
                "cannot drop column {}: the {} {from} uses it; set {} on the sink without it",
                column.name,
                key.label(),
                key.setting()
            )),
        }
    }
    if !problems.is_empty() {
        return Err(problems);
    }
    for (name, expression) in &objects.indexes {
        if let Some(column) = used(expression) {
            changes.push(ColumnChange::Remove(Removal::Index {
                name: name.clone(),
                column: column.to_owned(),
            }));
        }
    }
    for (name, query, first) in &objects.projections {
        if let Some(removal) = projection_removal(name, (query, first), &names) {
            changes.push(ColumnChange::Remove(removal));
        }
    }
    changes.extend(
        names
            .iter()
            .map(|name| ColumnChange::Remove(Removal::Column((*name).to_owned()))),
    );
    Ok(changes)
}

/// The sink's own `key`, as the build table's clause takes it ([`key_text`]); `None` when it sets none.
fn sink_key(layout: &TableLayout, key: TableKey) -> Option<String> {
    let expressions: Vec<String> = match key {
        TableKey::Sort => layout.order_by.clone().unwrap_or_default(),
        TableKey::Primary => layout.primary_key.clone().unwrap_or_default(),
        TableKey::Partition => layout.partition_by.iter().cloned().collect(),
    };
    let written: Vec<&str> = expressions
        .iter()
        .map(|expression| expression.trim())
        .filter(|expression| !expression.is_empty())
        .collect();
    (!written.is_empty()).then(|| key_text(&written.join(", ")))
}

/// A key's expressions, `a, b` as `system.tables` writes them, as a clause and a plan line write them: one bare, as a table made by hand is (`k`), several in parentheses (`(note, id)`).
fn key_text(expressions: &str) -> String {
    let parts: Vec<&str> = top_level(expressions, ',').map(str::trim).collect();
    match parts.as_slice() {
        [one] => (*one).to_owned(),
        _ => format!("({})", parts.join(", ")),
    }
}

/// What a full `replace` does with projection `name`, of `query` and sorted or grouped first by `first`, when `removed` columns go: nothing when it uses none (as `SELECT *` lists none); dropped when it is sorted or grouped first by one, or uses one in an expression or a clause SQLLoad doesn't read; otherwise built anew with each removed column taken out of its lists.
fn projection_removal(
    name: &str,
    (query, first): (&str, &str),
    removed: &[&str],
) -> Option<Removal> {
    let column = removed.iter().find(|column| uses(query, column))?;
    let drop = |expression: bool| {
        Some(Removal::Projection {
            name: name.to_owned(),
            column: (*column).to_owned(),
            expression,
        })
    };
    if removed.iter().any(|column| uses(first, column)) {
        return drop(false);
    }
    let Some(clauses) = projection_clauses(query) else {
        return drop(true);
    };
    let mut rebuilt: Vec<String> = Vec::new();
    for (keyword, list) in clauses {
        let mut kept: Vec<&str> = Vec::new();
        for item in top_level(&list, ',') {
            let item = item.trim();
            match removed.iter().find(|column| uses(item, column)) {
                Some(column) if unquoted(item) == *column => {}
                Some(_) => return drop(true),
                None => kept.push(item),
            }
        }
        if kept.is_empty() && keyword == SELECT_CLAUSE {
            return drop(true);
        }
        if !kept.is_empty() {
            rebuilt.push(format!("{keyword} {}", kept.join(", ")));
        }
    }
    Some(Removal::RebuiltProjection {
        name: name.to_owned(),
        column: (*column).to_owned(),
        query: rebuilt.join(" "),
    })
}

/// A projection's `SELECT`, `GROUP BY` and `ORDER BY` lists, in order, as `system.projections` writes its query on one line; `None` for any other shape, such as one with a `WHERE` or `HAVING`, or an empty list.
fn projection_clauses(query: &str) -> Option<Vec<(&'static str, String)>> {
    let words: Vec<&str> = top_level(query.trim(), ' ').collect();
    let (first, rest) = words.split_first()?;
    (*first == SELECT_CLAUSE).then_some(())?;
    let mut clauses: Vec<(&'static str, Vec<&str>)> = vec![(SELECT_CLAUSE, Vec::new())];
    let mut index = 0;
    while let Some(word) = rest.get(index) {
        let starts = rest
            .get(index + 1)
            .filter(|next| **next == CLAUSE_BY)
            .and_then(|_| clause_named(word));
        match (starts, clauses.last_mut()) {
            (Some(clause), _) => {
                clauses.push((clause, Vec::new()));
                index += 2;
            }
            (None, Some((_, list))) => {
                list.push(word);
                index += 1;
            }
            (None, None) => return None,
        }
    }
    let known = clauses
        .iter()
        .all(|(_, list)| !list.is_empty() && !reads_more(list));
    known.then(|| {
        clauses
            .into_iter()
            .map(|(clause, list)| (clause, list.join(" ")))
            .collect()
    })
}

/// The projection clause a word followed by `BY` starts (`GROUP` for `GROUP BY`), when SQLLoad reads it.
fn clause_named(word: &str) -> Option<&'static str> {
    PROJECTION_CLAUSES
        .iter()
        .find(|(first, _)| *first == word)
        .map(|(_, clause)| *clause)
}

/// Whether `words`, one clause's list, hold a clause SQLLoad doesn't rewrite.
fn reads_more(words: &[&str]) -> bool {
    words.iter().any(|word| UNREAD_CLAUSES.contains(word))
}

/// `text` split at each `separator` outside parentheses and quotes.
fn top_level(text: &str, separator: char) -> impl Iterator<Item = &str> {
    let mut parts: Vec<&str> = Vec::new();
    let (mut depth, mut quote, mut start) = (0usize, None::<char>, 0usize);
    for (index, character) in text.char_indices() {
        match (quote, character) {
            (Some(open), _) if character == open => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"' | '`') => quote = Some(character),
            (None, '(' | '[') => depth += 1,
            (None, ')' | ']') => depth = depth.saturating_sub(1),
            (None, _) if character == separator && depth == 0 => {
                parts.push(&text[start..index]);
                start = index + character.len_utf8();
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts.into_iter().filter(|part| !part.trim().is_empty())
}

/// `item` without the backquotes or double quotes around a single identifier.
fn unquoted(item: &str) -> &str {
    ['`', '"']
        .iter()
        .find_map(|quote| {
            item.strip_prefix(*quote)
                .and_then(|rest| rest.strip_suffix(*quote))
        })
        .unwrap_or(item)
}

/// Whether `text`, an expression or query, names column `column`: as an identifier outside string literals, bare or quoted, but not as a function's name.
pub(crate) fn uses(text: &str, column: &str) -> bool {
    let characters: Vec<char> = text.chars().collect();
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        match character {
            '\'' => index = closing(&characters, index, '\''),
            '`' | '"' => {
                let end = closing(&characters, index, character);
                let name: String = characters[index + 1..end.saturating_sub(1).max(index + 1)]
                    .iter()
                    .collect();
                if name == column {
                    return true;
                }
                index = end;
            }
            _ if character.is_ascii_alphabetic() || character == '_' => {
                let start = index;
                while index < characters.len()
                    && (characters[index].is_ascii_alphanumeric() || characters[index] == '_')
                {
                    index += 1;
                }
                let name: String = characters[start..index].iter().collect();
                let called = characters[index..]
                    .iter()
                    .find(|next| !next.is_whitespace())
                    .is_some_and(|next| *next == '(');
                if name == column && !called {
                    return true;
                }
            }
            _ => index += 1,
        }
    }
    false
}

/// The index just after the quote closing the one `quote` opens at `start`, a doubled or backslashed quote inside it kept.
fn closing(characters: &[char], start: usize, quote: char) -> usize {
    let mut index = start + 1;
    while index < characters.len() {
        match characters[index] {
            '\\' => index += 2,
            found if found == quote => return index + 1,
            _ => index += 1,
        }
    }
    characters.len()
}

/// The statements leaving `removals` out of `target`, a table just copied from the live one: skip indexes and projections using a removed column dropped first, as ClickHouse refuses to drop a column they use, then the columns, then each rebuilt projection added anew.
pub(crate) fn removal_statements(target: &str, removals: &[&Removal]) -> Vec<String> {
    let identifier = |name: &str| ClickHouseSql.render_exact_identifier(name);
    let mut statements: Vec<String> = Vec::new();
    for removal in removals {
        match removal {
            Removal::Index { name, .. } => statements.push(format!(
                "ALTER TABLE {target} DROP INDEX {}",
                identifier(name)
            )),
            Removal::Projection { name, .. } | Removal::RebuiltProjection { name, .. } => {
                statements.push(format!(
                    "ALTER TABLE {target} DROP PROJECTION {}",
                    identifier(name)
                ));
            }
            Removal::Column(_) => {}
        }
    }
    for removal in removals {
        if let Removal::Column(column) = removal {
            statements.push(format!(
                "ALTER TABLE {target} DROP COLUMN {}",
                identifier(column)
            ));
        }
    }
    for removal in removals {
        if let Removal::RebuiltProjection { name, query, .. } = removal {
            statements.push(format!(
                "ALTER TABLE {target} ADD PROJECTION {} ({query})",
                identifier(name)
            ));
        }
    }
    statements
}

/// `definition`, a table's `SHOW CREATE TABLE`, with each key `changes` give the build table ([`ColumnChange::Rekey`]) the sink's own: its `ORDER BY`, `PARTITION BY` or `PRIMARY KEY` line replaced, everything else as it is.
pub(crate) fn rekeyed_definition(definition: &str, changes: &[ColumnChange]) -> String {
    let rekeys: Vec<(&'static str, &str)> = changes
        .iter()
        .filter_map(|change| match change {
            ColumnChange::Rekey { key, to, .. } => Some((key_clause(*key), to.as_str())),
            _ => None,
        })
        .collect();
    definition
        .lines()
        .map(|line| rekeyed_line(line, &rekeys))
        .collect::<Vec<String>>()
        .join("\n")
}

/// `line` of a `SHOW CREATE TABLE` with the expression of the first of `rekeys` (a clause and its new expression) it starts with; as it is when it starts with none.
fn rekeyed_line(line: &str, rekeys: &[(&'static str, &str)]) -> String {
    rekeys
        .iter()
        .find(|(clause, _)| line.starts_with(clause))
        .map_or_else(|| line.to_owned(), |(clause, to)| format!("{clause}{to}"))
}

/// The clause a `SHOW CREATE TABLE` writes `key` with, before its expression.
fn key_clause(key: TableKey) -> &'static str {
    match key {
        TableKey::Sort => "ORDER BY ",
        TableKey::Partition => "PARTITION BY ",
        TableKey::Primary => "PRIMARY KEY ",
    }
}

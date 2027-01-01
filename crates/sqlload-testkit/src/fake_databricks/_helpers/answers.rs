//! Answers a test placed: a query's `DESCRIBE QUERY` columns and its Arrow result behind links, and statements held running until cancelled.

use arrow_array::RecordBatch;
use serde_json::{Value, json};

use crate::fake_databricks::_helpers::results::{RESULTS, failed, succeeded};
use crate::fake_databricks::constants::DESCRIBE_QUERY;
use crate::fake_databricks::models::FakeState;

const STATEMENTS: &str = "/api/2.0/sql/statements";

impl FakeState {
    /// The answer placed for `statement`, or for the query a `DESCRIBE QUERY` names; `None` when the test placed none. A placed query answers only as Arrow behind links (`links`), as Databricks sends Arrow no other way.
    pub(crate) fn placed_answer(&mut self, statement: &str, links: bool) -> Option<Value> {
        if let Some(query) = statement.strip_prefix(DESCRIBE_QUERY) {
            let answer = self.answers.get(query.trim())?;
            let rows: Vec<Vec<Value>> = answer
                .described
                .iter()
                .map(|(name, type_text)| vec![json!(name), json!(type_text), Value::Null])
                .collect();
            let described = succeeded(&["col_name", "data_type", "comment"], rows);
            return Some(self.deliver(described));
        }
        let answer = self.answers.get(statement)?.clone();
        if !links {
            return Some(failed("ARROW_STREAM results come only with EXTERNAL_LINKS"));
        }
        self.statement_ids += 1;
        let id = format!("stmt-{}", self.statement_ids);
        if self.held_statements.contains(statement) {
            let running = json!({ "statement_id": id, "status": { "state": "RUNNING" } });
            self.running.insert(id, (usize::MAX, running.clone()));
            return Some(running);
        }
        let linked = match self.linked(&id, &answer.described, &answer.batches) {
            Ok(linked) => linked,
            Err(message) => return Some(failed(&message)),
        };
        Some(self.held(id, linked))
    }

    /// Answer a query connection's catalog listing from the fake's tables, or `None` when `statement` is not one: the schemas in `information_schema.schemata`, a schema's tables and their `table_type` in `information_schema.tables`, or one table's type. Every table is `MANAGED`.
    pub(crate) fn catalog_answer(&mut self, statement: &str) -> Option<Value> {
        let keys: Vec<(String, String)> = self
            .tables
            .keys()
            .filter_map(|key| key.split_once('.'))
            .map(|(schema, table)| (schema.to_owned(), table.to_owned()))
            .collect();
        let answer = if statement.contains("information_schema.schemata") {
            let mut schemas: Vec<String> = keys.into_iter().map(|(schema, _)| schema).collect();
            schemas.dedup();
            let rows: Vec<Vec<Value>> = schemas
                .into_iter()
                .map(|schema| vec![json!(schema)])
                .collect();
            succeeded(&["schema_name"], rows)
        } else if statement.starts_with("SELECT table_name, table_type FROM ")
            && statement.contains("information_schema.tables")
        {
            let schema = quoted_after(statement, "table_schema = ")?;
            let rows: Vec<Vec<Value>> = keys
                .into_iter()
                .filter(|(found, _)| *found == schema)
                .map(|(_, table)| vec![json!(table), json!("MANAGED")])
                .collect();
            succeeded(&["table_name", "table_type"], rows)
        } else if statement.starts_with("SELECT table_type FROM ")
            && statement.contains("information_schema.tables")
        {
            let schema = quoted_after(statement, "table_schema = ")?;
            let table = quoted_after(statement, "table_name = ")?;
            let rows: Vec<Vec<Value>> = keys
                .into_iter()
                .filter(|found| *found == (schema.clone(), table.clone()))
                .map(|_| vec![json!("MANAGED")])
                .collect();
            succeeded(&["table_type"], rows)
        } else {
            return None;
        };
        Some(self.deliver(answer))
    }

    /// Statement `id` cancelled: recorded, and a statement still running ends `CANCELED` at its next poll.
    pub(crate) fn cancel(&mut self, id: &str) {
        self.cancelled.push(id.to_owned());
        if let Some(entry) = self.running.get_mut(id) {
            *entry = (
                1,
                json!({ "statement_id": id, "status": { "state": "CANCELED" } }),
            );
        }
    }

    /// Statement `id`'s answer: one Arrow stream file per batch, each behind a link, and a manifest naming `described`.
    fn linked(
        &mut self,
        id: &str,
        described: &[(String, String)],
        batches: &[RecordBatch],
    ) -> Result<Value, String> {
        let count = batches.len();
        let mut first: Option<Value> = None;
        for (index, batch) in batches.iter().enumerate() {
            let path = format!("{RESULTS}{id}/{index}");
            self.result_files.insert(path.clone(), stream_file(batch)?);
            let mut link = json!({
                "chunk_index": index,
                "row_count": batch.num_rows(),
                "external_link": format!("{}{path}", self.base_url),
                "expiration": "2099-01-01T00:00:00.000Z",
            });
            if index + 1 < count {
                link["next_chunk_index"] = json!(index + 1);
                link["next_chunk_internal_link"] =
                    json!(format!("{STATEMENTS}/{id}/result/chunks/{}", index + 1));
            }
            let chunk = json!({ "external_links": [link] });
            self.chunks.insert((id.to_owned(), index), chunk.clone());
            first.get_or_insert(chunk);
        }
        let columns: Vec<Value> = described
            .iter()
            .map(|(name, type_text)| json!({ "name": name, "type_text": type_text }))
            .collect();
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        Ok(json!({
            "statement_id": id,
            "status": { "state": "SUCCEEDED" },
            "manifest": {
                "format": "ARROW_STREAM",
                "schema": { "columns": columns },
                "total_chunk_count": count,
                "total_row_count": rows,
                "truncated": false,
            },
            "result": first.unwrap_or_else(|| json!({})),
        }))
    }
}

/// `batch` as one Arrow IPC stream file.
fn stream_file(batch: &RecordBatch) -> Result<Vec<u8>, String> {
    let mut body: Vec<u8> = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut body, &batch.schema())
        .map_err(|error| error.to_string())?;
    writer.write(batch).map_err(|error| error.to_string())?;
    writer.finish().map_err(|error| error.to_string())?;
    drop(writer);
    Ok(body)
}

/// The string literal right after `marker` in `statement`, its backslash escapes read.
fn quoted_after(statement: &str, marker: &str) -> Option<String> {
    let rest = statement.split_once(marker)?.1.strip_prefix('\'')?;
    let mut text = String::new();
    let mut characters = rest.chars();
    while let Some(character) = characters.next() {
        match character {
            '\\' => text.extend(characters.next()),
            '\'' => return Some(text),
            other => text.push(other),
        }
    }
    None
}

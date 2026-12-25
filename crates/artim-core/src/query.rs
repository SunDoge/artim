use crate::{Artifact, BinarySnafu, FileRecord, OpenSnafu, ReadOnlySnafu, Repository, Result};
use rusqlite::{
    Connection, OpenFlags,
    fallible_iterator::FallibleIterator,
    hooks::{AuthAction, AuthContext, Authorization},
    types::ValueRef,
};
use serde::Serialize;
use serde_json::Value;
use snafu::{OptionExt, ResultExt, ensure};
use std::collections::BTreeMap;

#[derive(Debug, Serialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl Repository {
    /// Run a single read-only query on a separate connection.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        self.query_params(sql, [])
    }

    /// Bind SQLite parameters without interpolating values into SQL.
    pub fn query_params(&self, sql: &str, params: impl rusqlite::Params) -> Result<QueryResult> {
        self.read_only(sql, |stmt| {
            let columns = stmt.column_names().map(str::to_owned).collect::<Vec<_>>();
            let mut cursor = stmt.query(params)?;
            let mut rows = Vec::new();
            while let Some(row) = cursor.next()? {
                let mut values = Vec::with_capacity(columns.len());
                for i in 0..columns.len() {
                    values.push(match row.get_ref(i)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(n) => n.into(),
                        ValueRef::Real(n) => n.into(),
                        ValueRef::Text(_) => row.get::<_, String>(i)?.into(),
                        ValueRef::Blob(_) => return BinarySnafu.fail(),
                    });
                }
                rows.push(values);
            }
            Ok(QueryResult { columns, rows })
        })
    }

    /// Return full file records from a SELECT projecting all file_index columns.
    pub fn query_files(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<FileRecord>> {
        self.read_only(sql, |stmt| {
            let rows = stmt.query_map(params, FileRecord::decode)?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Return full artifacts from a SELECT projecting all artifact_index columns.
    pub fn query_artifacts(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
    ) -> Result<Vec<Artifact>> {
        self.read_only(sql, |stmt| {
            let rows = stmt.query_map(params, Artifact::decode)?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    fn read_only<T>(
        &self,
        sql: &str,
        execute: impl FnOnce(&mut rusqlite::Statement<'_>) -> Result<T>,
    ) -> Result<T> {
        let path = self.root.join("index.sqlite");
        let mut db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .context(OpenSnafu { path })?;
        db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;")?;
        db.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Select | AuthAction::Recursive | AuthAction::Read { .. } => {
                Authorization::Allow
            }
            AuthAction::Function { function_name }
                if !function_name.eq_ignore_ascii_case("load_extension") =>
            {
                Authorization::Allow
            }
            _ => Authorization::Deny,
        }))?;
        let mut batch = rusqlite::Batch::new(&db, sql);
        let mut stmt = batch.next()?.context(ReadOnlySnafu)?;
        ensure!(
            stmt.readonly()
                && stmt.column_count() > 0
                && stmt.is_explain() == 0
                && batch.next()?.is_none(),
            ReadOnlySnafu
        );
        execute(&mut stmt)
    }
}

#[derive(Debug, Serialize)]
pub struct DatabaseSchema {
    pub version: i64,
    pub tables: BTreeMap<String, TableSchema>,
}

#[derive(Debug, Serialize)]
pub struct TableSchema {
    pub kind: String,
    pub columns: BTreeMap<String, Column>,
}

#[derive(Debug, Serialize)]
pub struct Column {
    pub declared_type: String,
    pub primary_key: bool,
    pub not_null: bool,
}

impl Repository {
    /// Describe local SQLite tables and views without sampling file metadata.
    pub fn schema(&self) -> Result<DatabaseSchema> {
        let version = self
            .db
            .pragma_query_value(None, "user_version", |row| row.get(0))?;
        let mut statement = self.db.prepare(
            "SELECT s.name, s.type, c.name, c.type, c.pk, c.[notnull]
             FROM sqlite_schema AS s JOIN pragma_table_info(s.name) AS c
             WHERE s.type IN ('table','view') AND s.name NOT GLOB 'sqlite_*'",
        )?;
        let mut tables = BTreeMap::new();
        let mut cursor = statement.query([])?;
        while let Some(row) = cursor.next()? {
            let table = tables.entry(row.get(0)?).or_insert(TableSchema {
                kind: row.get(1)?,
                columns: BTreeMap::new(),
            });
            table.columns.insert(
                row.get(2)?,
                Column {
                    declared_type: row.get(3)?,
                    primary_key: row.get(4)?,
                    not_null: row.get(5)?,
                },
            );
        }
        Ok(DatabaseSchema { version, tables })
    }
}

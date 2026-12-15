use crate::{BinarySnafu, OpenSnafu, ReadOnlySnafu, Repository, Result};
use rusqlite::{
    Connection, OpenFlags,
    fallible_iterator::FallibleIterator,
    hooks::{AuthAction, AuthContext, Authorization},
    types::ValueRef,
};
use serde::Serialize;
use serde_json::Value;
use snafu::{OptionExt, ResultExt, ensure};

#[derive(Debug, Serialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl Repository {
    /// Run a single read-only query on a separate connection.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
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
        let columns = stmt.column_names().map(str::to_owned).collect::<Vec<_>>();
        let mut cursor = stmt.query([])?;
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
    }
}

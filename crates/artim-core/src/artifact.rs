use super::{
    FileRecord, InvalidArtifactSnafu, MetadataSnafu, MissingArtifactSnafu, MissingSnafu,
    Repository, Result, records,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use snafu::{OptionExt, ResultExt, ensure};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Member {
    pub role: String,
    pub file_id: String,
}
impl Member {
    pub fn new(role: impl Into<String>, file_id: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            file_id: file_id.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Artifact {
    pub id: String,
    pub metadata: Value,
    pub files: Vec<Member>,
    pub created_at: String,
    pub updated_at: String,
}

impl Artifact {
    pub(crate) fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let col = row.as_ref().column_index("files")?;
        let files = serde_json::from_str(&row.get::<_, String>(col)?).map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(col, rusqlite::types::Type::Text, Box::new(e))
        })?;
        Ok(Self {
            id: row.get("id")?,
            metadata: row.get("metadata")?,
            files,
            created_at: row.get("created_at")?,
            updated_at: row.get("updated_at")?,
        })
    }

    pub fn validate(&self) -> Result<()> {
        let id = &self.id;
        ensure!(
            id.strip_prefix("art_")
                .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok())
                && self.metadata.is_object()
                && self.created_at.parse::<jiff::Timestamp>().is_ok()
                && self.updated_at.parse::<jiff::Timestamp>().is_ok(),
            InvalidArtifactSnafu {
                id,
                reason: "invalid ID, metadata or timestamp"
            }
        );
        ensure!(
            !self.files.is_empty(),
            InvalidArtifactSnafu {
                id,
                reason: "at least one member is required"
            }
        );
        ensure!(
            self.files.windows(2).all(|p| p[0] < p[1]),
            InvalidArtifactSnafu {
                id,
                reason: "duplicate or unordered members"
            }
        );
        for m in &self.files {
            ensure!(
                !m.role.is_empty()
                    && m.role.trim() == m.role
                    && !m.role.chars().any(char::is_control),
                InvalidArtifactSnafu {
                    id,
                    reason: "invalid role"
                }
            );
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
pub struct Inventory {
    pub files: Vec<FileRecord>,
    pub artifacts: Vec<Artifact>,
}
impl Inventory {
    pub fn validate(&self) -> Result<()> {
        if self.artifacts.is_empty() {
            return Ok(());
        }
        let ids: HashSet<_> = self.files.iter().map(|f| &f.id).collect();
        for artifact in &self.artifacts {
            artifact.validate()?;
            for member in &artifact.files {
                ensure!(
                    ids.contains(&member.file_id),
                    MissingSnafu {
                        id: &member.file_id
                    }
                );
            }
        }
        Ok(())
    }
}

fn get(db: &Connection, id: &str) -> Result<Artifact> {
    db.query_row(
        "SELECT * FROM artifact_index WHERE id=?",
        [id],
        Artifact::decode,
    )
    .optional()?
    .context(MissingArtifactSnafu { id })
}
fn list(db: &Connection) -> Result<Vec<Artifact>> {
    let mut stmt = db.prepare("SELECT * FROM artifact_index ORDER BY created_at,id")?;
    Ok(stmt
        .query_map([], Artifact::decode)?
        .collect::<rusqlite::Result<_>>()?)
}
pub(super) fn inventory(db: &Connection) -> Result<Inventory> {
    Ok(Inventory {
        files: records(db)?,
        artifacts: list(db)?,
    })
}

fn save(db: &Connection, item: &Artifact) -> Result<()> {
    item.validate()?;
    db.execute("INSERT INTO artifacts(id,metadata,created_at,updated_at) VALUES(?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET metadata=excluded.metadata,created_at=excluded.created_at,updated_at=excluded.updated_at",
        params![item.id,item.metadata,item.created_at,item.updated_at])?;
    db.execute("DELETE FROM artifact_files WHERE artifact_id=?", [&item.id])?;
    let mut insert = db.prepare(
        "INSERT INTO artifact_files(artifact_id,role,file_id)
        SELECT ?,?,id FROM files WHERE id=?",
    )?;
    for member in &item.files {
        ensure!(
            insert.execute(params![item.id, member.role, member.file_id])? == 1,
            MissingSnafu {
                id: &member.file_id
            }
        );
    }
    Ok(())
}

pub(super) fn restore(db: &Connection, before: &[Artifact], after: &[Artifact]) -> Result<()> {
    let mut old: HashMap<_, _> = before.iter().map(|a| (&a.id, a)).collect();
    for item in after {
        if old.remove(&item.id) != Some(item) {
            save(db, item)?;
        }
    }
    for id in old.keys() {
        db.execute("DELETE FROM artifacts WHERE id=?", [id])?;
    }
    Ok(())
}

impl Repository {
    pub fn inventory(&self) -> Result<Inventory> {
        let tx = self.db.unchecked_transaction()?;
        let data = inventory(&tx)?;
        tx.commit()?;
        Ok(data)
    }
    pub fn artifact(&self, id: &str) -> Result<Artifact> {
        get(&self.db, id)
    }
    pub fn artifacts(&self) -> Result<Vec<Artifact>> {
        list(&self.db)
    }

    pub fn create_artifact(
        &mut self,
        metadata: impl Serialize,
        files: impl IntoIterator<Item = Member>,
    ) -> Result<Artifact> {
        let now = jiff::Timestamp::now().to_string();
        let mut item = Artifact {
            id: format!("art_{}", uuid::Uuid::new_v4()),
            metadata: serde_json::to_value(metadata).context(MetadataSnafu)?,
            files: files.into_iter().collect(),
            created_at: now.clone(),
            updated_at: now,
        };
        item.files.sort();
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        save(&tx, &item)?;
        tx.commit()?;
        Ok(item)
    }

    /// Merge metadata and optionally replace the entire membership atomically.
    pub fn update_artifact(
        &mut self,
        id: &str,
        patch: impl Serialize,
        files: Option<Vec<Member>>,
    ) -> Result<Artifact> {
        let patch = serde_json::to_value(patch).context(MetadataSnafu)?;
        ensure!(
            patch.is_object(),
            InvalidArtifactSnafu {
                id,
                reason: "expected a metadata object"
            }
        );
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut item = get(&tx, id)?;
        let metadata = tx.query_row(
            "SELECT json_patch(?,?)",
            params![item.metadata, patch],
            |r| r.get::<_, Value>(0),
        )?;
        let mut files = files.unwrap_or_else(|| item.files.clone());
        files.sort();
        if metadata != item.metadata || files != item.files {
            item.metadata = metadata;
            item.files = files;
            item.updated_at = jiff::Timestamp::now().to_string();
            save(&tx, &item)?;
        }
        tx.commit()?;
        Ok(item)
    }
    pub fn remove_artifact(&mut self, id: &str) -> Result<Artifact> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let item = get(&tx, id)?;
        tx.execute("DELETE FROM artifacts WHERE id=?", [id])?;
        tx.commit()?;
        Ok(item)
    }
}

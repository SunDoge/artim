//! Observed JSONL fields. No executable SQL or user-defined migrations.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use snafu::{ResultExt, Snafu};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Snafu)]
#[snafu(display("invalid JSON object in {segment} at row {row}: {source}"))]
pub struct Error {
    segment: String,
    row: usize,
    source: serde_json::Error,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    Boolean,
    Integer,
    Number,
    String,
    Array,
    Object,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Fields {
    pub rows: u64,
    pub columns: BTreeMap<String, BTreeSet<ColumnType>>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub optional: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub nullable: BTreeSet<String>,
}

#[derive(Clone, Default)]
struct Observations {
    fields: Fields,
    counts: BTreeMap<String, u64>,
}

impl Observations {
    fn observe(&mut self, fields: &Map<String, Value>) {
        for (name, value) in fields {
            *self.counts.entry(name.clone()).or_default() += 1;
            let types = self.fields.columns.entry(name.clone()).or_default();
            types.insert(match value {
                Value::Null => {
                    self.fields.nullable.insert(name.clone());
                    continue;
                }
                Value::Bool(_) => ColumnType::Boolean,
                Value::Number(n) if n.is_i64() || n.is_u64() => ColumnType::Integer,
                Value::Number(_) => ColumnType::Number,
                Value::String(_) => ColumnType::String,
                Value::Array(_) => ColumnType::Array,
                Value::Object(_) => ColumnType::Object,
            });
        }
        self.fields.rows += 1;
    }

    fn finish(mut self) -> Fields {
        self.fields.optional = self
            .counts
            .into_iter()
            .filter_map(|(name, count)| (count < self.fields.rows).then_some(name))
            .collect();
        self.fields
    }
}

impl Fields {
    pub fn merge(&mut self, other: &Self) {
        if other.rows == 0 {
            return;
        }
        if self.rows > 0 {
            for name in self.columns.keys().chain(other.columns.keys()) {
                if !self.columns.contains_key(name) || !other.columns.contains_key(name) {
                    self.optional.insert(name.clone());
                }
            }
        }
        for (name, types) in &other.columns {
            self.columns.entry(name.clone()).or_default().extend(types);
        }
        self.optional.extend(other.optional.iter().cloned());
        self.nullable.extend(other.nullable.iter().cloned());
        self.rows = self.rows.saturating_add(other.rows);
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentSchema {
    #[serde(flatten)]
    pub all: Fields,
    // Omit the duplicate summary for model-only segments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Fields>,
}

impl SegmentSchema {
    pub fn infer(segment: &str, bytes: &[u8]) -> Result<Self, Error> {
        let mut all = Observations::default();
        let mut models = None;
        for (i, line) in bytes.split(|b| *b == b'\n').enumerate() {
            if line.is_empty() {
                continue;
            }
            let doc: Map<String, Value> = serde_json::from_slice(line).context(Snafu {
                segment,
                row: i + 1,
            })?;
            if doc
                .get("kind")
                .is_some_and(|v| v.as_str() != Some(crate::Artifact::MODEL_KIND))
            {
                models.get_or_insert_with(|| all.clone());
            } else if let Some(models) = &mut models {
                models.observe(&doc);
            }
            all.observe(&doc);
        }
        Ok(Self {
            all: all.finish(),
            models: models.map(Observations::finish),
        })
    }

    pub fn model_fields(&self) -> &Fields {
        self.models.as_ref().unwrap_or(&self.all)
    }
}

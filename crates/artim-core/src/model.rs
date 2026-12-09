use crate::Digest;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Artifact {
    /// User-defined artifact type. Existing manifests default to model.
    #[serde(default = "model_kind", skip_serializing_if = "is_model_kind")]
    pub kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub version: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub precision: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub framework: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub release_notes: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub variant: String,
    #[serde(skip_serializing_if = "is_zero")]
    pub input_width: u32,
    #[serde(skip_serializing_if = "is_zero")]
    pub input_height: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<ArtifactSource>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<ArtifactFile>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub licenses: Vec<LicenseDocument>,
    #[serde(flatten)]
    pub metadata: Map<String, Value>,
}

impl Default for Artifact {
    fn default() -> Self {
        Self {
            kind: model_kind(),
            name: String::new(),
            version: String::new(),
            precision: String::new(),
            framework: String::new(),
            description: String::new(),
            release_notes: String::new(),
            variant: String::new(),
            input_width: 0,
            input_height: 0,
            source: None,
            files: Vec::new(),
            licenses: Vec::new(),
            metadata: Map::new(),
        }
    }
}

impl Artifact {
    pub const MODEL_KIND: &str = "model";
    pub const GROUP_KIND: &str = "group";
}

fn model_kind() -> String {
    Artifact::MODEL_KIND.to_owned()
}

fn is_model_kind(kind: &String) -> bool {
    kind == Artifact::MODEL_KIND
}

pub type Model = Artifact;
pub type ModelRecord = ArtifactRecord;

fn is_zero(value: &u32) -> bool {
    *value == 0
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRecord {
    pub id: String,
    #[serde(alias = "model")]
    pub artifact: Artifact,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// The first Artim publication time, assigned by the registry writer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<jiff::Timestamp>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ArtifactFile {
    pub path: String,
    pub blob: BlobRef,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub role: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    #[serde(skip_serializing_if = "is_false")]
    pub executable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<ArtifactSource>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub licenses: Vec<LicenseDocument>,
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BlobRef {
    pub digests: Vec<Digest>,
    pub size: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub media_type: String,
    pub uris: Vec<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArtifactSource {
    pub repository_uri: String,
    pub revision: String,
    pub path: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LicenseDocument {
    pub name: String,
    pub spdx_expression: String,
    pub source_uri: String,
    #[serde(with = "license_bytes")]
    pub content: Vec<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<Digest>,
}

mod license_bytes {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(deserializer)?)
            .map_err(serde::de::Error::custom)
    }
}

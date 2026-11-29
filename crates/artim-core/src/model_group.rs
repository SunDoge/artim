use serde::{Deserialize, Serialize};
use snafu::Snafu;
use std::collections::HashSet;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelGroup {
    pub mode: String,
    pub runtime: GroupRuntime,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub recommended: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
    pub members: Vec<GroupMember>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupRuntime {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupMember {
    pub name: String,
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// A path relative to the member directory. Omit to load the directory itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,
}

impl GroupMember {
    pub fn includes_entrypoint<'a>(&self, mut files: impl Iterator<Item = &'a str>) -> bool {
        self.entrypoint.as_deref().is_none_or(|entrypoint| {
            files.any(|file| {
                file == entrypoint
                    || file
                        .strip_prefix(entrypoint)
                        .is_some_and(|rest| rest.starts_with('/'))
            })
        })
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("invalid model group {id:?}: {reason}"))]
    Invalid { id: String, reason: &'static str },
}

impl ModelGroup {
    pub fn validate(&self, id: &str) -> Result<(), Error> {
        if id.trim().is_empty() {
            return InvalidSnafu {
                id,
                reason: "group ID is empty",
            }
            .fail();
        }
        if self.mode.trim().is_empty() || self.runtime.name.trim().is_empty() {
            return InvalidSnafu {
                id,
                reason: "mode and runtime name are required",
            }
            .fail();
        }
        if self.members.is_empty() {
            return InvalidSnafu {
                id,
                reason: "at least one member is required",
            }
            .fail();
        }
        let mut names = HashSet::new();
        for member in &self.members {
            if !valid_member_name(&member.name) || !names.insert(member.name.as_str()) {
                return InvalidSnafu {
                    id,
                    reason: "member names must be unique, portable lowercase directory names",
                }
                .fail();
            }
            if member.model_id.trim().is_empty() {
                return InvalidSnafu {
                    id,
                    reason: "member model IDs must be nonempty",
                }
                .fail();
            }
        }
        Ok(())
    }
}

fn valid_member_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
        && !matches!(name, "con" | "prn" | "aux" | "nul")
        && !matches!(
            name.as_bytes(),
            [b'c', b'o', b'm', b'0'..=b'9'] | [b'l', b'p', b't', b'0'..=b'9']
        )
}

use serde::{Deserialize, Serialize};
use snafu::{Snafu, ensure};
use std::collections::{BTreeMap, HashSet};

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
    /// Additional disk space required by the runtime to prepare the installation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparation_bytes: Option<u64>,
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
    #[serde(alias = "artifact_id")]
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// A path relative to the member directory. Omit to load the directory itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entrypoint: Option<String>,
    /// Source paths within this model mapped to paths relative to the group root.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub install_paths: BTreeMap<String, String>,
}

impl GroupMember {
    pub fn installed_path(&self, source: &str) -> String {
        self.install_paths
            .get(source)
            .cloned()
            .unwrap_or_else(|| format!("{}/{source}", self.name))
    }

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
    #[snafu(display("invalid installation layout for group {id:?} at {path:?}: {reason}"))]
    Layout {
        id: String,
        path: String,
        reason: &'static str,
    },
}

impl ModelGroup {
    pub fn validate(&self, id: &str) -> Result<(), Error> {
        ensure!(
            !id.trim().is_empty(),
            InvalidSnafu {
                id,
                reason: "group ID is empty",
            }
        );
        ensure!(
            !self.mode.trim().is_empty() && !self.runtime.name.trim().is_empty(),
            InvalidSnafu {
                id,
                reason: "mode and runtime name are required",
            }
        );
        ensure!(
            !self.members.is_empty(),
            InvalidSnafu {
                id,
                reason: "at least one member is required",
            }
        );
        let mut names = HashSet::new();
        for member in &self.members {
            ensure!(
                valid_member_name(&member.name) && names.insert(member.name.as_str()),
                InvalidSnafu {
                    id,
                    reason: "member names must be unique, portable lowercase directory names",
                }
            );
            ensure!(
                !member.model_id.trim().is_empty(),
                InvalidSnafu {
                    id,
                    reason: "member model IDs must be nonempty",
                }
            );
            for (source, target) in &member.install_paths {
                for path in [source, target] {
                    ensure!(
                        valid_install_path(path),
                        LayoutSnafu {
                            id,
                            path,
                            reason: "expected a portable relative artifact path"
                        }
                    );
                }
            }
        }
        Ok(())
    }

    /// Validate all effective destinations together, including the default paths.
    pub fn validate_layout<'a>(
        &self,
        id: &str,
        mut files_for_model: impl FnMut(&str) -> Vec<&'a str>,
    ) -> Result<(), Error> {
        let mut paths = HashSet::new();
        let mut directories = HashSet::new();
        for member in &self.members {
            let files = files_for_model(&member.model_id);
            for source in member.install_paths.keys() {
                ensure!(
                    files.contains(&source.as_str()),
                    LayoutSnafu {
                        id,
                        path: source,
                        reason: "mapping source is absent from the model"
                    }
                );
            }
            for file in files {
                let path = member.installed_path(file);
                let portable = path.to_ascii_lowercase();
                ensure!(
                    !directories.contains(&portable) && paths.insert(portable.clone()),
                    LayoutSnafu {
                        id,
                        path: &path,
                        reason: "destination collides with another file or directory"
                    }
                );
                for (index, _) in portable.match_indices('/') {
                    let directory = &portable[..index];
                    ensure!(
                        !paths.contains(directory),
                        LayoutSnafu {
                            id,
                            path: &path,
                            reason: "destination is below another installed file"
                        }
                    );
                    directories.insert(directory.to_owned());
                }
            }
        }
        Ok(())
    }
}

fn valid_install_path(path: &str) -> bool {
    !path.contains('\\')
        && !path.chars().any(char::is_control)
        && !path
            .split('/')
            .next()
            .is_some_and(|part| part.eq_ignore_ascii_case(".artim"))
        && path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && !part.contains(':')
                && !part.ends_with(['.', ' '])
                && !part.to_ascii_lowercase().ends_with(".artim-part")
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_sources_and_overlapping_destinations() {
        let mut group: ModelGroup = serde_json::from_str(
            r#"{
                "mode":"text",
                "runtime":{"name":"test"},
                "members":[
                    {"name":"model","model_id":"model:a","install_paths":{"weights.gguf":"Vision"}},
                    {"name":"vision","model_id":"model:b"}
                ]
            }"#,
        )
        .unwrap();
        group.validate("group:test").unwrap();
        let files = |_: &str| vec!["weights.gguf"];
        assert!(matches!(
            group.validate_layout("group:test", files),
            Err(Error::Layout { .. })
        ));
        group.members[0].install_paths = [("missing.gguf".into(), "other.gguf".into())].into();
        assert!(matches!(
            group.validate_layout("group:test", files),
            Err(Error::Layout { .. })
        ));
    }
}

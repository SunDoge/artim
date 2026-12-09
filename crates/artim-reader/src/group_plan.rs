use crate::{GroupRuntime, ModelFile, ModelGroup, PreparedModel, SnapshotReader, prepare_model};
use serde::Serialize;
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("registry query failed"))]
    Registry { source: artim_core::registry::Error },
    #[snafu(display("could not prepare model {model_id:?} in group {group_id:?}: {source}"))]
    PrepareModel {
        #[snafu(source(from(crate::Error, Box::new)))]
        source: Box<crate::Error>,
        group_id: String,
        model_id: String,
    },
    #[snafu(display("model group {id:?} was not found in this snapshot"))]
    GroupNotFound { id: String },
    #[snafu(display("model group {group_id:?} references missing model {model_id:?}"))]
    GroupMember { group_id: String, model_id: String },
    #[snafu(display(
        "component {component:?} in group {group_id:?} declares entrypoint {path:?} outside its listed files"
    ))]
    GroupEntrypoint {
        group_id: String,
        component: String,
        path: String,
    },
    #[snafu(display("invalid layout for group {id:?}: {source}"))]
    Layout {
        id: String,
        source: artim_core::model_group::Error,
    },
    #[snafu(display("file sizes overflow for group {id:?}"))]
    SizeOverflow { id: String },
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ListedGroup {
    pub group_id: String,
    pub snapshot_id: String,
    #[serde(flatten)]
    pub manifest: ModelGroup,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct GroupPlan {
    pub group_id: String,
    pub snapshot_id: String,
    pub mode: String,
    pub runtime: GroupRuntime,
    pub quantization: Option<String>,
    pub description: Option<String>,
    pub recommended: bool,
    pub features: Vec<String>,
    /// Sum of installed file sizes before accounting for shared cache hits.
    pub total_bytes: u64,
    /// Bytes for distinct blobs with an empty cache.
    pub download_bytes: u64,
    /// Estimated network bytes after accounting for files present in the local cache.
    pub estimated_download_bytes: Option<u64>,
    pub preparation_bytes: Option<u64>,
    pub components: Vec<PlannedComponent>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PlannedComponent {
    pub name: String,
    pub model_id: String,
    pub description: Option<String>,
    /// A file or directory path relative to the group installation root.
    pub entrypoint: String,
    /// File paths are relative to the group installation root.
    pub files: Vec<ModelFile>,
}

pub(crate) async fn read_group(reader: &SnapshotReader, group_id: &str) -> Result<ModelGroup> {
    let record = reader
        .groups()
        .await
        .context(RegistrySnafu)?
        .iter()
        .find(|record| record.id == group_id)
        .context(GroupNotFoundSnafu { id: group_id })?;
    Ok(record.manifest.clone())
}

pub async fn list_model_groups(reader: &SnapshotReader) -> Result<Vec<ListedGroup>> {
    Ok(reader
        .groups()
        .await
        .context(RegistrySnafu)?
        .iter()
        .map(|record| ListedGroup {
            group_id: record.id.clone(),
            snapshot_id: reader.snapshot().snapshot_id.clone(),
            manifest: record.manifest.clone(),
        })
        .collect())
}

pub async fn group_plan(reader: &SnapshotReader, group_id: &str) -> Result<GroupPlan> {
    let (plan, _, _) = resolve_group(reader, group_id).await?;
    Ok(plan)
}

/// Estimate download bytes from cache metadata without opening any artifact.
pub async fn group_plan_with_cache(
    reader: &SnapshotReader,
    group_id: &str,
    cache_dir: &Path,
) -> Result<GroupPlan> {
    let plan = group_plan(reader, group_id).await?;
    Ok(estimate_download(plan, &crate::blob_cache::BlobCache::new(cache_dir)).await)
}

pub(crate) async fn estimate_download(
    mut plan: GroupPlan,
    cache: &crate::blob_cache::BlobCache,
) -> GroupPlan {
    let mut seen = HashSet::new();
    let mut estimated = plan.download_bytes;
    for file in plan
        .components
        .iter()
        .flat_map(|component| &component.files)
    {
        if seen.insert((&file.digests[0], file.size)) {
            for digest in file.digests.iter().filter_map(|digest| digest.parse().ok()) {
                if cache.contains_size(&digest, file.size).await {
                    estimated -= file.size;
                    break;
                }
            }
        }
    }
    plan.estimated_download_bytes = Some(estimated);
    plan
}

pub(crate) async fn resolve_group(
    reader: &SnapshotReader,
    group_id: &str,
) -> Result<(GroupPlan, Vec<PreparedModel>, bool)> {
    let group = read_group(reader, group_id).await?;
    let mapped = group
        .members
        .iter()
        .any(|member| !member.install_paths.is_empty());
    let mut components = Vec::with_capacity(group.members.len());
    let mut models = Vec::with_capacity(group.members.len());
    let mut total_bytes = 0_u64;
    let mut download_bytes = 0_u64;
    let mut blobs = HashSet::new();
    let mut source_paths = HashMap::new();
    for member in &group.members {
        let object = reader
            .get(&member.model_id)
            .await
            .context(RegistrySnafu)?
            .context(GroupMemberSnafu {
                group_id,
                model_id: &member.model_id,
            })?;
        let mut model = prepare_model(&object).context(PrepareModelSnafu {
            group_id,
            model_id: &member.model_id,
        })?;
        let source_files = object
            .artifact
            .files
            .iter()
            .map(|file| file.path.clone())
            .collect::<Vec<_>>();
        source_paths.insert(member.model_id.as_str(), source_files);
        let mut files = model.metadata.files.clone();
        ensure!(
            member.includes_entrypoint(files.iter().map(|file| file.path.as_str())),
            GroupEntrypointSnafu {
                group_id,
                component: &member.name,
                path: member.entrypoint.as_deref().unwrap_or_default(),
            }
        );
        let entrypoint = if !mapped {
            member
                .entrypoint
                .as_ref()
                .map_or_else(|| member.name.clone(), |path| member.installed_path(path))
        } else {
            mapped_entrypoint(member, &files)
        };
        for (file, manifest) in files.iter_mut().zip(&mut model.files) {
            file.path = member.installed_path(&file.path);
            if mapped {
                manifest.path = file.path.clone().into();
            }
            if blobs.insert((file.digests[0].clone(), file.size)) {
                download_bytes = download_bytes
                    .checked_add(file.size)
                    .context(SizeOverflowSnafu { id: group_id })?;
            }
        }
        if mapped {
            model.metadata.files.clone_from(&files);
        }
        total_bytes = total_bytes
            .checked_add(model.metadata.total_size)
            .context(SizeOverflowSnafu { id: group_id })?;
        components.push(PlannedComponent {
            name: member.name.clone(),
            model_id: member.model_id.clone(),
            description: member.description.clone(),
            entrypoint,
            files,
        });
        models.push(model);
    }
    group
        .validate_layout(group_id, |id| {
            source_paths[id].iter().map(String::as_str).collect()
        })
        .context(LayoutSnafu { id: group_id })?;
    let plan = GroupPlan {
        group_id: group_id.into(),
        snapshot_id: reader.snapshot().snapshot_id.clone(),
        mode: group.mode,
        runtime: group.runtime,
        quantization: group.quantization,
        description: group.description,
        recommended: group.recommended,
        features: group.features,
        total_bytes,
        download_bytes,
        estimated_download_bytes: None,
        preparation_bytes: group.preparation_bytes,
        components,
    };
    Ok((plan, models, mapped))
}

fn mapped_entrypoint(member: &artim_core::model_group::GroupMember, files: &[ModelFile]) -> String {
    let source = member.entrypoint.as_deref();
    if let Some(file) = source.filter(|path| files.iter().any(|file| file.path == *path)) {
        return member.installed_path(file);
    }
    let mut paths = files
        .iter()
        .filter(|file| {
            source.is_none_or(|path| {
                file.path
                    .strip_prefix(path)
                    .is_some_and(|rest| rest.starts_with('/'))
            })
        })
        .map(|file| member.installed_path(&file.path));
    let Some(first) = paths.next() else {
        return ".".into();
    };
    let mut directory = Path::new(&first).parent().unwrap_or(Path::new(""));
    for path in paths {
        while !Path::new(&path)
            .parent()
            .is_some_and(|parent| parent.starts_with(directory))
        {
            directory = directory.parent().unwrap_or(Path::new(""));
        }
    }
    if directory.as_os_str().is_empty() {
        ".".into()
    } else {
        directory.to_string_lossy().replace('\\', "/")
    }
}

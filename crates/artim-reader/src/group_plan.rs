use crate::{
    GroupEntrypointSnafu, GroupMemberSnafu, GroupNotFoundSnafu, GroupRuntime, ModelFile,
    ModelGroup, PreparedModel, RegistrySnafu, Result, SnapshotReader, prepare_model,
};
use serde::Serialize;
use snafu::{OptionExt, ResultExt};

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
    let (plan, _) = resolve_group(reader, group_id).await?;
    Ok(plan)
}

pub(crate) async fn resolve_group(
    reader: &SnapshotReader,
    group_id: &str,
) -> Result<(GroupPlan, Vec<PreparedModel>)> {
    let group = read_group(reader, group_id).await?;
    let mut plan = GroupPlan {
        group_id: group_id.into(),
        snapshot_id: reader.snapshot().snapshot_id.clone(),
        mode: group.mode,
        runtime: group.runtime,
        quantization: group.quantization,
        description: group.description,
        recommended: group.recommended,
        features: group.features,
        total_bytes: 0,
        components: Vec::with_capacity(group.members.len()),
    };
    let mut models = Vec::with_capacity(group.members.len());
    for member in group.members {
        let object = reader
            .get(&member.model_id)
            .await
            .context(RegistrySnafu)?
            .context(GroupMemberSnafu {
                group_id,
                model_id: &member.model_id,
            })?;
        let model = prepare_model(&object)?;
        let mut files = model.metadata.files.clone();
        if !member.includes_entrypoint(files.iter().map(|file| file.path.as_str())) {
            return GroupEntrypointSnafu {
                group_id,
                component: &member.name,
                path: member.entrypoint.unwrap_or_default(),
            }
            .fail();
        }
        let entrypoint = if let Some(path) = member.entrypoint {
            format!("{}/{path}", member.name)
        } else {
            member.name.clone()
        };
        for file in &mut files {
            file.path = format!("{}/{}", member.name, file.path);
        }
        plan.total_bytes += model.metadata.total_size;
        plan.components.push(PlannedComponent {
            name: member.name,
            model_id: member.model_id,
            description: member.description,
            entrypoint,
            files,
        });
        models.push(model);
    }
    Ok((plan, models))
}

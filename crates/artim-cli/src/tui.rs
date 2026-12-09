use crate::RegistryReadOptions;
use artim_core::ModelRecord;
use crossterm::event::{self, Event};
use plico::{KeyEvent, KeyPhase, Modifiers, prelude::*};
use plico_tui::{TerminalUi, Widgets, crossterm::key_event};
use ratatui::{
    DefaultTerminal,
    layout::Constraint,
    style::{Color as Ink, Modifier, Style},
    text::Line,
    widgets::{Block, Paragraph, Row, Table, TableState},
};
use snafu::{ResultExt, Snafu, ensure};
use std::{
    borrow::Cow,
    io::{self, IsTerminal},
};
use usage_rs::Args;

/// Browse a registry snapshot in an interactive terminal
#[derive(Debug, Args)]
pub(super) struct Options {
    #[usage(flatten)]
    pub(super) source: RegistryReadOptions,
    /// Limit the browser to one model name
    #[usage(long)]
    pub(super) name: Option<String>,
}

#[derive(Debug, Snafu)]
pub(super) enum Error {
    #[snafu(display("artim tui requires an interactive terminal on stdin and stdout"))]
    InteractiveTerminal,
    #[snafu(display("could not {operation} the Artim terminal: {source}"))]
    Terminal {
        operation: &'static str,
        source: io::Error,
    },
}

type Result<T> = std::result::Result<T, Error>;

pub(super) fn ensure_terminal() -> Result<()> {
    ensure!(
        io::stdin().is_terminal() && io::stdout().is_terminal(),
        InteractiveTerminalSnafu
    );
    Ok(())
}

pub(super) fn run(snapshot: String, models: Vec<ModelRecord>) -> Result<()> {
    let mut catalog = Catalog {
        snapshot,
        table: TableState::default().with_selected((!models.is_empty()).then_some(0)),
        detail_scroll: (0, 0),
        models,
    };
    let result = ratatui::try_init()
        .context(TerminalSnafu {
            operation: "initialize",
        })
        .and_then(|mut terminal| browse(&mut terminal, &mut catalog));
    let restored = ratatui::try_restore().context(TerminalSnafu {
        operation: "restore",
    });
    result.and(restored)
}

fn browse(terminal: &mut DefaultTerminal, catalog: &mut Catalog) -> Result<()> {
    let mut ui = TerminalUi::default();
    let mut initialize_focus = true;
    loop {
        terminal
            .try_draw(|frame| {
                ui.draw(frame, |cx, widgets| view(cx, widgets, catalog))
                    .map_err(io::Error::other)
            })
            .context(TerminalSnafu { operation: "draw" })?;
        if initialize_focus {
            initialize_focus = false;
            if ui.dispatch_key(KeyEvent::logical(KeyPhase::Down, "Tab", Modifiers::empty())) {
                continue;
            }
        }
        loop {
            match event::read().context(TerminalSnafu {
                operation: "read input from",
            })? {
                Event::Key(raw) => {
                    let Some(key) = key_event(raw) else { continue };
                    if key.phase == KeyPhase::Down
                        && ((key.modifiers.is_empty()
                            && matches!(key.key.as_str(), "q" | "Escape"))
                            || (key.modifiers == Modifiers::CONTROL && key.key == "c"))
                    {
                        return Ok(());
                    }
                    if ui.dispatch_key(key) {
                        break;
                    }
                }
                Event::Resize(_, _) => break,
                _ => {}
            }
        }
    }
}

struct Catalog {
    snapshot: String,
    models: Vec<ModelRecord>,
    table: TableState,
    detail_scroll: (u16, u16),
}

#[component]
fn view<'frame>(cx: &mut UiContext, widgets: &mut Widgets<'frame>, catalog: &'frame mut Catalog) {
    column(cx).height_percent(100.).padding(1)
        + |cx| {
            text(cx, format!("Artim · {} models", catalog.models.len())).weight(700);
            text(cx, format!("Snapshot {}", plain_text(&catalog.snapshot))).color(Color::Muted);

            let list = widgets.focusable(column(cx).grow(3.).min_height(1));
            let previous = catalog.table.selected();
            if let Some(mut index) = previous {
                let end = catalog.models.len() - 1;
                for key in list
                    .keys()
                    .iter()
                    .filter(|key| key.phase == KeyPhase::Down && key.modifiers.is_empty())
                {
                    index = match key.key.as_str() {
                        "ArrowUp" => index.saturating_sub(1),
                        "ArrowDown" => (index + 1).min(end),
                        "PageUp" => index.saturating_sub(10),
                        "PageDown" => (index + 10).min(end),
                        "Home" => 0,
                        "End" => end,
                        _ => index,
                    };
                }
                catalog.table.select(Some(index));
            }
            if catalog.table.selected() != previous {
                catalog.detail_scroll = (0, 0);
            }

            let model = catalog
                .table
                .selected()
                .and_then(|index| catalog.models.get(index));
            if catalog.models.is_empty() {
                let block = panel("Models", list.focused());
                list.render(Paragraph::new("No models in this snapshot.").block(block));
            } else {
                let table = model_table(&catalog.models)
                    .block(panel("Models", list.focused()))
                    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
                    .highlight_symbol("> ");
                list.render_stateful(table, &mut catalog.table);
            }

            let details = widgets.focusable(column(cx).grow(2.).min_height(1));
            let lines = model.map_or_else(Vec::new, model_details);
            let last_line = scroll_limit(lines.len());
            let last_column = scroll_limit(lines.iter().map(Line::width).max().unwrap_or(0));
            let (row, column) = &mut catalog.detail_scroll;
            for key in details
                .keys()
                .iter()
                .filter(|key| key.phase == KeyPhase::Down && key.modifiers.is_empty())
            {
                match key.key.as_str() {
                    "ArrowUp" => *row = row.saturating_sub(1),
                    "ArrowDown" => *row = row.saturating_add(1).min(last_line),
                    "ArrowLeft" => *column = column.saturating_sub(4),
                    "ArrowRight" => *column = column.saturating_add(4).min(last_column),
                    "PageUp" => *row = row.saturating_sub(10),
                    "PageDown" => *row = row.saturating_add(10).min(last_line),
                    "Home" => (*row, *column) = (0, 0),
                    "End" => *row = last_line,
                    _ => {}
                }
            }
            let block = panel("Model details", details.focused());
            details.render(
                Paragraph::new(lines)
                    .block(block)
                    .scroll(catalog.detail_scroll),
            );
            text(cx, "Arrows Navigate  Tab Switch panel  q Quit").color(Color::Muted);
        };
}

fn model_table(records: &[ModelRecord]) -> Table<'_> {
    let show_name = records
        .iter()
        .any(|record| !record.artifact.name.is_empty());
    let show_version = records
        .iter()
        .any(|record| !record.artifact.version.is_empty());
    let mut columns = Vec::new();
    let mut widths = Vec::new();
    if show_name {
        columns.push("Model");
        widths.push(Constraint::Fill(2));
    }
    if show_version {
        columns.push("Version");
        widths.push(Constraint::Fill(1));
    }
    let properties: Vec<_> = [("arch", "Arch"), ("model_size", "Model size")]
        .into_iter()
        .filter(|(key, _)| {
            records
                .iter()
                .any(|record| !super::model_property(&record.artifact, key).is_empty())
        })
        .collect();
    for &(_, label) in &properties {
        columns.push(label);
        widths.push(Constraint::Fill(1));
    }
    columns.extend(["Format", "Precision", "Input (px)", "Download"]);
    widths.extend([Constraint::Fill(1); 4]);

    let rows = records.iter().map(|record| {
        let model = &record.artifact;
        let mut cells = Vec::with_capacity(columns.len());
        if show_name {
            cells.push(property(&model.name));
        }
        if show_version {
            cells.push(property(&model.version));
        }
        for &(key, _) in &properties {
            cells.push(property(super::model_property(model, key)));
        }
        cells.push(property(super::model_property(model, "format")));
        cells.push(property(&model.precision));
        cells.push(if model.input_width > 0 && model.input_height > 0 {
            Cow::Owned(format!("{}×{}", model.input_width, model.input_height))
        } else {
            Cow::Borrowed("-")
        });
        let size = model
            .files
            .iter()
            .map(|file| u128::from(file.blob.size))
            .sum::<u128>();
        cells.push(Cow::Owned(format!("{:.2} MiB", size as f64 / 1_048_576.0)));
        Row::new(cells)
    });
    Table::new(rows, widths)
        .header(Row::new(columns).style(Style::default().add_modifier(Modifier::BOLD)))
}

fn property(value: &str) -> Cow<'_, str> {
    if value.is_empty() {
        Cow::Borrowed("-")
    } else {
        plain_text(value)
    }
}

fn panel(title: &'static str, focused: bool) -> Block<'static> {
    let block = Block::bordered().title(title);
    if focused {
        block.border_style(Style::default().fg(Ink::Cyan))
    } else {
        block
    }
}

fn model_details(record: &ModelRecord) -> Vec<Line<'static>> {
    let mut lines = vec![Line::from(format!("ID: {}", plain_text(&record.id)))];
    let model = &record.artifact;
    for file in &model.files {
        lines.push(Line::from(format!(
            "{}  {} bytes",
            plain_text(&file.path),
            file.blob.size
        )));
    }
    for (label, value) in [
        ("Framework", model.framework.as_str()),
        ("Description", model.description.as_str()),
        ("Release notes", model.release_notes.as_str()),
    ] {
        if !value.is_empty() {
            lines.push(Line::from(format!("{label}: {}", plain_text(value))));
        }
    }
    for (key, value) in &model.metadata {
        if key != "format" {
            lines.push(Line::from(format!(
                "{}: {}",
                plain_text(key),
                plain_text(&value.to_string())
            )));
        }
    }
    lines
}

fn scroll_limit(length: usize) -> u16 {
    u16::try_from(length.saturating_sub(1)).unwrap_or(u16::MAX)
}

fn plain_text(value: &str) -> Cow<'_, str> {
    if value.chars().any(char::is_control) {
        Cow::Owned(
            value
                .chars()
                .map(|ch| if ch.is_control() { ' ' } else { ch })
                .collect(),
        )
    } else {
        Cow::Borrowed(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use artim_core::{ArtifactFile, BlobRef, Model};
    use ratatui::{Terminal, backend::TestBackend};

    #[test]
    fn plico_keyboard_focus_updates_the_selected_model_details() {
        let record = |id: &str, file: &str, size: &str| ModelRecord {
            id: id.into(),
            artifact: Model {
                precision: "int8".into(),
                input_width: 960,
                input_height: 960,
                metadata: serde_json::Map::from_iter([
                    ("arch".into(), "yolox".into()),
                    ("model_size".into(), size.into()),
                    ("format".into(), "onnx".into()),
                ]),
                files: vec![ArtifactFile {
                    path: file.into(),
                    blob: BlobRef {
                        size: 12,
                        ..Default::default()
                    },
                    ..Default::default()
                }],
                ..Default::default()
            },
            schema: None,
            published_at: None,
        };
        let mut catalog = Catalog {
            snapshot: "fixture".into(),
            models: vec![
                record("model:one", "one.bin", "nano"),
                record("model:two", "two.bin", "tiny"),
            ],
            table: TableState::default().with_selected(0),
            detail_scroll: (0, 0),
        };
        let mut ui = TerminalUi::default();
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        let draw =
            |terminal: &mut Terminal<TestBackend>, ui: &mut TerminalUi, catalog: &mut Catalog| {
                terminal
                    .draw(|frame| {
                        ui.draw(frame, |cx, widgets| view(cx, widgets, catalog))
                            .unwrap()
                    })
                    .unwrap();
                terminal
                    .backend()
                    .buffer()
                    .content()
                    .iter()
                    .map(|cell| cell.symbol())
                    .collect::<String>()
            };
        let initial = draw(&mut terminal, &mut ui, &mut catalog);
        let (table, details) = initial.split_once("Model details").unwrap();
        assert!(details.contains("one.bin"));
        for expected in [
            "Arch",
            "Model size",
            "yolox",
            "nano",
            "tiny",
            "Precision",
            "int8",
            "onnx",
            "960×960",
        ] {
            assert!(table.contains(expected), "missing {expected}");
        }
        assert!(!initial.contains("Version"));
        assert!(!initial.contains("Variant"));
        for key in ["Tab", "ArrowDown"] {
            assert!(ui.dispatch_key(KeyEvent::logical(KeyPhase::Down, key, Modifiers::empty())));
            draw(&mut terminal, &mut ui, &mut catalog);
        }
        assert_eq!(catalog.table.selected(), Some(1));
        assert!(draw(&mut terminal, &mut ui, &mut catalog).contains("two.bin"));
    }
}

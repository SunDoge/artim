use artim_repository::FileRecord;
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

/// Browse local file records and metadata in an interactive terminal
#[derive(Debug, Args)]
pub(super) struct Options;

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

pub(super) fn run(repository: String, files: Vec<FileRecord>) -> Result<()> {
    let mut catalog = Catalog {
        repository,
        table: TableState::default().with_selected((!files.is_empty()).then_some(0)),
        detail_scroll: (0, 0),
        files,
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
    repository: String,
    files: Vec<FileRecord>,
    table: TableState,
    detail_scroll: (u16, u16),
}

#[component]
fn view<'frame>(cx: &mut UiContext, widgets: &mut Widgets<'frame>, catalog: &'frame mut Catalog) {
    column(cx).height_percent(100.).padding(1)
        + |cx| {
            text(cx, format!("Artim · {} files", catalog.files.len())).weight(700);
            text(
                cx,
                format!("Repository {}", plain_text(&catalog.repository)),
            )
            .color(Color::Muted);

            let list = widgets.focusable(column(cx).grow(3.).min_height(1));
            let previous = catalog.table.selected();
            if let Some(mut index) = previous {
                let end = catalog.files.len() - 1;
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

            let file = catalog
                .table
                .selected()
                .and_then(|index| catalog.files.get(index));
            if catalog.files.is_empty() {
                let block = panel("Files", list.focused());
                list.render(Paragraph::new("No files in this repository.").block(block));
            } else {
                let table = file_table(&catalog.files)
                    .block(panel("Files", list.focused()))
                    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED))
                    .highlight_symbol("> ");
                list.render_stateful(table, &mut catalog.table);
            }

            let details = widgets.focusable(column(cx).grow(2.).min_height(1));
            let lines = file.map_or_else(Vec::new, file_details);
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
            let block = panel("File details", details.focused());
            details.render(
                Paragraph::new(lines)
                    .block(block)
                    .scroll(catalog.detail_scroll),
            );
            text(cx, "Arrows Navigate  Tab Switch panel  q Quit").color(Color::Muted);
        };
}

fn file_table(records: &[FileRecord]) -> Table<'_> {
    let rows = records.iter().map(|r| {
        Row::new([
            plain_text(&r.id),
            property(r.name.as_deref().unwrap_or_default()),
            Cow::Owned(r.size.to_string()),
            Cow::Owned(r.metadata.to_string()),
        ])
    });
    Table::new(
        rows,
        [
            Constraint::Percentage(30),
            Constraint::Percentage(20),
            Constraint::Length(12),
            Constraint::Min(10),
        ],
    )
    .header(
        Row::new(["ID", "Name", "Bytes", "Metadata"])
            .style(Style::default().add_modifier(Modifier::BOLD)),
    )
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

fn file_details(record: &FileRecord) -> Vec<Line<'static>> {
    let mut lines = vec![
        Line::from(format!("ID  {}", record.id)),
        Line::from(format!(
            "Name  {}",
            property(record.name.as_deref().unwrap_or_default())
        )),
        Line::from(format!("Bytes  {}", record.size)),
        Line::from(format!("BLAKE3  {}", record.blake3)),
        Line::from(format!("SHA-256  {}", record.sha256)),
        Line::from(format!("Created  {}", record.created_at)),
        Line::from(format!("Updated  {}", record.updated_at)),
    ];
    if let Some(fields) = record.metadata.as_object() {
        lines.extend(
            fields
                .iter()
                .map(|(key, value)| Line::from(format!("{}  {}", plain_text(key), value))),
        );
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
    use ratatui::{Terminal, backend::TestBackend};

    #[test]
    fn plico_keyboard_focus_updates_the_selected_file_details() {
        let record = |id: &str, file: &str, size: &str| FileRecord {
            id: id.into(),
            name: Some(file.into()),
            size: 12,
            metadata: serde_json::json!({"size":size}),
            blake3: "a".repeat(64),
            sha256: "b".repeat(64),
            created_at: String::new(),
            updated_at: String::new(),
        };
        let mut catalog = Catalog {
            repository: "fixture".into(),
            files: vec![
                record("file:one", "one.bin", "nano"),
                record("file:two", "two.bin", "tiny"),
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
        let (table, details) = initial.split_once("File details").unwrap();
        assert!(details.contains("one.bin"));
        for expected in ["Metadata", "Bytes", "nano", "tiny", "one.bin", "two.bin"] {
            assert!(table.contains(expected), "missing {expected}");
        }
        for key in ["Tab", "ArrowDown"] {
            assert!(ui.dispatch_key(KeyEvent::logical(KeyPhase::Down, key, Modifiers::empty())));
            draw(&mut terminal, &mut ui, &mut catalog);
        }
        assert_eq!(catalog.table.selected(), Some(1));
        assert!(
            draw(&mut terminal, &mut ui, &mut catalog)
                .split_once("File details")
                .unwrap()
                .1
                .contains("two.bin")
        );
    }
}

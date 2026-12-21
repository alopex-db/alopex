use std::{sync::Arc, time::Duration};

use alopex_cli::batch::{BatchMode, BatchModeSource};
use alopex_cli::cli::{OutputFormat, SqlCommand};
use alopex_cli::commands::sql::{execute_with_formatter_control, SqlExecutionOptions};
use alopex_cli::models::{Column, DataType, Row, Value};
use alopex_cli::streaming::{CancelSignal, Deadline};
use alopex_cli::tui::{is_tty, TuiApp};
use alopex_cli::ui::mode::UiMode;
use alopex_embedded::Database;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ratatui_core::backend::TestBackend;
use ratatui_core::terminal::Terminal;

fn sample_columns() -> Vec<Column> {
    vec![
        Column::new("id", DataType::Int),
        Column::new("name", DataType::Text),
    ]
}

fn sample_rows() -> Vec<Row> {
    vec![
        Row::new(vec![Value::Int(1), Value::Text("alpha".to_string())]),
        Row::new(vec![Value::Int(2), Value::Text("beta".to_string())]),
    ]
}

fn batch_mode() -> BatchMode {
    BatchMode {
        is_batch: true,
        is_tty: true,
        source: BatchModeSource::Explicit,
    }
}

#[cfg_attr(not(feature = "lane_ci"), ignore)]
#[test]
fn tui_renders_results_status_and_selected_row_detail() {
    let columns = sample_columns();
    let rows = sample_rows();
    let mut app = TuiApp::new(columns, rows, "local", false);
    let backend = TestBackend::new(100, 30);
    let mut terminal = Terminal::new(backend).expect("terminal");

    terminal.draw(|frame| app.draw(frame)).expect("draw");
    let screen = |terminal: &Terminal<TestBackend>| {
        let buffer = terminal.backend().buffer();
        buffer
            .content()
            .chunks(buffer.area.width as usize)
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    };
    let first = screen(&terminal);
    for text in [
        "Results",
        "alpha",
        "beta",
        "Connection: local",
        "Focus: Table",
    ] {
        assert!(first.contains(text), "missing {text:?} on initial screen");
    }
    for key in [KeyCode::Char('j'), KeyCode::Enter] {
        app.handle_key(KeyEvent::new(key, KeyModifiers::NONE))
            .unwrap();
    }
    terminal.draw(|frame| app.draw(frame)).unwrap();
    let detail = screen(&terminal);
    assert!(detail.contains("Detail"));
    assert!(detail.contains("\"name\": \"beta\""));
    app.handle_key(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE))
        .unwrap();
    terminal.draw(|frame| app.draw(frame)).unwrap();
    assert!(screen(&terminal).contains("Help"));
}

#[cfg_attr(not(feature = "lane_ci"), ignore)]
#[test]
fn tui_keybindings_update_selection() {
    let columns = sample_columns();
    let rows = sample_rows();
    let mut app = TuiApp::new(columns, rows, "local", false);

    assert_eq!(app.selected_index(), Some(0));
    app.handle_key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::NONE))
        .unwrap();
    assert_eq!(app.selected_index(), Some(1));
    app.handle_key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::NONE))
        .unwrap();
    assert_eq!(app.selected_index(), Some(0));
}

#[cfg_attr(not(feature = "lane_ci"), ignore)]
#[test]
fn tui_toggle_help_and_detail() {
    let columns = sample_columns();
    let rows = sample_rows();
    let mut app = TuiApp::new(columns, rows, "local", false);

    assert!(!app.is_help_visible());
    app.handle_key(KeyEvent::new(KeyCode::Char('?'), KeyModifiers::NONE))
        .unwrap();
    assert!(app.is_help_visible());

    assert!(!app.is_detail_visible());
    app.handle_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
        .unwrap();
    assert!(app.is_detail_visible());
}

#[cfg_attr(not(feature = "lane_ci"), ignore)]
#[test]
fn tui_search_selects_match() {
    let columns = sample_columns();
    let rows = sample_rows();
    let mut app = TuiApp::new(columns, rows, "local", false);

    app.handle_key(KeyEvent::new(KeyCode::Char('/'), KeyModifiers::NONE))
        .unwrap();
    app.handle_key(KeyEvent::new(KeyCode::Char('b'), KeyModifiers::NONE))
        .unwrap();

    assert_eq!(app.selected_index(), Some(1));
}

#[cfg_attr(not(feature = "lane_ci"), ignore)]
#[test]
fn tui_falls_back_in_non_tty() {
    if is_tty() {
        return;
    }

    let db = Arc::new(Database::open_in_memory().expect("db"));
    db.execute_sql("CREATE TABLE t (id INTEGER);").unwrap();
    db.execute_sql("INSERT INTO t (id) VALUES (1);").unwrap();

    let cmd = SqlCommand {
        query: Some("SELECT id FROM t".to_string()),
        file: None,
        fetch_size: None,
        max_rows: None,
        deadline: None,
        params: Vec::new(),
        read_mode: None,
        routing_report: None,
        tui: true,
    };
    let cancel = CancelSignal::new();
    let deadline = Deadline::new(Duration::from_secs(1));
    let mut output = Vec::new();

    execute_with_formatter_control(
        &db,
        cmd,
        &batch_mode(),
        UiMode::Batch,
        &mut output,
        OutputFormat::Json,
        SqlExecutionOptions {
            limit: None,
            quiet: true,
            cancel: &cancel,
            deadline: &deadline,
            admin_launcher: None,
        },
    )
    .expect("fallback");

    let text = String::from_utf8(output).expect("utf8");
    let value: serde_json::Value = serde_json::from_str(&text).expect("json");
    let sets = value.as_array().expect("array of result sets");
    assert_eq!(sets.len(), 1, "single statement yields one result set");
    assert!(sets[0].is_array());
}

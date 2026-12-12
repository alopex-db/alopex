use serde_json::Value;

/// A query deadline covers SQL coordination, not JSON encoding or TCP delivery.
/// Validate either a terminal timeout or the complete, ordered result.
pub fn validate_deadline_result(
    status: u16,
    body: &[u8],
    streaming: bool,
    expected_rows: usize,
) -> Result<(), String> {
    let text = std::str::from_utf8(body).map_err(|error| error.to_string())?;
    if text.contains("QUERY_TIMEOUT") {
        if status != if streaming { 200 } else { 408 } {
            return Err(format!("unexpected timeout status {status}"));
        }
        if text.contains("\"done\":true") {
            return Err("timeout must be terminal and cannot claim completion".into());
        }
        let terminal: Value = if streaming {
            serde_json::from_str(text.lines().last().ok_or("missing terminal error")?)
                .map_err(|error| error.to_string())?
        } else {
            serde_json::from_str(text).map_err(|error| error.to_string())?
        };
        if terminal["error"]["code"] != "QUERY_TIMEOUT" {
            return Err("timeout must preserve its classified error".into());
        }
        return Ok(());
    }
    if status != 200 {
        return Err(format!("unexpected completion status {status}"));
    }
    let rows: Vec<Vec<Value>> = if streaming {
        let frames: Vec<Value> = text
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()
            .map_err(|error| error.to_string())?;
        if frames.last().and_then(|frame| frame.get("done")) != Some(&Value::Bool(true)) {
            return Err("completed stream lacks terminal completion".into());
        }
        if frames.iter().any(|frame| !frame["error"].is_null()) {
            return Err("completed stream contains an error".into());
        }
        frames
            .iter()
            .filter_map(|frame| frame.get("row").filter(|row| !row.is_null()))
            .map(|row| {
                row.as_array()
                    .cloned()
                    .ok_or_else(|| "invalid stream row".to_string())
            })
            .collect::<Result<_, _>>()?
    } else {
        let response: Value = serde_json::from_slice(body).map_err(|error| error.to_string())?;
        serde_json::from_value(response["rows"].clone()).map_err(|error| error.to_string())?
    };
    if rows.len() != expected_rows {
        return Err(format!("expected {expected_rows} rows, got {}", rows.len()));
    }
    for (index, row) in rows.iter().enumerate() {
        let expected = (expected_rows - index) as i64;
        if row.len() != 1 || row[0].get("Integer").and_then(Value::as_i64) != Some(expected) {
            return Err(format!("wrong ordered row at {index}"));
        }
    }
    Ok(())
}

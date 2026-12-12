//! Deterministic outcome assertions used by the real HTTP deadline suite.
//! SQL completion can precede an arbitrarily slower JSON/TCP response.
#[path = "common/sql_deadline_assertions.rs"]
mod assertions;

use assertions::validate_deadline_result;
use serde_json::json;

#[test]
fn complete_result_preserves_all_rows_and_order() {
    let body = serde_json::to_vec(&json!({"rows":[[{"Integer":2}],[{"Integer":1}]]})).unwrap();
    assert!(validate_deadline_result(200, &body, false, 2).is_ok());
}

#[test]
fn incomplete_or_misordered_success_is_rejected() {
    let body = serde_json::to_vec(&json!({"rows":[[{"Integer":1}],[{"Integer":2}]]})).unwrap();
    assert!(validate_deadline_result(200, &body, false, 2).is_err());
    assert!(validate_deadline_result(200, br#"{"rows":[]}"#, false, 2).is_err());
}

#[test]
fn non_streaming_timeout_preserves_classified_error() {
    let body = br#"{"error":{"code":"QUERY_TIMEOUT","message":"query timeout"}}"#;
    assert!(validate_deadline_result(408, body, false, 2).is_ok());
    assert!(validate_deadline_result(500, body, false, 2).is_err());
}

#[test]
fn streaming_timeout_is_terminal_without_completion() {
    let body = b"{\"row\":[{\"Integer\":2}]}\n{\"error\":{\"code\":\"QUERY_TIMEOUT\",\"message\":\"query timeout\"}}\n";
    assert!(validate_deadline_result(200, body, true, 2).is_ok());
}

#[test]
fn another_error_cannot_masquerade_as_timeout() {
    assert!(validate_deadline_result(408, br#"{"error":{"code":"INTERNAL"}}"#, false, 2).is_err());
}

#[test]
fn timeout_cannot_also_claim_success() {
    let body =
        b"{\"error\":{\"code\":\"QUERY_TIMEOUT\",\"message\":\"timeout\"}}\n{\"done\":true}\n";
    assert!(validate_deadline_result(200, body, true, 2).is_err());
}

#[test]
fn complete_stream_preserves_rows_and_terminal_marker() {
    let body = b"{\"row\":[{\"Integer\":2}]}\n{\"row\":[{\"Integer\":1}]}\n{\"done\":true}\n";
    assert!(validate_deadline_result(200, body, true, 2).is_ok());
    assert!(validate_deadline_result(200, body, true, 3).is_err());
}

#[test]
fn actual_stream_schema_allows_null_terminal_row_but_rejects_errors() {
    let body =
        serde_json::to_vec(&json!({"row":[{"Integer":1}],"error":null,"done":false})).unwrap();
    let mut body = body;
    body.push(b'\n');
    body.extend(serde_json::to_vec(&json!({"row":null,"error":null,"done":true})).unwrap());
    assert!(validate_deadline_result(200, &body, true, 1).is_ok());
    let body = b"{\"error\":{\"code\":\"INTERNAL\"}}\n{\"done\":true}\n";
    assert!(validate_deadline_result(200, body, true, 0).is_err());
}

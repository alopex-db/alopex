# UC-V0818-712-SESSION-ROLLBACK-INLINE: Poll session finalization inline

- **Actor:** HTTP or gRPC caller finishing a session by commit or rollback. The #712 insert-rollback case rolls back on this path.
- **Purpose:** Finish an awaited session rollback on the caller's task. Spawn only when the returned future is dropped before it finishes, so a never-polled drop still finalizes.
- **Trigger:** `ServerState::finalize_handle` after the session handle is taken for commit or rollback.
- **Inputs:** The owned transaction handle and the finalization action. The response oneshot is created before the work starts.
- **Expected output:** The same `Result<()>` as the spawned coordinator. The response is sent only after the operation guard and the catalog gate are dropped.
- **Exposure boundary:** Session finalization inside the server. gRPC `SharedSessionGuard` drops the future without polling. The HTTP caller awaits it. No change to begin, and no fusion of session begin with the first statement.
- **Failure behavior:** A dropped or half-polled future spawns the unfinished work. An awaited future does not spawn. If the coordinator stops before responding, the error string remains `session finalization coordinator stopped before responding`.
- **Acceptance checks:** The existing drop test still sees catalog rollback after the future is dropped without being polled. The catalog-gate sharing test still completes finalization while another reader holds the shared read gate. A caller that keeps the finalization future must poll it together with any DDL still waiting on the catalog gates that rollback releases. No wall-clock assertion in PR CI.
- **Contract fixed:** 2026-12-20, before the implementation commit.

# Local PR verification

A contributor with repository write access can submit a Rustfmt receipt for a clean PR head containing the current base. Use the same formatter as the CI Rustfmt job. Start at the repository root, put both output files in a private directory outside the checkout, and use the actual target branch for BASE. For example, for a candidate PR:

```sh
git fetch origin integration/v0.8.18-candidate
BASE=$(git rev-parse origin/integration/v0.8.18-candidate)
PRIVATE=$(mktemp -d)
PATH="$(dirname "$(rustup which --toolchain 1.101.0 cargo)"):$PATH" \
  python3 -B scripts/ci/local_rustfmt_attestation.py produce "$BASE" "$PRIVATE/fmt.log" > "$PRIVATE/receipt"
gh pr comment "$PR_NUMBER" --body-file "$PRIVATE/receipt"
```

For an existing PR, post the next head's receipt **before pushing that commit**. For a new PR the initial run can execute the check directly. Posting a comment alone does not start a workflow. Retain the private log for review. Only the receipt is public. Its environment contains the OS family, architecture and formatter version. It includes the base and head SHA, exact command, exit code and SHA-256 of combined stdout/stderr. A digest binds a retained log to the declaration. The submitter vouches for execution.

| Check | Acceptance owner | Reason |
|---|---|---|
| Workspace Rustfmt | Local receipt or PR CI | Fixed formatter, exact tree and deterministic command. |
| Pure classifier/fixture unit tests and pinned finite model checks | PR CI today; potential later receipt types | Each needs its own pinned command, input and environment contract. |
| Stable/beta compilation, Clippy, bindings, NumPy and Polars matrices, native parser, Windows WAL, WASM, CLI signals, runner bootstrap | Configured CI platform | ABI, toolchain features, OS process semantics and runner setup affect results. |
| Base-owned security audit, GitHub event routing, API permissions, third-party integration and release evidence | Trusted CI or designated release workflow | Local runs cannot observe the production authorization and delivery paths. |

The scope job reads PR comments using the policy from the base commit. It checks the schema, exact head/base, command, successful exit, formatter, digest syntax and the author's current write permission. The newest API page is bounded to 100 comments. Missing or unusable evidence, missing API access, a diverged base or a policy/workflow edit takes the ordinary CI route. For product PRs, a stable bucket based on repository, PR number and base chooses 52 of 256 buckets (about 20%) for independent execution. The choice stays fixed on retry at the same base. An audit runs the exact formatter command and its failure blocks CI Success. Accepted receipts skip only Rustfmt. Product pushes still execute it. The policy is intended for trusted contributors and sampled process assurance.

## Summary

What changed and **why**? Link the motivating issue, RFC, or bug report (`Closes #123`).

## Key Changes

- High-level bullets grouped by behavior or component (avoid listing every file verbatim).
- Call out any **breaking changes**, API/schema updates, or new dependencies.

## Why This Approach

*(Include for non-obvious choices.)* Briefly explain the key tradeoff or alternative you rejected.

## How to Review

*(Include for medium/large PRs.)*

1. Start with `<file or area>` for the contract/interface change.
2. Then review `<file or area>` for the core implementation.
3. Verify edge cases in `<test file>`.

## Verification

- [ ] `go vet ./...`
- [ ] `go test -race -count=1 ./...`
- [ ] `<manual check or CLI example output if applicable>`

Call out anything you **could not** verify.

## Rollout, Risks & Follow-ups

- **Risk / Blast radius**: Low / Medium / High — brief note on what could break.
- **Migration / Rollback**: Steps required to deploy or revert safely.
- **Out of scope / Follow-ups**: Intentionally deferred work.

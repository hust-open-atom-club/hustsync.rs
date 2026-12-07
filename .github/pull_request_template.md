## Problem and Scope

<!-- Describe the concrete problem, behavior owner, and expected result. Keep each PR focused on one reviewable purpose. -->

## Contracts and Coordinated Changes

<!-- List affected HTTP/JSON, configuration, CLI, environment variables, Provider behavior, storage/recovery, or public APIs.
Describe old/new behavior, the compatibility baseline, and differences; explicitly state when no external behavior changes.
Link the updated specifications, examples, and tests. See ../docs/COMPATIBILITY.md for the rules. -->

## Observable Behavior Changes

<!-- Every change a user can observe (CLI flags or output, log text, exit codes, scheduling semantics, termination and timeout behavior, metric names or values, on-disk layout) must be declared here and covered by a test in the same PR. Write "None." when there are none. -->

- Behavior changes:
- Tests covering them:

## Validation and Limitations

<!-- Record baseline/final revisions or the candidate diff, actual commands, results, environment, and unverified scope.
Distinguish static checks, unit/integration tests, real CLI execution, cross-platform checks, and deployment. Do not report unrun checks as passed. -->

## Review and Follow-Up Items

<!-- Record author self-review under ../CONTRIBUTING.md and applicable independent reviews under ../.agents/REVIEW.md, including finding dispositions and out-of-scope items.
State local commit, push, and PR status separately; local checks are not remote CI evidence. -->

- [ ] Reviewed the complete diff and validation scope under the [contribution guide](../CONTRIBUTING.md).
- [ ] Affected contracts, specifications, examples, and tests are consistent.
- [ ] Observable behavior changes are declared above and covered by tests, or marked "None."
- [ ] Required review findings are closed; unverified capabilities and follow-up items are documented.

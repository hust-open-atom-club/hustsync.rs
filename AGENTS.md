# Agent Entry Point

For substantive investigation or implementation, use [hustsync-change](.agents/skills/hustsync-change/SKILL.md) and the [development guide](CONTRIBUTING.md#from-problem-to-review). For a requested or applicable independent review, use [hustsync-review](.agents/skills/hustsync-review/SKILL.md) and the [review guide](.agents/REVIEW.md). Handle routine wording, link and Git status tasks directly. If the host cannot discover a skill, open its file and report the fallback under [skill validation](docs/SKILLS.md).

Record HEAD, branch, and staged/dirty/untracked state before starting, and preserve existing work. Keep each change focused on one purpose; do not bundle lint cleanup, dependency refreshes, or bulk formatting. External contract changes must update the relevant specifications, examples, and tests together.

Determine authorization from the current task: local edits, local commits, pushes, PRs, and deployment are separate actions. Tests must use isolated environments rather than deployed services, production databases, or real mirror synchronization. Commands, check entry points, and validation limits belong in the contribution guide; do not duplicate that workflow here.

## Code Review Rules

- Before opening or updating a PR for a substantive change, run an independent read-only review covering Correctness and Simplification under the [review guide](.agents/REVIEW.md#independent-review) in a fresh context or subagent when the host supports delegation. If the host cannot delegate, perform an explicit self-review pass covering both [Correctness and Simplification](.agents/REVIEW.md#correctness-and-simplification) and state `author self-review only (no independent review)` in the PR's `Review and Follow-Up Items` section.
- Choose review questions from the actual diff. Follow the affected behavior through its callers and consumers using the relevant [technical scope](docs/README.md#technical-scope).
- Verify the guarantee implied by a name at the point where the effect occurs. For example, trace a stop request through process exit when the caller needs to reuse the resource.
- Examine changes for avoidable work and complexity. Apply the [finding and publication criteria](.agents/REVIEW.md#reporting-findings) when proposing a simplification.
- Pin every review verdict to the reviewed head SHA; a later push voids the verdict and the review must be repeated on the new head. Attribute each finding as introduced, amplified, pre-existing on the base, or only visible in combination with other changes.
- Behavior claims in reviews and PR descriptions must be backed by execution — a test, a command, or a minimal reproduction on a fixed revision — and anything not executed is labeled as unverified.

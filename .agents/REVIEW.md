# Review Guide

Review the requested candidate and follow the relevant [technical scope](../docs/README.md#technical-scope). Bind a PR review to its base and head. Review the full merge diff by default. If the request narrows the scope, identify the subset reviewed. Count the same code and trigger once when summarizing related PRs.

## Change Intent

Use every row that applies to the actual diff. The title describes the author's intent. A label mismatch alone generally needs no action.

| Intent | Review question |
| --- | --- |
| Feature | Which entry point exposes the capability? Check enabling conditions, defaults, existing inputs and failure behavior. |
| Fix | Which input or state triggers the defect? Would the verification expose the original failure and distinguish the corrected behavior? |
| Refactor | Which responsibilities moved? Compare callers, return values, errors, ordering and resource ownership on the affected paths before and after. |
| Chore, CI or build | What maintenance action, trigger or artifact changes? For a new gate, check a valid case, a rejection and the events that actually run it. |
| Documentation | Check wording and links locally. For capability claims, verify the source. For operator instructions, trace prerequisites, commands and resulting state. |
| Dependencies | Why does the consumer need this change? Inspect manifest and lock changes, features, targets and build prerequisites for the affected artifact. |

## Correctness and Simplification

Trace a claimed guarantee to the point where it takes effect. Inspect the implementation, callers, tests and relevant CI conditions. For a test named end-to-end, identify its actual entry point and assertion. For a running-job metric, check whether executions that bypass the semaphore are included.

In both local and PR reviews, identify who uses new code and what would change if it were removed. For repeated state, find its writers, readers and invalidation paths. For polling or retries, identify what can make progress, what waits when idle and what stops the work. Before suggesting removal, account for cleanup on early return, platform branches, serialized fields and external consumers. A thin guard may own the only permit release.

## Independent Review

For substantive changes across crates, external contracts, scheduling, storage, process lifecycles or governance, the coordinator owns one review cycle when delegation is authorized and available. For implementation, designate one writer for the patch and its corrections. A review-only task has no writer and ends with findings.

Give both reviewers the request, the behavior to preserve, the authorized scope, the same candidate and the checks actually run. Identify a committed candidate by base and head, or a local one by HEAD and a content digest of the in-scope patch, including relevant new files. Start each reviewer with independent context. They may work in parallel and return findings without editing.

| Reviewer | Question to answer |
| --- | --- |
| Correctness | Which caller, input or failure path would contradict the promised result? Trace it to the observable effect and identify what the tests exercise. |
| Simplification | Which responsibility, state or branch could be removed while preserving the contract? Check callers and cleanup paths before proposing the smaller change. |

When delegation is unavailable, report the checks actually performed and the missing independent review.

## Reporting Findings

Give the purpose and scope, assess the approach, then report findings and validation limits. For each finding, identify the location, reachable trigger, impact, supporting evidence and smallest correction. For a finding in prerequisite code, explain how the current feature triggers or amplifies the issue, or identify it as inherited if it occurs independently. Point to the caller or commit that supports that attribution.

Pin each verdict to the exact head SHA reviewed. Any later push to the branch voids the verdict: re-review the new head before reusing its findings or approval. Verify behavior claims by execution — run the failing command, the test, or a minimal reproduction on a fixed revision, and record the observed result. A claim the review cannot execute must be labeled as unverified. Attribute every finding as introduced by this change, amplified by it, pre-existing on the base, or visible only in combination with other changes; the attribution decides who owns the fix.

- Recommend blocking for a concrete defect or a broken commitment. Base severity on reachability and impact.
- For an evidence gap, state which promise remains unverified and why that matters. The maintainer decides whether further evidence is needed.
- Local reviews may group safe, optional simplifications. In public reviews, comment when the benefit is concrete, such as removing divergent state, repeated writes or a cleanup path that callers can miss. Omit style preferences. A reachable idle loop that consumes resources is a correctness finding when its impact is established.

If there are no actionable findings, say so and identify material gaps.

## Corrections and Follow-Up Review

The coordinator consolidates findings. The implementer marks each as “fixed,” “no change needed” with evidence, or “out of scope; follow up separately.” A product behavior issue does not automatically authorize expanding a governance task. After corrections, self-review the complete final diff again. The original reviewers verify closure and adjacent effects; substantive structural or contract changes require renewed review of affected areas. Changes made after review invalidate the previous approval for those changes. Avoid unproductive cycles: follow-up review should be driven by actual edits, unresolved findings, or new risks.

When commits are authorized, the coordinator states each commit's purpose, title, files/hunks, dependency order, and validation evidence. The correctness reviewer checks that intermediate states remain complete; the simplification reviewer checks for excessive fragmentation or mixed purposes. The sole implementer performs Git writes and verifies the staged candidate and final tree under the [contribution guide](../CONTRIBUTING.md).

## Completion Criteria

All required fixes within scope are closed; significant disagreements have evidence-backed dispositions; necessary checks pass or specific reasons for non-completion are recorded; and documentation, examples, and checks match the final changes. Assess each task requirement rather than substituting “it compiles” or “the reviewer found no issues.” The final record includes changed scope, validation and limitations, finding dispositions, follow-up items, and separate local and remote delivery states.

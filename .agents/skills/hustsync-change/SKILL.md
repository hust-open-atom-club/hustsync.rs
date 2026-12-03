---
name: hustsync-change
description: Investigate or implement substantive hustsync.rs changes affecting behavior, architecture, dependencies, tooling or operator guidance. Use for scoped diagnosis or authorized implementation, not routine wording/link fixes, Git status queries, or standalone review requests.
---

# HustSync Change

Resolve the requested behavior or architecture question using the actual owner and call path. Keep one workflow for the task; the review phase belongs to that workflow, not a second implementation loop.

## Select the Mode and References

An investigation-only request stays read-only and returns evidence and open decisions. An implementation request authorizes changes within its stated scope; a proposed fix discovered during investigation does not. Skill selection grants no permission to commit, push, create a PR, deploy, or start additional agents.

Select the applicable [technical scope](../../../docs/README.md#technical-scope) and read only the linked sections needed for the task. Use the [development guide](../../../CONTRIBUTING.md#from-problem-to-review) to frame the outcome and the behavior to preserve.

Trace the request from its entry point to the state owner, result and failure path. For configuration, distinguish loading and validation from the runtime consumer and reload scope. In investigation mode, report source-backed findings, open decisions and evidence limits.

For authorized implementation, complete author self-review and the relevant [validation](../../../CONTRIBUTING.md#choose-the-smallest-sufficient-validation-set). Use the [review and correction workflow](../../REVIEW.md) to close findings within the same task. Report the actual candidate, checks, limitations and delivery state.

---
name: hustsync-review
description: Review a proposed or existing hustsync.rs change when the user requests code or contract review, or the task requires an independent review phase. Read-only by default. Use direct handling for author self-review, routine wording edits and Git status queries.
---

# HustSync Review

Review the requested candidate against its behavior contract and actual implementation. Stay in the review phase of the existing task; do not launch another implementation workflow or recursively restart this review.

## Bind the Review

Identify the baseline and the requested candidate:

- For a staged review, inspect the index against HEAD with `git diff --cached`. For unstaged tracked changes, inspect the worktree against the index with `git diff`. Include relevant untracked files when the requested scope covers them.
- For a whole-worktree review, include staged, unstaged and relevant untracked content.
- For a commit or branch, establish the requested parent or merge base and head. For a proposal, identify the design assumptions that can be assessed before implementation.

Read supporting source from the candidate being reviewed. If checks run against a different tree, identify the extra or missing changes and qualify the result.

Apply the [shared review guide](../../REVIEW.md) and open only the affected [technical scope](../../../docs/README.md#technical-scope). Report the actual review scope and independence. Follow the guide's publication threshold for public reviews.

Return findings to the requester or, during implementation, to the designated writer. Review authority covers inspection and reporting within the requested scope. Repairs, Git writes, public comments and delegation require the corresponding authorization.

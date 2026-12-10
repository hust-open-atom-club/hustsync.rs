# Development Documentation

- [Architecture and implementation constraints](ARCHITECTURE.md): crate boundaries, behavior owners, state, and lifecycle.
- [Compatibility contracts](COMPATIBILITY.md): external interfaces, upstream baseline, fixtures, and evidence limits.
- [Contribution guide](../CONTRIBUTING.md): selecting validation, reporting results, and splitting commits.
- [Agent entry point](../AGENTS.md) and [review workflow](../.agents/REVIEW.md): task-specific reading and the correction cycle.
- [Repository skills](SKILLS.md): discovery, invocation boundaries, and behavioral validation cases.
- [User guides](guide/get_started.md): operational guides and configuration reference.
- [Configuration examples](example/): check paths, mirror sources, and the runtime environment before use; these are not deployment certification.
- [Docker guide](guide/docker.md): running mirror syncs inside containers.
- [Snapshot guide](guide/snapshot.md): verifying ZFS datasets before syncing.
- [Cgroup guide](guide/cgroup.md): per-job memory limits, leftover cleanup and OOM detection.

## Technical Scope

Start with the row that describes the changed behavior. Expand when a caller, external contract or failure path crosses into another row.

| Surface | Where to look and what to establish |
| --- | --- |
| Crates and dependencies | [Dependency boundaries](ARCHITECTURE.md#crate-dependency-boundaries). Identify the consumer and whether the edge is a runtime, dev, build, optional or target-specific dependency. |
| Worker scheduling, storage, reload and recovery | [State owners](ARCHITECTURE.md#ownership-and-state) and [recovery](ARCHITECTURE.md#startup-reload-and-failure). Identify who owns each state, including during replacement or partial failure. |
| Commands, Providers and Hooks | [Command path](ARCHITECTURE.md#commands-execution-and-reporting) and [cleanup](ARCHITECTURE.md#concurrency-retries-and-cleanup). Establish what was acknowledged, who awaits exit and when resources can be reused. |
| HTTP/JSON, TOML, CLI, environment and upstream parity | [External contracts](COMPATIBILITY.md#external-contracts-and-current-scope) and [fixture provenance](COMPATIBILITY.md#fixture-provenance-and-evidence-limits). Trace input through validation and defaults to its consumer. For a parity claim, identify the upstream baseline. |
| Metrics, alerts and dashboards | Trace the measured event to its [state owner](ARCHITECTURE.md#ownership-and-state), exporter and query. Check units, attempt versus whole-run semantics, and whether aggregation preserves mirror and Worker identity. |
| Builds, services and platform claims | Check [platform limitations](COMPATIBILITY.md#intentional-differences-missing-features-and-unverified-claims) and [validation scope](../CONTRIBUTING.md#choose-the-smallest-sufficient-validation-set). Match build, startup and shutdown claims to the target, prerequisites and entry point actually exercised. |

## How to Read These Specifications

The initial source, manifest, test, and CI review for these documents used `decee897b1306d65016bdafcad744eeb75e0041a`. Later changes must update affected sections. “Current implementation” means verified by reading the source, not that behavioral tests ran during this documentation work.

- **Verified behavior** requires a specific revision, command, result, and environment. An existing test file only identifies intended coverage.
- **Current implementation** describes behavior traceable to source; runtime and platform evidence must be reported separately.
- **Constraint** is an accepted requirement for changes. It does not establish that all existing implementations satisfy it.
- **Open item** lacks sufficient evidence or awaits a decision or implementation. Do not present it as a supported capability.

Architecture documents retain durable boundaries and failure semantics; complete field lists, signatures, and local algorithms belong in source/API comments. Keep task progress, review findings, and validation records in contribution reports or PRs rather than creating duplicate specifications. The root README provides a quick entry point. Maintain project documentation in English; parallel bilingual copies are not required.

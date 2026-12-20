# Active plans and task lists

| Plan | Purpose |
| --- | --- |
| [Replication roadmap](replication.md) | Product direction, next direct/journal work and implementation record |
| [Native direct delivery](native-direct.md) | Assignable work, dependencies, acceptance tests and future writer boundary |
| [Patroni failover](patroni.md) | Agent assignments and qualification criteria for leader-only publication, slot continuity and shared-storage fencing |
| [Asynchronous Iceberg publication](async-publication.md) | Compare continuous CDC with delayed direct and journaled publication against a five-minute freshness target |
| [Release gates](release.md) | Current beta candidate, pass/fail evidence and remaining release checks |
| [Security roadmap](security.md) | Privilege, credential, data-access and retention follow-up |
| [Direct write-path plan](direct-write-path.md) | Proposed conversion/typed-write investigations; no new interface selected |

Maintain active implementation checklists here, with descriptive topic names. Add a new plan to this index and link it from the relevant design or guide. Keep experimental proposals separate from shipped behavior, and point checked items to evidence. Do not copy the same open task into several roadmaps; link to its owning plan.

Historical checklists and completed investigations belong in [the archive](../archive/README.md). Their open boxes record historical scope and do not set current priorities. Compact results and the raw archive index live in [evidence](../evidence/README.md). Repository guidance is in [AGENTS.md](../../AGENTS.md).

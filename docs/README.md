# Documentation

## Start here

| You want to… | Read |
| --- | --- |
| Mirror tables on one PostgreSQL instance | [Managed direct setup](guides/managed-direct.md) |
| Install the packaged beta | [Installer guide](../deploy/install/README.md) and [compatibility contract](../deploy/install/COMPATIBILITY.md) |
| Test stock pg_lake 3.6 in development | [Reader setup](guides/managed-direct.md#stock-pg_lake-development-option), [live monitoring](guides/native-pressure.md#long-running-reader-transactions) and [recovery evidence](qualification/stock-development.md#recovery-and-live-reader-monitoring) |
| Understand journaled versus direct publication | [Publication contracts](design/direct-publication.md) |
| Operate, monitor or recover a subscription | [Operations](guides/operations.md) and [upgrade/rollback](guides/upgrade-and-rollback.md) |
| Find what to implement next | [Active plans and task lists](roadmap/README.md) |
| Decide whether a candidate is releasable | [Release gates](roadmap/release.md) |

## Browse by purpose

| Section | What belongs here |
| --- | --- |
| [Guides](guides/README.md) | Current operating procedures and support boundaries |
| [Design](design/README.md) | Architecture, transaction/acknowledgement contracts and optional modes |
| [Performance](performance/README.md) | Measurements, tuning experiments, sizing and failed load envelopes |
| [Qualification](qualification/README.md) | Exact-candidate correctness, recovery and release reports |
| [Roadmap](roadmap/README.md) | Active implementation plans, security follow-up and release checklists |
| [Archive](archive/README.md) | Historical milestones, investigations and superseded plans |
| [Evidence](evidence/README.md) | Compact result/provenance summaries and the raw archive index |

Fresh standalone Iceberg subscriptions select managed native direct by default. Journaled publication is an explicit mode for local or remote sources. The release gates track qualification for the actual installable candidate.

For a new document, choose the owning section and add a link to its index. Keep active TODO-style plans in `roadmap/`. Preserve historical provenance when moving authored documents. Follow the [evidence retention policy](evidence/README.md) for summaries and raw archives. See [repository guidance](../AGENTS.md).

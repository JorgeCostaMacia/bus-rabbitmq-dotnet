# bus-rabbitmq-dotnet — working in this repo

The RabbitMQ transport of the `JorgeCostaMacia.Bus` contracts — the concrete command/event bus over the official RabbitMQ.Client (v7, async), its Quartz-backed delayed retry and its health check — shipped on NuGet under `JorgeCostaMacia.Bus.RabbitMQ.*`. The contracts live in [bus-dotnet](https://github.com/JorgeCostaMacia/bus-dotnet) and the other transport in [bus-kafka-dotnet](https://github.com/JorgeCostaMacia/bus-kafka-dotnet); each releases on its own, so a patch here republishes neither.

## Features start with a plan

Every `feat` and every breaking change starts with an OpenSpec change (`/create-plan` or `/openspec-propose`): specs and a `plan.md`, which a person approves before any code. Each run of `/implement-plan-phase` or `/openspec-apply-change` implements one phase in its own pull request, and the last phase archives the change. Fixes, chores and dependency updates do not need a plan. OpenSpec's skills live on each machine, not in the repository: on a new machine, run `openspec init --tools claude --scope global` once, and `openspec update` after each CLI update.

## Layout

- `src/<Package>/` — one package per folder: `JorgeCostaMacia.Bus.RabbitMQ` (the transport), `.RabbitMQ.Retry.Quartz` and `.RabbitMQ.HealthChecks` (its satellites). `test/<Package>.Tests/` — its tests, plus `<Package>.IntegrationTests/` where a suite needs the real broker or store. `assets/` — icons + social preview.
- **Internal visibility**: each project grants `InternalsVisibleTo` to its matching `.Tests`; the transport additionally grants it to its own satellites (and their `.Tests`) — deliberate, since the satellites extend the transport's internal seam and version in lockstep with it, in this repo.
- **3-tier `Directory.Build.props`**: **root** (repo identity + the single lockstep `VersionPrefix`; TFMs `net10.0;net11.0`; ImplicitUsings, Nullable, AnalysisLevel, EnforceCodeStyleInBuild, TreatWarningsAsErrors, the NuGet audit; `IsPackable` false by default) → **`src/`** (`IsPackable` true, package-output: icon / readme / license, SourceLink, symbols, `GenerateDocumentationFile`, pack of LICENSE/COPYRIGHT/icon/README) → **`test/`** (test settings). Each `src` csproj declares **only** `Description` / `PackageTags`, its `InternalsVisibleTo` and its references; everything else is inherited.

## Architecture — a concrete transport over agnostic contracts (locked)

- **Concrete-first**: the command/event distinction is defined here, not in the contracts — `Bus.RabbitMQ` ships `Command` / `Event` abstract records (implementing the contracts' message interfaces; `Event` also `IDomainEvent`), `CommandHandler<T>` / `EventSubscriber<T>` bases (`: IHandler<T, …Context<T>>`) and `IBus : ISenderBus<Command>, ISenderBatchBus<Command>, IPublisherBus<Event>, IPublisherBatchBus<Event>`. The other transport mirrors the same simple names in its own namespace, so moving a service between transports is swapping a `global using`.
- **No requester, no query bus** — request/response is not part of the bus.
- **Ordering is a non-concern by design**: each consumer decides how it resolves conflicts — typically by a version its data carries, applied only when newer. `ITracedMessage.AggregateOccurredAt` can serve as that order. `AggregateId` is domain/tracing metadata, **not** a partition key.
- **MassTransit** stays out of the bus.

## Dependencies

- **On the contracts and on DDD**: `JorgeCostaMacia.Bus` (bus-dotnet) and `JorgeCostaMacia.DDD.DomainEvent` (ddd-dotnet — `Event` implements `IDomainEvent`) are **published** packages, pinned in `Directory.Packages.props` like any third-party one. Never a `ProjectReference` across repos. A new contracts version reaches this transport only when its reference is bumped here and the transport releases; one it does not need, it never takes.
- **Intra-repo**, the satellites → the transport: **`ProjectReference`** (lockstep; pack emits the nuspec `<dependency>` at the shared version).
- **The RabbitMQ client**: `RabbitMQ.Client` 7.3 — third-party `PackageReference`, versioned in `Directory.Packages.props`. 7.2 and older get no security fixes. `ConnectionConfiguration` builds the `ConnectionFactory` from `HostName` with its own `SslOption` (`ServerName` = the host), never from a `Uri` or endpoints, so 7.3's TLS changes to those paths do not reach it. 7.3 adds four abstract `BasicPublishAsync` members to `IChannel` (a body owner, a `ReadOnlySequence` body): the producer uses none of them, and the test double `ChannelFake` implements them as unsupported.
- **Quartz 4** (`Quartz*` 4.9.2), which ships a `net10.0` and a `net11.0` asset since 4.8. The application configures Quartz and its store; `.Retry.Quartz` only plugs its job and scheduler in, so the Quartz version here is the floor of every store the retries park in. A Quartz upgrade that adds a **required** column is therefore a breaking change of these packages, and its `BREAKING CHANGE:` paragraph names the migration scripts. The breaking changes of Quartz 4.0 as they land here: `IJob.Execute` takes a `CancellationToken` and returns `ValueTask`; `ScheduleJob` / `AddJob` replaced the `replace` bool with `ScheduleJobOptions` / `AddJobOptions` (`…Options.Replacing`); the matchers moved from `Quartz.Impl.Matchers` to `Quartz`; `StdSchedulerFactory` is gone, replaced by `QuartzSchedulerBuilder.Create().UseProperties(…).Build()`; `IPersistentStoreBuilder.UseProperties` became `ConfigureStore(options => options.StoreJobDataAsStrings = true)`; and `IJobExecutionContext` lost `Get` / `Put` (use `MergedJobDataMap`) and gained `RetryAttempt`.
- **Quartz 4.9 adds two required columns to `fired_triggers`** (Quartz's `database/migrations/4.9/add_fired_trigger_occurrence_postgres.sql`): a 4.9 node refuses to start without them and a 4.8 node never names them, so every store is migrated while the old nodes are up and the nodes roll after. A store with `UseExecutionHistory()` (quartz-dotnet's `WithPostgresDefaults` turns it on) also needs `add_trigger_status_postgres.sql` and `add_execution_due_delay_origin_postgres.sql`. 4.8 changes no API and no schema; the behaviour changes of 4.8 and 4.9 (a clean shutdown deletes the node's scheduler-state row, a recovered firing runs at its original time, disposing a container shuts down its schedulers) are in Quartz's migration guide and in quartz-dotnet's AGENTS.md. Before them, **Quartz 4.7 validates one more nullable column, `TRIGGERS.FIXED_DELAY`** (Quartz's `database/migrations/4.7/add_trigger_fixed_delay`): every store is migrated first — a worker that only parks retries included, since parking writes `TRIGGERS` — and the nodes roll after.
- **The Quartz 4 schema is validated on start and is not the 3.x one** — it adds `QRTZ_PAUSED_JOB_GRPS` and new columns (`RETRY_POLICY`, `RETRY_ATTEMPT`, `PREFERRED_NODE`), so a 3.x schema fails `ValidateSchema` at startup. Quartz 4 embeds the DDL per provider, so the integration fixtures no longer carry a hand-written copy of `tables_postgres.sql`: the test store calls **`store.ProvisionSchema()`** and Quartz creates whatever is missing. It only ever *creates* — it is not an upgrade, so a **live** 3.x database still needs `database/migrations/4.0/schema_30_to_40_upgrade_postgres.sql` run before the fleet starts on Quartz 4. Quartz 4.6 validates three more nullable columns (`SCHEDULER_STATE.QUARTZ_VERSION`, `FIRED_TRIGGERS.INTERRUPT_REQUESTED_TIME`, `TRIGGERS.MISFIRE_THRESHOLD`, from `database/migrations/4.6`): a live store is migrated before any 4.6 node starts, a worker that only parks retries included, since parking writes `TRIGGERS`. A 4.5 node never names them, so the migration can run first and the nodes roll after. 4.6.1 and 4.6.2 change no API and no schema; since 4.6.1 a scheduler start no longer resets a declared trigger's fire count, a retry pending at shutdown or a pause an operator set.

## Targets & stack

- TFMs: **`net10.0;net11.0`**, the .NET versions that Microsoft supports, built from the same source. Quartz ships a `net10.0` and a `net11.0` asset (since 4.8; no net8/net9), so each target references its own. **Each target references the packages of its own .NET**: the `Microsoft.Extensions.*` packages are 10.x for `net10.0` and 11.x for `net11.0`, so each build compiles and tests against what an application on that .NET loads. The versions of `Directory.Packages.props` are those of the newest target, and the 10.x ones are in its `Condition="'$(TargetFramework)' == 'net10.0'"` block, which goes when `net10.0` goes; a package in it is in both blocks. Dependabot proposes no major of them: a new major comes with its new target. **No per-TFM conditional** (`#if NET11_0_OR_GREATER`): add one only when an API of the newer runtime is worth it, and say why.
- Tests: **xUnit v4 (the `xunit.v3` package, 4.x) on Microsoft.Testing.Platform v2 (MTP)** — test projects are `OutputType=Exe`, `dotnet test` runs MTP because the root **`global.json`** opts in, and `xunit.runner.visualstudio` is referenced for IDE discovery, as `testing-dotnet` sets up. Running them needs the **.NET 11 SDK**, which builds both targets, the **.NET 10 runtime** for the `net10.0` run, and **Docker** for the integration suites.
- Source is **UTF-8 without BOM** (`.editorconfig` `charset = utf-8`). camelCase locals, PascalCase types, I-prefixed interfaces. Copyright year stays **2023** (deliberate — don't bump).
- **Explicit types everywhere — spell the type out.** Never `var`, never target-typed `new()`, never collection expressions `[]`: write `new Foo(...)`, `new byte[] { ... }`, `new List<T> { ... }`, `Array.Empty<T>()`. The `.editorconfig` sets all three to explicit, but only `var` is analyzer-enforced — the analyzer never reports the implicit forms. The build (`dotnet-build-nuget` from github-workflows) guards target-typed `new(` and implicit `new[]` with a **grep step** that fails the build, and collection expressions `[…]` with a second one (`code-style-dotnet`'s pattern: attributes, indexers, array types and list patterns never match it). Do not introduce any of them.

## Dependencies — Central Package Management

Third-party **and** the cross-repo `JorgeCostaMacia.*` versions are centralized in **`Directory.Packages.props`** (`ManagePackageVersionsCentrally=true`): add/bump as `<PackageVersion>`, reference in csproj **without** a `Version`. Intra-repo `Bus.RabbitMQ.*` deps are `ProjectReference`, not managed by CPM.

**The strict gates are on**: `TreatWarningsAsErrors` and the NuGet vulnerability audit on every restore (direct and transitive, every severity), so any warning — an advisory included — fails the build. The fix is a version bump or a transitive override in CPM, never `NoWarn`. A third-party version lands once it is three days old, a security fix the day it ships (see `build-dotnet`). The root `nuget.config` clears every inherited source and keeps nuget.org alone: this library consumes nothing else, and an inherited second source would raise `NU1507`. It is **deny-read** for agents — hand changes to it to the user.

## CI / publishing

The workflows call the reusable ones of [github-workflows](https://github.com/JorgeCostaMacia/github-workflows) (`@v4`). `pull-request.yml` checks the title and the description of every pull request to `main` and to `release/<major>.x` with `github-pull-request` (a Conventional Commit title, and a breaking change marked in both), again on every edit. `pull-request-code.yml` runs `dotnet-build-nuget` (the explicit-types and collection-expression greps, build, the `dotnet format` check, test, pack — no publish) only when the code changes. `release.yml` runs on each push to `main` and to `release/<major>.x`: `github-release-please` keeps the release pull request up to date with the token of the App `jorgecostamacia-release` (environment `release`), so the release pull request runs its checks; then `dotnet-build-nuget` builds again, from the commit of the release when the run created one, and the `publish` job pushes the `nuget` artifact to nuget.org with Trusted Publishing (`NuGet/login`, OIDC). A merge that makes no release publishes the prerelease `X.Y.Z-dev.<run>`; the merge of the release pull request creates the tag `vX.Y.Z` and its GitHub Release, and publishes `X.Y.Z`. The publish job stays here because the nuget.org policy names this repo's `release.yml`. It runs in the **`nuget` environment**: it accepts only `main` and `release/*.x`, each publish shows under Deployments, and the nuget.org Trusted Publishing policy names it, so a token minted outside it cannot publish. Merging is the approval to publish: the environment asks for no second one.

The actions that `release.yml` uses directly (`actions/download-artifact`, `NuGet/login`) are pinned by commit SHA, with the version as a comment, and the repository setting requires it. `.github/dependabot.yml` proposes the updates of the actions (`ci(deps)`) and of `Directory.Packages.props` (`fix(deps)`, which reaches consumers, so it makes a release) to `main`. The packages that only the tests use (`xunit*`, `Testcontainers*`, `Npgsql`) come in a group of their own, and their pull request is retitled `build(deps)`, which makes no release, before the merge, with a 3-day wait, like the package age of `build-dotnet`.

## Branching & releases — git-workflow

This repository follows the **`git-workflow` skill** of [agent-harness](https://github.com/JorgeCostaMacia/agent-harness) for every branch, pull request, release and tag — never improvise. Every change enters `main` through a pull request, squashed; nothing is committed to it directly, and the ruleset of `main` enforces it.

- A change → a branch from `main` with a flat name (`<name>-<YYYYMMDDHHmm>`) → a pull request to `main` whose title is a Conventional Commit, because the squash turns it into the commit on `main`. The title sets the version: a breaking change is a major, a `feat` a minor, a `fix`, `perf` or `revert` a patch, and the other types make no release.
- Release → release-please keeps the pull request `chore(main): release X.Y.Z`, with the bump of the **single** `VersionPrefix` in the root `Directory.Build.props` (all packages version in lockstep) and the `CHANGELOG.md` entry. The person merges it when they want a release; the run creates the tag and the Release and publishes the packages. Nobody bumps the version by hand.
- A fix for an old major → `release/<major>.x`, as `git-workflow` says.
- The agent never pushes to `main`, never merges a pull request unless the person asks for that merge, never creates a tag, and gives the person the push command when a push is denied.

## Git etiquette

- Commit under **your own identity** — don't hardcode anyone's name/email.
- Keep history clean — **no** `Co-Authored-By` / AI-assistant trailers in commits or messages.
- Commit messages and pull request titles follow the `git-commit` skill (Conventional Commits).
- Permissions: `.claude/settings.json` is a copy of [agent-settings](https://github.com/JorgeCostaMacia/agent-settings). It asks before a push, so the agent does every local step and gives the person the push command.

## Relevant skills

Skills that apply to this repo — let them trigger, or invoke explicitly. The first group is from `jorgecostamacia-code-skills` ([code-harness](https://github.com/JorgeCostaMacia/code-harness): each `-dotnet` skill brings the generic one it realizes) and `jorgecostamacia-agent-skills` ([agent-harness](https://github.com/JorgeCostaMacia/agent-harness): git, planning and writing); the rest from `dotnet-agent-skills` (the `dotnet/skills` marketplace).

A skill listed here but missing on this machine is one command away: `claude plugin marketplace add JorgeCostaMacia/code-harness` (or `JorgeCostaMacia/agent-harness`, `dotnet/skills`) once, then `claude plugin install <plugin>@<marketplace>` (for example `bus@jorgecostamacia-code-skills`, `git@jorgecostamacia-agent-skills`).

- **`bus-dotnet`** (with **`messaging`**) — how services use this transport: the `Command`/`Event` records and their two constructors, thin handlers and subscribers, `Send`/`Publish` with the incoming transport, the retry ladder with `ValidationException` excluded, retries scheduled in Quartz and run by a separate jobs worker, the route and handler naming, the producer and consumer maps. A change here is a change in what that skill describes: keep the two in step.
- **`bus-rabbitmq-dotnet`** — the decisions on top of this transport: a direct exchange per command and a fanout per event, one queue per handler or subscriber named after its route, the topology declared by the services at startup, commands sent mandatory, the prefetch as a buffer and the service instances as the parallelism, the park queues, one broker user per service.
- **`logging-dotnet`** (with **`logging`**) — the logging style the transport's logger follows: fixed messages, every variable value through the log context, correlation in every scope.
- **`code-style-dotnet`** — how the C# is written: explicit types, the 120-column width with declarations and constructions vertical, comments wrapped too, the gates.
- **`build-dotnet`** — the three-tier `Directory.Build.props`, the single `VersionPrefix`, CPM, the three-day package age, the NuGet audit as a build gate, the library's packing metadata, and the `nuget.config` base.
- **`testing-dotnet`** (with **`testing`**) — xUnit v4 (the `xunit.v3` package) on Microsoft.Testing.Platform, the test project layout, `TestContext.Current.CancellationToken`, Testcontainers fixtures (RabbitMQ, Postgres).
- **`ddd`** — domain events: the `IDomainEvent` marker crossing into the transport's `Event` is this repo's core concept.
- **`clean-architecture`** / **`solid`** — the bus as the messaging Infrastructure/Presentation seam (consumers are driving adapters), and design review of the public surface.
- **`git-workflow`** — all branch, pull request, release and tag work.
- **`git-commit`** / **`create-pull-request`** — commit messages and pull request bodies.
- **`markdown`** — how every `.md` here is written, the package READMEs included: one paragraph per line, never wrapped by hand.
- **`dotnet`** — C# language server + general .NET development.
- **`dotnet-msbuild`** — `Directory.Build.props`, project-file quality, CPM.
- **`dotnet-nuget`** — dependency management.
- **`dotnet-test`** / **`dotnet-test-migration`** — tests; the xUnit v4 / MTP v2 setup.
- **`dotnet-upgrade`** — target-framework migrations.

Not relevant to this repo (skip): `bus-kafka-dotnet` (the Kafka decisions), `validation-dotnet`, `ddd-dotnet`, `efcore-dotnet` (no FluentValidation, value objects or EF here — messages are primitive DTO contracts; boundary validation is the consuming app's job), `clean-architecture-dotnet`, `dotnet-aspnetcore` (that's http-dotnet), `dotnet-ai`, `dotnet-maui`, `dotnet-blazor`, `dotnet-data`, `dotnet-template-engine`, `dotnet11`, `dotnet-diag`, `dotnet-advanced`.

## Build & test

```bash
dotnet format bus-rabbitmq-dotnet.slnx                  # apply .editorconfig (using order, whitespace) — run before committing
dotnet build  bus-rabbitmq-dotnet.slnx -c Release
dotnet test   bus-rabbitmq-dotnet.slnx -c Release       # MTP v2 via global.json (needs the .NET 11 SDK, the .NET 10 runtime and Docker); --logger is VSTest-only (MTP0001)
dotnet pack   bus-rabbitmq-dotnet.slnx -c Release        # packs all packable; tests are IsPackable=false
```

The integration suites (RabbitMQ and Postgres via Testcontainers) are the slow ones and need **Docker running locally**: without a daemon `dotnet test` fails there rather than skipping.

Run **`dotnet format` before committing** — it applies the `.editorconfig` (using ordering, whitespace, line endings), the CLI equivalent of Visual Studio's *Code Cleanup*, and it is the normalizer for a `.cs` a shell tool wrote with LF. The build checks it with `dotnet format --verify-no-changes --no-restore`: the solution is clean, so the check only ever fails on what the push itself brought. `.gitattributes` checks `*.cs` out as CRLF (`eol=crlf`), so the Linux runner sees what the `.editorconfig` requires.

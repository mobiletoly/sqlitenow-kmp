# Proportionate Oversqlite validation

## Release selection

Starting with SQLiteNow 0.21.0, use the [release procedure](../HOW_TO_PUBLISH.md) for publication. Main CI and affected compatibility checks decide readiness. For the 0.21.0 cutover retain the pinned Go contract check, 24 mixed-generation cases on durable PostgreSQL 17.11 and the three returning-device journeys. Preserve results for matching inputs. An unresolved defect affecting shipped behavior blocks the candidate. The historical full-profile matrix and timing campaign remain available for deep qualification. Completing every historical receipt, changing the schedule, and proving a performance budget are outside the publication gate.


This runbook defines the owner-authorized maintenance policy for SQLiteNow and
Go-Oversync. Lane selection is manual and reviewer-confirmed. It does not accept a
product candidate, replace independent review, or authorize delivery. The ignored
paired protocol and convergent-sync specifications carry matching amendments;
historical campaign records retain their original requirements and results.

## Work-slice completion on fresh databases

The 2026-10-14 owner-authorized completion profile permits database recreation on both server and clients. Older-format migration and table-retirement compatibility journeys are outside this profile; preserve their failed attempts and historical requirements without reporting the broader suite as passing. No migration or dual-format compatibility implementation is required. New-format reopen/restart/replay, pending intent, cancellation, hard bounds and cleanup remain mandatory.

The work-slice amendment in the paired specifications names the required client, corpus, platform, Swift, live, load and resource lanes. Refresh invalidated leaves and independently mandatory aggregates. For future approved-profile candidates, full load follows measured structural correction and the verified1/1,5/5,10/10,25/25-user/concurrency ladder under240/240/240/300s phase caps and the shared load-sequence prerequisite/lease/cleanup contract. Former50/100 current proof requirements are retired, not subsumed. Delivery and downstream database recreation require separate authorization.

### Reservation remediation and retained-database audit (2026-10-15)

The owner-authorized remediation profile fixes stable reservation bases for Go settlement and Kotlin automatic/explicit conflict resolution. Temporary buffers from returned HTTP/previous slice scopes may be retired at the safe settlement boundary; frozen inputs, current host copies, statements and retained database workspace remain charged. Keep public APIs, numeric defaults, work weights, hard limits and wire unchanged.

The remediation ledger is `../go-oversync/.artifacts/review-remediation-20261015/ledger.md`; it overlays the preserved original baselines and failed attempts. Required fresh evidence includes Go eight-table125-row/upload40 completion at targets1/8/17/default plus default1000, Kotlin common64-row4096-entry conflict cases at all targets and JVM2000-row self-FK automatic/explicit cases at target1/default limits, affected cancellation/live/Swift paths, owning/race checks, and the comprehensive command under its existing240-second wrapper. Execute the ten previously misclassified snapshot leaves: three each macOS/iOS/browser and one Node. Native framework pass totals must be reported separately from opt-in bodies that returned without executing; a successful framework testcase is not body-execution evidence.

Retain fresh synthetic writer/follower SQLite files for Go/Kotlin at default/1 across ten125-key update/delete/sync/reinsert cycles, one rebuild and cancellation/reopen/recovery. Census every `_sync_*` table, inspect closed copies read-only (integrity/FKs, row and counter reconciliation, relationships/checkpoints), and separate logical state from pages/free pages/database/WAL sizes. Preserve SQL reports and isolated PostgreSQL replay/retention relationships before cleanup. No VACUUM or manual internal-row cleanup. Unexplained accumulation blocks completion.

**Historical2026-10-15 remediation requirement (superseded prospectively by the2026-10-26 short-entry profile):** Reuse unaffected snapshot/resource and measured performance evidence with dependency justification. The original campaign required the100-user/50-concurrency acceptance after its50-user rehearsal. Its receipts keep those claims; future approved-profile candidates require the complete1/5/10/25 ladder instead, then independent evidence review. Failed attempts remain retained; diagnose before retrying. Delivery remains separately authorized.

## Current replay workload roster

The owner retired the 50,000-row replay workloads on 2026-10-04. Active mock,
live, memory and platform replay tests cover 1,000 and 10,000 rows at name-field
widths of 16 and 1,024 characters. Use these four configurations when selecting
current replay validation. Larger-volume reintroduction needs a new owner request.

Historical 50K requirements, timeouts and receipts retain their original meaning.
Their preservation does not schedule a current 50K run or grant qualification
credit for its removal. Other governing correctness and qualification requirements
remain in effect. A charging budget of 50,000 work units is independent of row
volume and remains unchanged.

## Choose the gate before choosing commands

| Profile | Required evidence |
| --- | --- |
| Development | Exact regression and adjacent invariants; deterministic races and cancellation where relevant. |
| Maintenance candidate | Affected owning packages, supported platform scenarios and live boundaries, with documented reuse of unaffected evidence. |
| Initial protocol qualification / release | The complete expressly required matrix, including heavy, transport, Swift, supported database versions, generated consumers and packaging. |

Maintenance means a bounded correction or consumer change under an existing
accepted contract. A new wire or persistence format, changed safety/boundedness
contract, or supported-runtime boundary requires its own accepted qualification
profile; it cannot be classified as routine maintenance to bypass the full matrix.
Implementation, candidate qualification, independent review, owner acceptance and
release are separate gates. An owner-approved maintenance exception is prospective:
it never relabels old source-revision evidence as a current pass.

Changes to Oversqlite `commonMain` require
`./gradlew :library-oversqlite:compileCommonMainKotlinMetadata` before runtime
qualification, including the Development profile. JVM/Android compilation can
resolve platform members that are absent from the common API, so their tests do
not replace this check. For shared SQLite async API changes, also compile the
affected JS/Wasm targets. Metadata compilation and runtime tests do not establish
publication success; report packaging and publishing evidence separately.

## Fast semantic regressions and retained qualification witnesses

For focused development, select Go `TestSettlementReservation_Continuation` (eight tables, nine rows, upload four, targets 1/8/17/default), Kotlin `ConflictReservationRegressionTest` (sixteen rows, 4,096 entries, automatic/explicit at all four targets plus two cancellation/client-reopen cases), and the fast delayed-heartbeat socket method with the existing cancellation and ordinary-timeout methods. A small regression establishes its named semantic invariants; it does not establish a retained large-workload or full-duration claim.

Go development command:

```sh
GOTOOLCHAIN=go1.25.12 go test ./oversqlite -run '^TestSettlementReservation_Continuation$' -count=1 -timeout=3m30s
```

JVM development command:

```sh
./gradlew :library-oversqlite:jvmTest \
  --tests '*ConflictReservationRegressionTest' \
  --tests '*BundleChangeWatchSocketTimeoutTest.watchSurvivesTwoDelayedHeartbeatsWithSmallCallerTimeout' \
  --tests '*BundleChangeWatchSocketTimeoutTest.cancellingAdmittedIdleWatchClosesConnectionPromptly' \
  --tests '*BundleChangeWatchSocketTimeoutTest.watchTimeoutOverridePreservesCallerAndOrdinaryRequestTimeouts' \
  --rerun --no-daemon --console=plain
```

These focused selections execute semantic regressions. They do not replace the
retained qualification owners or establish full-duration socket, large-workload,
physical-reopen, live-server or whole-profile claims. Android runs the same shared
real-OkHttp socket assertions on a named owned device. The conflict cancellation
helper reopens a client on the same connection; physical persistence remains a
separate obligation.

For maintenance candidates, select affected owners manually and record every
fresh/reused/subsumed/not-applicable/blocked lane. Reuse of scale/duration evidence
remains reviewer-confirmed and depends on unchanged relevant code, fixtures,
toolchain, providers, transport and runner contracts. Reservation accounting,
work charging, continuation, cancellation/reopen or graph changes require the
applicable original reservation/scale owners. Transport timeout/default/engine
changes require the original duration owner as well as the short defect control.

Keep Go's eight-table125-row/upload40 targets1/8/17/default plus default1,000 rows,
Kotlin common64-row/4,096-entry all-target cases and JVM2,000-row self-FK cases,
and the original two20-second-heartbeat socket body under their current mandatory
initial-protocol/release triggers, command selections, body obligations and
deadlines. Preserve the current replay roster, retained-database cycles and
fourteen-table/3,399-row witness wherever required. Ordinary and measured backlog
tests each execute all four replay workloads; the trigger-restoration test has
one ordinary owner. No automatic reuse, guard/flag/build-tag opt-out, workload
removal, coverage union or full-profile scheduling change is introduced here.

## Select the smallest sound set

Compare both complete worktrees with the last evidenced candidate, including
untracked tests and ignored authority. Map the change through production and test
dependencies, then select the union of these rows:

| Change | Fresh maintenance evidence |
| --- | --- |
| Common coordinator/recovery | Owning package; affected scenarios on supported runtimes executing the path; narrow live recovery/sequence coverage. |
| Persistence, transactions or replay | Durable rows, dirty/outbox, checkpoint/source sequence and restart/replay; affected drivers/platforms and live recovery. |
| Wire/codec/admission/compression implementation | Paired contract consumers first; affected target transports and live boundaries; byte/hash, raw/Fetch and browser network/CORS evidence as applicable. A contract change needs its own profile. |
| Swift ownership/cancellation | Swift ownership tests and the live caller-cancellation regression. |
| Direct Go sync/drain | Client package, focused concurrency checks, and one-call PostgreSQL regression. |
| Target-specific adapter | That target's platform and live tests; Swift if the Apple bridge is reached. |
| Generator/compiler/plugin | Owning tests, separate compiler/plugin invocations, affected generated consumers; production-output verification when outputs change. |
| Sample presentation only | Affected sample checks; expand if sync semantics or API usage changes. |
| Server/schema | Owning server/database families, contract-required PostgreSQL versions, relevant example flows and affected live clients. |

Buffering, batching, resource lifetime, unbounded-loop or transaction-scheduling
changes also select affected stress/boundedness lanes. Uncertain impact selects the
lane and records the uncertainty. Preserve deterministic barrier tests. For changed
Go concurrency, include focused `-race -count=1` evidence; ordinary race-scenario
tests and race-detector instrumentation are different claims. Keep compiler and
Gradle-plugin tests separate, and run the plugin task after plugin changes.

Before expensive runtime lanes, check paired specification/OpenAPI identity, corpus
manifest integrity, active consumers and focused wire boundaries. A host pass does
not replace platform or live evidence. Root Go `./...` does not cover the nested
mobile-flow module. The simulator's caller drain loop does not replace one public
`Sync(ctx)` call. Swift compilation or Kotlin cancellation does not replace Swift
caller-owned cancellation.

## Invalidation and reuse

Give every candidate lane one disposition: **fresh**, **reused**, **subsumed**,
**not applicable**, or **blocked**. Also retain failed/superseded attempts and
rerun-required entries. Each decision names the changed dependency or explains why
the lane is unaffected. A mandatory aggregate names its specification section,
exact command and trigger; an aggregate label alone is not a requirement.

Reuse requires matching relevant production dependencies, assertions, fixtures,
generated inputs, toolchain, runtime, command/selector and runner contract, with a
completed result, actual test counts and intact logs. Live evidence additionally
binds server artifact, database version/durability, configuration, fresh initial
state, authority scope and cleanup. The same URL is not authority identity.

Common-source changes cannot retain old platform results because the diff is small.
Execute affected scenarios on each relevant supported runtime. Unchanged build
outputs may be reused while invalidated test leaves execute afresh. Gradle
`UP-TO-DATE`/`FROM-CACHE`, Go `(cached)`, a skip and zero matching tests are not fresh
execution evidence. A broader run subsumes a required leaf only if its selector,
instrumentation, runtime, test count and authority conditions were actually covered.

Documentation/instruction-only edits refresh authority and review identity, not
runtime suites, unless requirements or behavior changed. Shared test-helper edits
invalidate their consumers; test changes do not automatically invalidate unrelated
server database families. Missing dependency/provenance evidence blocks reuse.

After a late fix: stop the frozen campaign, compare against that freeze, run focused
checks, record invalidated lanes, and refreeze. Maintenance reruns affected leaves
and only aggregates independently required by its accepted profile. Initial
protocol qualification and release keep their full final aggregates. Do not widen
maintenance merely to rebuild a whole campaign label.

## Focused review remediation

Use this loop for a bounded review correction under an accepted contract. It does
not change the qualification profile, waive required runtime evidence, or combine
review, owner acceptance and checkpoint gates.

1. Map each finding to its contract requirement, owning functions and regression.
   Read additional material when that map exposes uncertainty. Verify the paired
   candidate and capture complete dirty baselines before editing; reconcile drift
   explicitly rather than silently replacing the frozen identity.
2. Select validation before editing. Name affected dependencies and fresh, reused,
   subsumed, not-applicable and blocked lanes. Expand platform, live or aggregate
   coverage when the change invalidates it or the governing contract requires it.
3. Reproduce the counterexample, fix it, and finish source inspection before final
   validation. Include adjacent invariants such as error precedence, cancellation,
   preservation and the unchanged valid-input path.
4. Reuse packet helpers for a remediation delta. Generate identities, paired diffs,
   native receipt audits and seals from the declared path set. Reference intact
   prior evidence instead of duplicating whole campaigns; preserve failed and
   superseded receipts and keep sealed packets unchanged.
5. Copy reports immediately after each invocation, before another task can replace
   them. Match native case names to selectors and reconcile failures and skips;
   a successful wrapper or stale report directory is insufficient evidence.
6. Follow Drymint's emitted recovery once for the same unchanged request. If
   attribution remains unavailable, record the limitation and use its supported
   fallback; never label unattributed current-state inspection a clean delta.
   Exclude evidence and build/cache trees from indexing. Source preimages must
   live outside indexed scopes or use a non-source suffix such as `.go.preimage`.
7. Freeze after code, inspection and validation settle. Derive path counts from
   inventories. A late edit invalidates its affected leaves and requires a new
   identity; avoid provisional seals that imply completed validation.

Report scope expansion promptly: its cause, invalidated evidence, completed work,
remaining lanes and revised estimate. Retain the paired 45–60 minute overrun
checkpoint. This process reduces repeated work without accepting evidence reuse
or skipping any governing safety, platform or delivery gate automatically.

## Focused live commands

Run from the SQLiteNow root with Python 3.10+, Git, Go 1.25.12 and an explicit
`OVERSYNC_EXAMPLE_TEST_DATABASE_URL` pointing to an existing PostgreSQL service.
The service must allow creation/drop of isolated databases. Supply the URL through
the environment; do not put credentials in command arguments or evidence files.
Swift additionally needs Java, Xcode/Swift and the existing Gradle prerequisites.
These commands never provision Docker and never reuse an external HTTP authority.

```sh
python3 tools/qualification/oversqlite_smoke.py go-direct-sync
python3 tools/qualification/oversqlite_smoke.py swift-cancellation
```

Both accept `--go-repo /path/to/go-oversync` and `--output /new/artifact/directory`.
Defaults are the sibling Go checkout and a unique ignored `.artifacts/oversqlite-smoke/`
directory. An explicit output directory must be new and outside the checkouts or
Git-ignored. Results are `summary.md`, redacted raw logs and native Go JSON/Swift
xUnit evidence. No planner, scheduler, manifest or reuse-acceptance interface changes.

The launcher pins Go 1.25.12 and builds the checked-out Go fixture for both commands.
Go runs only `TestMobileFlow_DirectSyncDrainsSeveralAdmittedBatchesOnce`, uncached,
in the nested module. Swift incrementally prepares the existing debug XCFramework
and test bundle, starts its own fixture, then runs only the named second-push
cancellation test. Preparation can cost much more than test execution.
Swift uses the XCTest parallel runner with one worker to obtain native xUnit
output. It also requires the named start/pass in the verbose XCTest log, because
SwiftPM's XML alone does not distinguish skipped tests. Unknown output fails closed.

Every invocation assigns one unpredictable `oversync_smoke_<32 lowercase hex>`
database name. The integration helper creates that database and reports cleanup
errors. On exit, the launcher stops its owned children and invokes the same built
fixture in cleanup mode to drop only that exact database. It never enumerates or
drops other databases. Cleanup failure makes the invocation fail and leaves the
database name in the summary for explicit recovery. Do not run two launchers against
the same Swift build outputs concurrently.

| Boundary | Limit |
| --- | --- |
| Go fixture preparation plus test command | 240 seconds total; Go test timeout 3m30s, bounded further by remaining outer time |
| Swift fixture/runtime/test-bundle preparation | 15 minutes total |
| Swift authority readiness | 60 seconds |
| Selected Swift test command | 240 seconds |
| Owned process/database cleanup | 30 seconds, with forced process reap if graceful shutdown fails |

Limits are operational stop rules, not performance claims. At the first failure,
timeout, skipped/absent required test or identity mismatch, stop. Retain the attempt,
diagnose its owning stage and retry only with a recorded cause plus corrective
change or changed environment. Never automatically extend deadlines or retry an
unchanged aggregate. Database-backed families have independent budgets; do not
parallelize shared database/listener/application identities. Preserve normal
PostgreSQL durability and the existing macOS Docker-volume default.

## Ledger and policy examples

Use the existing campaign reporter for queue, lock-wait, execution, cleanup and
attempt records. Do not sum overlapping lane durations into campaign wall time.
Record unknown stage timings as unknown, never zero. Distinguish:

| Candidate/profile and lane | Disposition + dependency reason | Command/selector + counts/skips | Build/setup/test/cleanup wall time | Attempt + raw evidence | Identity/runtime/authority + reviewer |
| --- | --- | --- | --- | --- | --- |
| Current candidate | fresh / reused / subsumed / not applicable / blocked | Exact leaves and instrumentation | Separate spans or unknown | Retain every failed/superseded attempt | Both revisions, worktree digests and relevant hashes |

For the campaign record, add invocation elapsed, repeated-attempt elapsed, total
campaign elapsed, baseline exclusions, remaining blockers and explicit acceptance
status. Report measured savings and avoided invocations separately. No percentage
speedup or one-hour campaign budget is established by the current evidence.

| Example | Decision |
| --- | --- |
| Documentation-only correction | Document/link/authority checks; explain retained runtime evidence. No database suite. |
| Common recovery branch correction | Exact durable regression, client package, affected runtime recovery scenarios and narrow live recovery; preserve affected concurrency/cancellation checks. No unrelated compiler or server-schema sweep. |
| Swift cancellation ownership | Ownership races and fresh live second-push cancellation; affected Apple bridge/runtime checks. Kotlin-only evidence is insufficient. |
| Wire shape change | Settle paired specs/OpenAPI/corpus; select protocol qualification, both consumers and actual platform/live transports. No maintenance exemption. |
| Android adapter correction | Android focused/platform/live coverage; retain unrelated targets with dependency evidence. |
| Server schema change | Owning transactional/database families on required PostgreSQL majors plus affected real clients; mocks cannot replace database evidence. |

Harness acceptance uses controlled-process infrastructure tests, focused Go cleanup
tests, then one Go direct-sync and one Swift cancellation smoke sequentially. It
does not qualify the pending convergent-sync candidate. Independent review and owner
acceptance follow separately. Full campaign redesign, automatic lane selection,
cache redesign and multi-hour historical campaign reconstruction are deferred.


### Device-load process ownership amendment — 2026-10-14

The owner authorizes one operating-system process per simulated user for device-load qualification. Each child executes the complete existing scenario, including mixed CRUD, laptop recovery, both crash hooks, replay/restart and final verification, with unchanged SDK defaults and transport policies. The parent runs at most `--concurrency` children, requires a successful child result and independent per-user final verification, and owns cancellation, termination and reaping. Child verification uses a bounded single-connection PostgreSQL pool; credentials travel through private process input rather than command arguments or reports.

Parallel mobile_flow uses process workers by default; `--parallel-mode=goroutine` retains the original shared-process SDK stress mode. Previously failed shared-process attempts remain failed stress evidence and are not relabeled as device-load passes. The library completion/cancellation/resource contract applies in both modes. For future approved-profile candidates, device-load qualification requires four verified1/1,5/5,10/10,25/25-user/concurrency phases under the shared short-entry load-sequence contract:240/240/240/300s, same fresh authority, unchanged per-user scenario/default budgets/verification. The former50/100 current requirements are retired, with no equivalent credit; historical evidence is unchanged. Parent cancellation stops queued work and joins every owned child; incomplete, malformed, missing or failing child results fail the run. No global SQLite configuration or SDK throttle is introduced.


### History-projection retry timing correction (2026-10-14; capacity window amended 2026-11-14)

A validated HTTP 503 `history_projection_capacity_exceeded` response with a positive delta-seconds `Retry-After` must postpone the next transport attempt by at least that delay. Owner amendment 2026-11-14 (most of 50 devices catching up together on one 2 vCPU server exhausted three attempts within about two seconds): in both clients this refusal on a push, push-outcome or pull request no longer consumes the generic attempt limit. It is retried within a bounded elapsed-time capacity window, as snapshot capacity refusals (HTTP 429 `snapshot_build_capacity`/`snapshot_chunk_capacity`) already are: 30 seconds from the first refusal, each wait being the positive delta-seconds `Retry-After` (otherwise 1 second) plus up to 100% positive random jitter, and no retry whose wait would end past the window. Exhausting the window surfaces the client's existing retryable failure (Go push: `PushCapacityRetryExhaustedError`; Go pull and Kotlin: the generic retry-exhausted error); local intent, frozen requests and checkpoints are retained and no public operation is restarted. Every other retryable failure keeps the existing generic attempt limit, backoff configuration and numeric defaults. Each capacity retry is an actual dispatch: in the recovery workflows of r0001 section 8 it counts against the 64 recovery dispatches per public invocation, whose exhaustion returns typed incomplete progress first; ordinary pull and fresh push requests are outside that cap. Caller cancellation interrupts the wait, and terminal/malformed responses retain error precedence. Local work slices never create transport delay. Server history-projection permits, workspace limits and wire shapes remain unchanged. Qualify header propagation, unchanged request identities, the window bound and its exhaustion error, retained local intent, cancellation, terminal errors and the existing public-call platform/live gates.


### Writer-owned replay reservation binding reuse (2026-10-14)

Kotlin may reuse the reservation context binding only while building replay decisions inside one apply writer. During that phase, reads and reservation-ledger updates do not modify any input of `contextGuard`; actual authoritative/business mutations begin after the decision map returns. The binding must match the database, runtime state, token, unit and writer-owned statement-cache identity. Recompute it in every resumed writer, and retain all ledger validation, per-row size measurement, row work charging and admission checks. A bounded binding holder is charged as four entries and512bytes against the existing stable outer reservation base; repeated slices must not add preceding slices' temporary charge. If this optional holder cannot fit, discard it and use the existing uncached path without concealing cleanup, cancellation or integrity failures. The holder does not escape the decision-building phase.

No work weight, public configuration default, wire field, database layout, atomic-dispatch allowance or slice quantum changes. Qualification requires a structural before/after binding-reconstruction witness, unchanged per-row accounting and committed results, ordinary timings separate from reservation observation, and fresh affected cleanup/workspace/replay/native/live lanes. Go implementation is unchanged by this Kotlin optimization; paired authority/corpus consumers must refresh, while intact Go runtime/load evidence may be reused by dependency.


### Guarded replay decisions across local slices (2026-10-14)

A Kotlin push may retain its already constructed replay-decision map under the same outer reservation while private apply preparation publishes prefixes. Before reuse in each new writer, reconstruct the complete existing reservation context guard, validate the ledger and exact operation owner, and compare the guard. Registered external business writes advance the guarded dirty revision; baseline/attachment/source/outbox/configuration inputs remain in the guard. A mismatch discards decisions before reconstructing them. No decision reuse is permitted after authoritative business mutation begins. Cancellation and failures clear the holder before outer release.

All decision copies remain fully charged against the stable original base between slices. Charge a bounded eight-entry/1,024-byte combined binding/continuation holder; if optional retention cannot fit, use the uncached construction path. Per-record16-work-unit,32-copy-entry and64-byte-scaling charges remain unchanged when a decision is actually reconstructed. Reuse charges guard bookkeeping and retains the already admitted copies; it does not charge a traversal that no longer occurs. Planning slice quanta and all hard limits/defaults remain unchanged. Qualify stale/external-write invalidation, frozen identities, cleanup precedence, constant reservation peaks, once-only outer release and separate ordinary timing. This does not change Go runtime or the wire.

### Empty dependency graph traversal

Kotlin apply preparation may retire one pending root in one existing bounded walk step when the completed dependency index records zero edges and a current indexed absence query confirms the edge table is empty. A contradictory retained counter is an integrity failure. Skip per-table child traversal only under this proof; nonempty graphs retain the original walk. Preserve fresh writer guards, the16-unit step charge for each actual step, pending-row/cursor publication, hard workspace and dependency limits, and the unchanged slice quantum/defaults. This removes redundant empty traversal and writer commits; it does not enlarge a slice. Qualify empty/nonempty graphs, stale guards, cancellation/reopen, charged workspace, and browser tiny-target completion under the existing deadlines. Go runtime and wire remain unchanged.

### Independent push components

When completed push discovery records zero edges and a current indexed absence query confirms that result, Kotlin public planning may assign one pristine unvisited node directly to its singleton component. Preserve DFS/index/stack counters, component identity, blocked reason, ready ordering, encoded charge and guarded writer publication. A nonpristine or partially visited node uses the original DFS path. After packing a singleton in this proven empty graph, advance directly to component selection without traversing nonexistent dependency edges. Each transition remains bounded to one node and indexed scalar queries; original per-step work weights,32-step writer quantum, low-level kernel behavior and hard limits/defaults remain unchanged. Qualify exact wire order, independent/blocked/cyclic graphs, external writes, cancellation/reopen, workspace refusal and tiny browser/Wasm completion; no wire/layout change is introduced.

## Owner-approved future full profile — 2026-10-26

For a future stable full initial-protocol/release candidate explicitly bound to [oversqlite-full.json](../tools/qualification/profiles/oversqlite-full.json), [r0001 validation section9](../../go-oversync/specs/r0001-oversqlite-durable-recovery-validation.md) supersedes only the listed command repetition and envelopes. Development/maintenance remain manually affected-path selected, with reviewer-confirmed reuse. Root/member arrays, native contracts, flags, deadline trees and obligation mapping are bound by the manifest; missing inputs/adapters/readiness/feasibility block execution. Keep full-root rerun flags, separate normal/observed and ordinary/heavy proofs, all current four replay workloads and scale/duration witnesses. Normal entries are at most300s; use the exact version2 `schedule.entries` and12 logical-root membership sets. Source-proven overlaps require compatible fresh witnesses; bounded preparation is context/output-bound. Only public load-sequence may qualify all four fresh same-authority1/5/10/25-user phases with matching concurrency; old50/100 rows receive zero current credit; load-N members cannot claim sequence completion. Old P3 preparation manifests remain source-bound; the42 reactive focused Development passes do not establish platform/Swift/live/full-profile qualification. E41 authority adoption is distinct from E42 execution and E43 independent review/owner acceptance; delivery is separate.

### Approved E42 repair amendment — 2026-10-27

The owner approved the [combined repair amendment](../../go-oversync/.artifacts/qualification-efficiency-e42-20261026T110553+0200/approved-repair-20261027T0338Z/owner-approval-and-plan.json). The current version2
profile binds its [successor review packet](../../go-oversync/.artifacts/qualification-efficiency-e42-20261026T110553+0200/approved-repair-20261027T0338Z/reviewed-profile/proposal.md):508 declarations,
499 normal entries and9 orchestration controllers. The original80-method local
Node entry is partitioned into32/48 whole-class groups, retaining all methods and
300-second wall /270-second work /30-second cleanup caps. Other entry membership,
source workload sizes, body deadlines and the25-user maximum remain unchanged.

The three identified stale fixture files use causal cascade-observation phases
and exclusive-lifetime migration ownership. The worker client immediately owns
its internal readiness rejection while preserving caller-visible errors and
bounded cleanup; only its client asset size/hash changes in the manifest.
These are approved fixture/ownership repairs, with no wire/schema/provider or
SDK-default change. Original coverage columns remain frozen baseline evidence;
additive current fixture bindings identify the four repaired method bodies.

Historical receipts and predecessor seals retain their original identities.
Reuse requires reviewed dependency nonreach; affected web Worker/Fetch/Browser
isolation evidence must be refreshed after the client repair. Linuxx64/ARM64
retain97selected methods each and remain owner-blocked. Approval does not grant
native qualification, E43 acceptance, commit, push, release or deployment.

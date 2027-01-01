# Database schema

`vigilo setup` applies the numbered SQL files embedded in the executable in
dependency order. `--migrations-dir` explicitly selects a directory instead.
SQLx locks migration execution and verifies applied checksums before applying
pending migrations transactionally. Use `--skip-evaluators` for database-only setup; default setup also installs the official core evaluator collection. Every database
placement uses the same schema; runtime routing determines which records each
placement owns.

| Files | Responsibility |
| --- | --- |
| 0001–0002 | PostgreSQL extension and shared enum types |
| 0003–0005 | Database placement catalog and evaluator registry |
| 0006–0009 | Dataset identities, upload ownership, object checkpoints, and finalized catalog |
| 0010–0015 | Runs, immutable plan metadata, shard routes, and dispatch cursors |
| 0016–0023 | Local run context, write admission, chunks, executions, attempts, and evaluation evidence |
| 0024–0027 | Immutable chunk settlements, receipt consumption, shard summaries, and run scorecards |
| 0028–0029 | Durable outbox events and partitioned delivery queue |
| 0030–0035 | Shard move ownership, copy progress, local change tracking, and rebalance operations |
| 0036 | Shared change-capture function and triggers for shard moves |
| 0037 | Durable execution-control delivery records |
| 0038 | Tenant-scoped run listing index |
| 0039 | Serviceable placement catalog index |
| 0040 | Indexed shard move replay and destination control checkpoints |
| 0041 | Bounded rebalance planning cursors, candidate indexes, and stable item move IDs |
| 0042 | Object-backed evaluator release metadata and upload ownership claims |
| 0043 | Cell Wasm generations, run pins, and terminal release |
| 0044 | Metadata-only evaluator catalog linked to published registry releases |
| 0045 | Preparing-run references to retained evaluator packages |
| 0046 | Namespace-scoped evaluator publisher verification keys and revocation status |
| 0047 | Official publication manifests and active publisher key locking |
| 0048 | Immutable evaluator compromise state and first-acceptance fencing |
| 0049 | Indexed result pagination within an evaluator attempt |
| 0050 | Placement-local response upload reservations and cleanup claims |
| 0051 | Completed-run storage locations, transfer checkpoints and response pack inventory |
| 0052 | Pinned dataset base publications and ordered page boundaries |
| 0053 | Batched case asset reservations and scoped immutable catalog revisions |
| 0054 | Record retention, terminal evidence and fenced replica replacement |
| 0055 | Evaluator visibility revisions and immutable history |
| 0056 | Verified object versions and immutable storage transfer receipts |
| 0057 | Placement-local retention, publication coverage and renewal checkpoints |
| 0058 | Bounded archive inventories for immutable dataset asset trees |
| 0059 | Evaluator case summaries, staging, verified index pages and retained companion versions |
| 0060 | Bundled evaluator dataset sources |
| 0061 | Single-writer cell Wasm staging and recovery |
| 0062 | Permanent publisher signing keys, namespace grants and owner version bindings |
| 0063 | Restricted public key lookup for evaluator publication replay |
| 0064 | Immutable official signer proofs and release publication IDs |
| 0065 | Registry-wide signing key containment and private incident evidence |
| 0066 | Exact evaluator reference and owner uniqueness, deferred release identity checks and bounded catalog ordering |
| 0067 | Caller authorization before and after evaluator locks on first run acceptance |
| 0068 | Bind each preparation pin to the immutable publication ID and signed reference |
| 0069 | Immutable evaluator result publication IDs on execution placements |
| 0070 | Read-only evaluator import conflict and signing authority checks |
| 0071 | Local storage of signed official case collections |
| 0072 | Control registry checkpoint for the official evaluator directory |

Grant execution of `vigilo_contain_signing_key(text,text)` only to registry
incident responders. It records the database login, timestamp and reason in
`evaluator_signing_key_incidents`. Keep incident details private. Withhold
direct write privileges on both incident and status tables. Namespace trust
operators need SELECT on `evaluator_signing_keys` alongside their access to
`evaluator_publisher_keys`. Row security restricts status to visible grants.
No runtime role needs direct access to the incident function or
`vigilo_lock_release_signers(uuid[])`.

Official installation writes manifest bodies to `evaluator_official_manifests`
and detached signatures to `evaluator_official_proofs`. Grant read access to
both tables to roles serving official proofs. Restrict inserts to the trusted
installer. A release references one exact manifest digest and signer pair.

The control placement owns the `evaluator_official_checkpoint` row for
`agent-vigilo/directory`. Grant only the trusted installer SELECT and UPDATE
on the three checkpoint fields, with SELECT on the directory key and row
policies covering that directory. No runtime role needs INSERT, DELETE or
TRUNCATE. A missing or invisible row fails closed. Keep the checkpoint with
the registry when backing up and restoring its state.

The registry operator manages `evaluator_publisher_signers` and namespace
grants in `evaluator_publisher_keys`. Keep both signer material and
`evaluator_publisher_versions` private. Publishers need execution of
`vigilo_lock_evaluator_publisher_key(text,text)` to verify a namespace grant
and `vigilo_evaluator_signer_der(text)` to authenticate historical retries.
The unique publication ID on `evaluator_package_releases` covers all authorities
and visibility states. The release insert trigger binds the version under the schema owner's authority.
Withhold direct writes to the binding table from runtime roles.

## Record protection

Apply the schema on every placement. Restrictive foreign keys protect parent
records. Row guards reject direct deletion and changes to committed evidence.
Statement guards reject truncation on both partitioned tables and their
partitions. Install the same statement guards when adding partitions.

Use separate non-owner runtime roles. Withhold DDL, trigger management,
replication privileges, admission management and direct partition grants.
Grant writes only for the columns each workflow needs. Keep cleanup of
temporary uploads separate from access to published records.

Only the move role needs execution of
`vigilo_prepared_replica(uuid, uuid, smallint)` and permission to replace
replica rows. The check requires a prepared local admission with a matching
transaction claim for the same tenant, run and shard. The schema owner and
superusers can change these protections. Database guards do not protect
objects in external storage.

## Evaluator reference keys

PostgreSQL derives the full reference and byte-order keys from the submitted
components. Grant readers access to the generated keys and `order_group` on
the rows their policies expose. Keep `evaluator_order_groups` and its sequence
private to the schema owner. Omit generated fields and `order_group` from
inserts. A trigger assigns the group for long references. Insert the release
and its matching catalog entry in one transaction so the deferred UUID and
reference checks can succeed.

## First use of evaluator releases

Use READ COMMITTED for first acceptance and bundled case publication. Bind
the caller in the same transaction as the operation. Grant the accepting
role SELECT on the permitted rows of both `evaluators` and
`evaluator_package_releases`. Keep the role subject to row policies. Only
trusted operators may use a role with unconditional access.

For mutable permissions, the provider must lock stable access scopes in
the caller transaction. A policy can call a volatile function that locks
the applicable rows FOR SHARE before returning permission. Lock multiple
scopes in a deterministic order. All revokers, including membership changes
and new deny rules, must take conflicting locks on the same rows. Keep
the scope rows even when the last grant disappears. An unlocked policy
read alone leaves a race between the last check and commit. Keep external
calls outside this transaction.

The run update locks its owner first. Caller-visible catalog and release
reads precede the protected evaluator UUID and original signer locks.
Separate caller reads recheck the frozen identities after any wait.
A denial rolls back approval. A retry of the same accepted manifest still
requires access to the run and plan. It skips registry authorization.
Recovery can claim only a plan with durable approval.

## Evaluator visibility

Grant authorized registry maintainers UPDATE on `state`, `updated_at` and
`visibility_revision` with policies covering the exact namespace and both
visible and hidden rows. Ordinary lifecycle changes also use `state_reason`.
Reserve `visibility_revision` for roles allowed to withdraw and restore
versions. Keep publication identities and compromise markers protected.

Grant history readers SELECT on `evaluator_visibility_events` with a scoped
row policy and access to the corresponding evaluator. Deny direct event
writes. The visibility trigger appends each event with the database login
and transaction-local caller identity. Only trusted hosts may install that
identity. Standalone operators share the identity of their database login.

## Schema layout

Each table has one `create_<table>.sql` file containing its definition,
partitions, initial indexes, comments, and associated integrity functions/triggers.
Later migrations can add indexes for new access paths.
Foreign-key targets precede their dependents. Shared shard-move capture is
installed after all participating tables exist. The outbox enqueue trigger lives
with the delivery queue it populates; settled-chunk protection lives with the
settlement receipts it checks.

This is a greenfield schema: define columns and constraints directly in their
owning `CREATE TABLE`, without historical backfills or upgrade-only patches.
The primary database placement is seeded during setup; application workflows
create dataset, run, dispatch, and execution records.

Deferred invocation state lives on the current execution attempt on the owning
shard. Attempt evidence used for scoring is bounded and held separately from
the final retained response packet. The shard outbox coalesces completion
wakeups by chunk and publishes them through the existing placement dispatcher.
Partial indexes cover due status checks, invocation deadlines, and pending
remote cancellation on the execution placement.
Callback submissions retain a digest of the callback binding so retries preserve
the original credentials without persisting the bearer token.

Runtime ownership and routing are documented in
[Scale-out and shard migration](https://agentvigilo.com/docs/architecture/scaling).


The database-placement migration defines `vigilo_lock_database_placement(text)`.
It returns one alias's role/status and retains a shared row lock until the caller
transaction ends. Activation uses this restricted read because PostgreSQL row
locking requires UPDATE privilege; runtime callers cannot edit the catalog.
The function uses schema-qualified references, a fixed search path, and no PUBLIC
execute grant. Its dedicated non-login owner needs schema usage and SELECT/UPDATE
on database placements; the scheduler receives only an explicit execute grant.

The dispatch-cursor migration also defines `vigilo_claim_dispatch(text[])` in the installation schema.
Its table references are bound to that schema at installation. It selects and locks at most one eligible cursor in the caller transaction using
`SKIP LOCKED`; commit or rollback releases that lock. It accepts at most 128
excluded placement aliases, rejects missing/null lists, and returns routing and
ownership identifiers only. The function uses qualified tables and a fixed search
path, and has no PUBLIC execute grant. Administrative deployments assign a dedicated
non-login function owner and explicitly grant callers execution. The function owner
needs schema usage, SELECT on runs, shard placements, database placements and
dispatch cursors, and UPDATE on dispatch cursors for row locking. Deployments with
row policies must also authorize the owner's bounded discovery. Granting function
execution does not grant callers direct access to those tables.


The run-plan migration defines `vigilo_ready_admissions(integer)` and
`vigilo_claim_admission(uuid, uuid)` in the installation schema. Discovery returns
at most 1024 eligible accepted-run IDs. Claiming locks the run, rechecks the exact
accepted plan, execution control and lease expiry, and atomically returns ownership
and the advanced fencing generation. A live lease, paused/revoked run, or unaccepted
plan cannot be claimed. Caller rollback rolls back the claim and generation.
Both functions have fixed search paths, schema-bound references, and no PUBLIC
execute grant. An administrative deployment assigns a non-login owner with schema
usage and SELECT/UPDATE on runs and run plans, plus appropriate row-policy access;
callers receive only explicit execute grants. Discovery alone grants no lease.

Triggers attached to these writes must qualify their relation references or set
their own safe search path; they must not rely on an ambient application search path.


The control-delivery migration defines `vigilo_claim_control_deliveries(uuid)` in
its installation schema. A supplied run ID narrows selection; NULL selects eligible
work across runs. It atomically claims at most 32 available delivery rows with
60-second leases and fresh tokens, skipping locked rows. Application and quiescence
remain distinct; applied but nonquiescent paused/revoked work remains retryable.
The function has a fixed search path, schema-bound references, and no PUBLIC execute
grant. Administrative deployments assign a non-login owner with schema usage and
SELECT/UPDATE on control deliveries (and appropriate row-policy access), then grant
execution explicitly. Claim permission does not grant direct caller table access.


The control-delivery migration also defines `vigilo_claim_revocation_settlements(uuid)`.
A supplied run ID narrows selection; NULL selects eligible runs. It claims at most
16 revoked runs whose current revision is not settled and whose recorded delivery
destinations all have matching revisions and quiescence acknowledgments. Live
settlement leases are excluded. Claims use fresh tokens, 60-second leases and
`SKIP LOCKED`. Each claim returns the run ownership identity with its revision and
token so cleanup does not need an ownership lookup. Cleanup and its
revision/token-fenced acknowledgment use separate scoped transactions.
The function has schema-bound references, a fixed search path and no PUBLIC execute
grant. Its administrative non-login owner needs schema usage, SELECT/UPDATE on runs,
and SELECT on control deliveries, plus appropriate row-policy access. Callers need
only an explicit execute grant for claiming, not direct table access.

The chunk migration defines `vigilo_claim_chunk_recovery(integer,bigint)`.
It reads the configured expired-chunk batch plus up to 32 extra candidates in
each retry class. It acquires nonblocking shared movement locks before returning
distinct run/shard identities with ownership. The extra candidates let recovery
skip contended work within the window. The following writes recheck ownership,
skip locked chunk rows and retain the configured write limit per class.
The function binds its table to the installation schema, fixes its search path,
and denies public execution. An explicitly granted caller needs no table access
for discovery; a limited non-login owner needs SELECT on `run_chunks`.
Recovery binds the exact claimed run/owner map in the retained transaction before
its batched writes and terminal settlement. Receipt ownership comes from the local
snapshot; empty discovery performs no follow-up queries.

Finalization uses two restricted scheduler functions:
`vigilo_next_finalization_candidate(uuid[])` in the dispatch-cursor migration
selects one eligible run, preserving heartbeat ordering and cycle exclusions;
`vigilo_claim_finalization(uuid,uuid,integer)` in the run migration acquires its
coordinator lease with `SKIP LOCKED`. Each returns authoritative ownership in
one client statement. Scoped route and summary reads release their transactions
before remote work. Candidate heartbeat updates use their own scope; the terminal
transaction binds the claimed identity and atomically writes the root, scorecard
and completion event. Scorecard and event ownership come from the locked root.
Both bind relations to the installation schema, fix their search path, validate
bounded inputs, and deny public execution. The non-login discovery owner needs
SELECT on runs and dispatch cursors; the claim owner needs SELECT and UPDATE on
runs. Explicit execute grants do not give callers table access. Summary reads,
fairness updates, backlog metrics and final result writes retain separate authority.

The delivery-queue migration defines `vigilo_claim_outbox(bigint,integer)`.
It claims a bounded available batch with `SKIP LOCKED`, assigns fresh tokens,
increments attempt counts and returns the event payloads in one client statement.
The function binds its tables to the installation schema, fixes its search path
and denies public execution. A limited non-login owner needs SELECT on the ledger
and queue, and UPDATE on the queue. Explicit caller grants permit claims without
table access. Publication acknowledgments, rescheduling and backlog metrics retain
their separate authority.

The shard-summary migration defines `vigilo_pending_aggregation(bigint)`.
It returns a bounded, ordered list of run/shard identities, ownership and current
write epochs needing receipt aggregation or final verification. Discovery is one
client statement and does not claim pages or mutate progress. Its limited
non-login owner needs SELECT on summaries, local admissions and settlement
consumptions. The function binds relations to the installation schema, fixes its
search path and denies public execution. Page claims, progress writes and
candidate rotation bind the discovered identity in their own transactions. Page
context shares the existing claim submission; rotation releases page locks before
its separate scheduling update.

Scheduler-wide reads use restricted, read-only functions: the dispatch-cursor
migration owns `vigilo_dispatch_backlog()` and `vigilo_finalization_backlog()`;
the delivery-queue migration owns `vigilo_outbox_backlog()`; the shard-placement
migration owns `vigilo_execution_aliases()` and `vigilo_unserviceable_routes()`.
They return aggregate counts/lag or deployment aliases, preserve existing filters,
and each replace one client statement. Exact counts still scan eligible rows;
a small result is not a constant-time workload. All bind relations to their
installation schema, fix the search path and deny public execution. Function
owners require only SELECT on the referenced relations; callers require explicit
EXECUTE grants, not work-table access.

The delivery-queue migration's restricted claim returns authoritative ledger
ownership alongside event payload and claim token. Publisher follow-up transactions
bind that identity before changing the ledger and hot delivery row atomically;
no publication transaction spans broker I/O. Claim batches can contain multiple
owners without per-event ownership lookups.

The chunk migration owns `vigilo_verify_worker_identity(uuid,smallint,uuid,uuid,text)`.
It verifies exact queue hints against the local chunk and immutable accepted
snapshot and holds the existing shared movement fence. It returns ownership only,
not configuration or payload. The execution caller binds that result before
protected admission and claim SQL; lease/control/epoch checks remain in Rust-owned
queries. The limited non-login function owner needs SELECT on chunks and snapshots,
with appropriate row visibility. Public execution is revoked; only the execution
credential on execution-capable placements is allowed this entrypoint by the
binding validator. Setup does not create deployment roles or row policies.

Bundled dataset publication resolves signed release pins under the caller's
row policies before locking eligible evaluator versions in UUID order.
Grant authorized importers EXECUTE on `vigilo_lock_case_sources(uuid[])`
and read access to visible evaluator releases, suite pages and applicable
official manifests. The function owner must be able to lock evaluator rows.
Public execution is revoked. Local-only datasets never require this grant.

### Official case storage

Grant `vigilo_official_suite(uuid)` to trusted collection, transfer and dataset
roles. Resolve an authorized release before using this lookup. It returns the
immutable stage ID and bypasses link filtering so a hidden attachment cannot
cause an external read. Scope page policies to that stage through a visible
release. Restrict inserts on `evaluator_official_suites` to import roles and
require a row policy covering the visible release and owned stage. Activation
locks the release and signer and schedules retention under the release ID.

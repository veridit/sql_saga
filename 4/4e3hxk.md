---
id: 4e3hxk
title: "Coalesce an added stretch with its neighbour after column defaults fill it"
state: "done"
type: feature
priority: ""
assignee: ["sabertooth"]
labels: []
group: ""
rank: "zzzzzzzx"
created: 2026-12-01
updated: 2026-12-01
model: "claude-opus"
done_at: "2026-12-02T01:23"
---

## Goal
An added stretch is compared with its stored neighbour as it will be stored, column defaults included.

## Purpose
StatBus dbmsxy 1b (one merge per import job) leaves status_id out of the source when the file has no status column, and status_id gets its value from DEFAULT public.status_assigned_by_default(). Today the added stretch is compared with the omitted column as absent, so it never equals its neighbour (status 1) and the unit ends with two stretches holding the same values. StatBus regression tests 304 and 307 fail on this. Owner chose to fix it in sql_saga rather than have StatBus send the default explicitly.

## Principle
Fix the comparison at its definition: the planner compares the row as it will be stored. Do not special-case StatBus, do not require callers to pass defaulted columns. Columns the source omits on an UPDATE of an existing stretch keep the stored value as today (PATCH semantics unchanged). Both planners (SQL and PL/pgSQL, see js3wx3/y7hbe9) agree. Release as a new version after v1.15 so StatBus can pin it in postgres/Dockerfile.

## Details
Scope: temporal_merge inserts a stretch (an entity's new time outside its stored time, or a new entity) and the source omits a column the target fills from a column DEFAULT. Reproduction (from StatBus, rolled back; ~/ssb/statbus/tmp/r2/coalesce-proto3.sql and .log, also coalesce-proto.sql/2): target with status_id DEFAULT f() where f() returns 1. Merge 1 inserts entity [2023-01-01,2023-07-01) without status_id: stored status 1. Merge 2, MERGE_ENTITY_PATCH, source has the same id, name, other columns and the same provenance (edit_by_user_id, edit_at, edit_comment) for [2023-07-01,2023-10-01), still without status_id. Result: two rows [2023-01-01,2023-07-01) status 1 and [2023-07-01,2023-10-01) status 1. Expected: one row [2023-01-01,2023-10-01). When the source names status_id = 1 explicitly, they coalesce (coalesce-proto2.log). The default can be a stable function; evaluate it as INSERT would. Also cover MERGE_ENTITY_UPSERT, the *_FOR_PORTION_OF modes, and a stretch that fills a gap between two stored stretches.

## Depends on

## Acceptance
- [x] A regression test, red on v1.15 and green after: an added adjacent stretch whose omitted column is filled from a DEFAULT coalesces with an equal stored neighbour, for MERGE_ENTITY_PATCH and MERGE_ENTITY_UPSERT, on both planners
- [x] A stretch whose default differs from the neighbour stays a separate stretch (test)
- [x] PATCH of an existing stretch with an omitted column keeps the stored value (existing tests stay green; full suite green in CI)
- [x] Released as a tagged version after v1.15; the tag and its notes name this fix, and the StatBus coordinator (rabbit, dbmsxy) is told the tag

## Notes


check 1: 2f4657e: test 169 (5 source shapes incl. absent column and NULL column, adjacent/gap/span, MERGE_ENTITY_PATCH/UPSERT/REPLACE and *_FOR_PORTION_OF, both planners) red on master (added stretch stored apart, note NULL), green after; native and PL/pgSQL agree (0 rows). Upgrade gate red on 1.15 code (both planners: 'a/1 ..07-01, a/1 07-01..'), green on 1.16.
check 2: Test 169 stored='other' (status 2): new time takes default 1 and stays its own stretch [2023-07-01,...) between the 2-stretches, both planners.
Design: C helper sql_saga.__internal_column_defaults(oid,text[]) evaluates the bound DEFAULT exprs (build_column_default, skips volatile and columns the caller may not INSERT) as the caller; both planners give new time (no covering target piece) those values for defaulted data columns the source leaves without a value, before hashing. Native reads them lazily once per merge. Bench 112 same session: no change (SEED 8.07-8.23 vs 8.08-8.21 s). Side findings filed as kgv6rm.
check 3: CI 46779333744 on 2f4657e green, 21/21 jobs (Tests incl. 060 PATCH scenarios, PL/pgSQL 153/153, restore, 16 upgrade baselines). Local: fast 154/154, PL/pgSQL 153/153, upgrade matrix 16/16 GREEN 6,589 checks, restore 24/24.
check 4: Tag v1.16 (annotated 'sql_saga 1.16') at 2f4657e, pushed; release notes in todo.md (71dc... next commit) and doc/upgrade.md 'What changes in 1.16' name this fix; archive builds byte-identical to install (sha 0925a5b5..., f18de9d9...). Cross-swarm DM sent to rabbit 2026-12-02 01:22 UTC with tag, change, Dockerfile pin, 304/307 expectation, and kgv6rm caveat.
Reflection (open, 2026-12-02, sabertooth): The apply_patch tool resolved relative paths against the main checkout (~/ssb/sql_saga), not the worktree I was working in; caught it from a build error and moved the edits back. Use absolute paths with apply_patch when working in a worktree.
Correction to check 4: the todo.md release record is commit ffe3445 (not '71dc...'). The tag message itself is the convention 'sql_saga 1.16'; the release notes naming this fix are todo.md (ffe3445) and doc/upgrade.md 'What changes in 1.16' (2f4657e). Rabbit has been told; StatBus confirmation of 304/307 is still pending.
Rabbit (StatBus) acknowledged 01:24 UTC: pins v1.16 in postgres/Dockerfile, restore pin row 20261201231001->1.16; will confirm 304/307 and the 1b one-merge tests. StatBus default is public.status_assigned_by_default(), schema-qualified, so kgv6rm is not expected to hit it.
Acceptance replica on the real StatBus shape (tmp/statbus_replica.sql in saga_master, throwaway sb_replica_jhf, dropped): legal_unit as in statbus doc/db/table/public_legal_unit.md (identity id, valid_from/valid_to/valid_until synced, status_id NOT NULL DEFAULT status_assigned_by_default() reading public.status, edit_by_user_id DEFAULT auth.uid(), ephemeral edit_*), merges exactly as coalesce-proto3 (data_row_id, update_source_with_identity, MERGE_ENTITY_PATCH). Installed master: both planners give 'status 1 [2023-01-01,2023-10-01) to 2023-09-30' (one row); StatBus's own log on 1.15 (statbus tmp/r2/coalesce-proto.log) shows two rows. Not run: StatBus tests 304/307 themselves (StatBus lane, rabbit confirms). Interpretation guessed: a source column given as NULL on new time also takes the default when the column has a DEFAULT. This follows the pre-existing exclude_if_null rule (UPSERT/REPLACE strip NULL for NOT NULL or defaulted columns, test 080), not a new decision.
## History
- 2026-12-01T22:11 todo -> doing/active (take)
- 2026-12-02T01:23 doing/active -> done (done); was doing_since: 2026-12-01T22:11

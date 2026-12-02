# SQL Saga - TODO

The record of finished work, newest first. Open work is tracked with hug tasks (branch `hug/tasks`, at
`.hug/tasks/`): `hug task ls`, `hug task next`, `hug tui`.

# Done

## 2026-12-02: Version 1.17, temporal_merge INSERT uses the bound column defaults (tag v1.17 at 44f6114, CI 46790195090 green; hug kgv6rm)

- A column with a DEFAULT that the merge's payload does not give takes, per inserted row, the value its bound default
  expression gives, as a plain INSERT does (C helper sql_saga.__internal_column_default, SECURITY INVOKER, PUBLIC).
  Before, the executor re-parsed the default's text under its own search_path, so a default calling an unqualified
  function from another schema failed ('function next_ref() does not exist'), and a nullable volatile default was
  stored NULL. Test 170; upgrade gate RED on 1.16 code.
- Acceptance: fast 155/155, PL/pgSQL 154/154, native 8/8, isolation 4/4, upgrade matrix 17/17 GREEN (7,050 checks),
  restore 25/25, two archive builds byte-identical to the install (05ae141c..., ded07266...). Benchmark 112,
  three interleaved pairs in one session: SEED 8.07-8.74 s vs 7.92-8.91 s, UPDATE 4.62-4.84 s vs 4.55-5.23 s.

## 2026-12-02: Version 1.16, columns the source does not give (tag v1.16 at 2f4657e, CI 46779333744 green; hug y7hbe9, 4e3hxk)

- A column the source does not have keeps the target's value in every mode; a NULL source column is a value for
  UPSERT/REPLACE and kept by PATCH. The PL/pgSQL planner matches the native one (y7hbe9, test 168).
- New time takes the column defaults its INSERT stores, so an added stretch equal to its neighbour coalesces with it
  (4e3hxk, StatBus dbmsxy tests 304/307): C helper sql_saga.__internal_column_defaults (SECURITY INVOKER, PUBLIC,
  non-volatile defaults of insertable columns only), used by both planners; test 169, upgrade gate RED on 1.15 code.
- The PL/pgSQL planner is kept as a test oracle (6qhssr): make test-plpgsql and its CI job; per-role plan cache (js3wx3).
- CI runs as 21 parallel jobs, the upgrade check one job per released baseline: about 14 min instead of 86 (frb2e9).
- Acceptance: fast 154/154, PL/pgSQL 153/153, native 8/8, isolation 4/4, upgrade matrix 16/16 GREEN (6,589 checks),
  restore 24/24, two archive builds byte-identical to the install. Benchmark 112 unchanged (same session: SEED
  8.07-8.23 s vs 8.08-8.21 s, UPDATE 4.53-4.54 s vs 4.52-4.68 s).
- Found and filed, not in 1.16: kgv6rm (the executor re-parses DEFAULT text under its own search_path; a nullable
  volatile default is stored NULL on new time).

## 2026-11-25: Version 1.15, temporal_merge correctness (tag v1.15 at 7011af1, CI 45538893307 green; hug pj849j: 7rzgv5, rtwrp6, 2hxkwx, aqqsgb, xb9v0m, mfky60, 40nwvn, t8b97s, 9qjh32, 4h7png, bjd8v7)

- Delete modes: DELETE_MISSING_TIMELINE deletes all uncovered time of a source entity (rtwrp6);
  DELETE_MISSING_ENTITIES applies to every MERGE_ENTITY_* mode (2hxkwx); other modes refuse a delete mode (22023).
- Concurrent writers (7rzgv5, doc/design/temporal-merge-concurrency.md): advisory stripes per key and FOR UPDATE on the
  entities a batch names, before planning; READ COMMITTED gives the serial result. A natural key also locks the
  identity of each entity it finds, so writers naming one entity by different keys cannot deadlock (9qjh32, isolation
  spec temporal_merge_key_kinds). The lock step materializes distinct multi-column keys (t8b97s: 95 s to 3.2 s).
- A source row is resolved by every key it names; disagreeing keys give ambiguous/inconsistent ERROR feedback (mfky60).
- A natural key holds one value per entity (40nwvn, owner's decision): reverse guard <key>_nk_consistency_excl, the
  update adds it and refuses entities with two values, preflight lists them; values written only inside source time,
  NULL never clears. XOR keys enforce at most one exclusive column per row: <key>_xor_check, update step, preflight,
  per-row ERROR from both planners (bjd8v7, a gap since 9d8adef).
- The two planners agree: native target read once per key set (aqqsgb: 6 s to 0.1 s), PL/pgSQL one equijoin per key
  (38 s to 0.4 s); entity_keys name one entity (4h7png); a natural key sharing columns with a composite primary key
  matches on all its columns; ambiguity lists in jsonb order. make test-native runs on macOS (xb9v0m).
- Reviews by independent agents: tmp/review_1_15.md (deadlock B1, feedback S1), tmp/review_1_15b.md (composite key S1,
  XOR N1/N2); all fixed with tests that fail before the fix. Upgrade gates RED on 1.14 code (one value per key 4
  checks, XOR 6), GREEN on 1.15; restore harness knows the 1.15 layout and fails on an unknown one.
- Benchmarks against a v1.14 build, fresh database per version: 112 SEED 7.3 s (9.8 s on 1.14), 114 equal or faster,
  101/102 within spread; natural-key table native 1.3-1.6 s per batch (0.8 s on 1.14, which wrote NULL over the stored
  new key: now pieces split at the key boundary, 2,000 inserts instead of 1,000); PL/pgSQL keyed by old_code 85-107 s
  to 2.2 s, keyed by id 1.9 s (failed on 1.14).
- Acceptance at 7011af1: make test fast 152/152; isolation 4/4; test-native 8/8; test-generator OK; local upgrade
  matrix 15/15 GREEN (6097 checks, every release 1.0-1.14); restore 23 passed, 0 failed (old_dump_114 added); two
  git-archive builds of sql_saga--1.15.sql and sql_saga--1.14--1.15.sql byte-identical to the tested install.

## 2026-11-24: Version 1.14, updates as a chain of steps; natural keys bound (tag v1.14 at 87085d0, CI 45314858890 green; hug 2q5nvf: qnzn33, mnntde, a5sdk3, k5zndr)

- Updates as a chain (qnzn33, doc/design/update-chain.md): one step per release, run in sequence by
  `ALTER EXTENSION sql_saga UPDATE` in one transaction, instead of a direct script from every older release. versions/
  holds the released install scripts and the released steps 1.0--1.1 to 1.12--1.13, each as its tag shipped it with
  four documented changes (native check "this release or newer", one integrity gate in the last step, hints without a
  version, the 1.0/1.1 corrections of the direct scripts); devops/chain_steps.py derives them from the tags (SHA-256)
  and checks. 142 MB, 105 files -> 17 MB, 27 files. devops/update_step.py builds the new step from the previous
  install script and src/ (no routine lists; version only in sql_saga.control). make install removes stale scripts;
  make test-native-symbols checks the 34 C symbols released scripts bind. Per-release generators removed (in tags).
- Natural key always bound to its primary key (mnntde): enforce_consistency_with_primary_key removed; composite
  primary keys bound (one guard per stable column, either order, distinct names after truncation); check_integrity
  reports an unbound key. Bug since v1.0 fixed on the way: a natural key added before its primary key got its guard
  but kept catalog '{}'. The step binds unbound keys, records existing guards, refuses by name on conflicting rows;
  the preflight lists them.
- check_integrity reports a disabled era synchronization trigger with the ENABLE TRIGGER repair (a5sdk3).
- The step converts jsonb provenance values that 1.9 stored as JSON strings into objects, base and history, without
  firing triggers, ONLY the era table (k5zndr).
- Reviews by independent agents: chain (tmp/review_update_chain.md: DROP ROUTINE, refusal of drops other objects use,
  fragment before-section) and 1.14 code (tmp/review_1_14.md: ONLY in the repair, guard name collisions, useless
  guards); all fixed with tests that fail before the fix.
- Gates RED on 1.13 code, GREEN on 1.14: natural keys (5 checks), sync trigger (2), provenance (2, plus inheriting
  table). Acceptance at 87085d0: make test fast 147/147; test-generator (17 + 7 tests, chain_steps --check); 34/34 C
  symbols; local upgrade matrix 14/14 GREEN (5408 checks, every release 1.0-1.13 through the chain); restore 22
  passed, 0 failed (old_dump_113 added); two git-archive builds of sql_saga--1.14.sql and sql_saga--1.13--1.14.sql
  byte-identical to the tested install.

## 2026-11-22: Version 1.13, era drop protection (tag v1.13 at a96e1cf, CI 45074292407 green; hug p60d2m)

- Bug since v1.0: user DDL could drop an era's bounds check (NOT isempty), boundary check (from < until),
  synchronization trigger, or its range or valid_to column (by CASCADE from the column or from DROP FUNCTION of the
  generated sync function; a range-only era's column even without CASCADE). check_integrity reported it, but until then
  empty ranges and from >= until rows were accepted. Test 094 s9 said "-- fails" and never failed; test 038 pinned two
  of these drops as allowed "cleanup". Found while writing the 094 header (7yz6xb).
- Fix: src/2e_drop_protection.sql refuses each with a message naming the era and drop_era (priorities 21 to 24, after
  the range type, so DROP TYPE ... CASCADE still names the type). drop_synchronize_temporal_columns_trigger clears the
  trigger name before its DROP TRIGGER (metadata first). Attribution joins schema, table and name.
- Tests written first and RED on 1.12: 094 (s9, s9_boundary, s9_sync_trigger, s9_range_column), 038 (5 era rows,
  incl. function cascade and range-only era). Upgrade gate RED check: with the frozen v1.12 install script (the 1.13
  library, which has no native change) all four drops succeed; the matrix's v1.12 path, built from tag 676370d, passes
  the gate after the update.
- Review (tmp/journal.md): sanctioned paths probed and unchanged (drop_era RESTRICT/CASCADE/cleanup, sync drop/re-add,
  DROP TABLE, DROP SCHEMA CASCADE, renames, pg_restore --clean via 029). Out of scope: DISABLE TRIGGER (filed a5sdk3:
  check_integrity does not report a disabled sync trigger), session_replication_role=replica.
- Packaging: versions/ 1.12 artifacts built twice from v1.12 (676370d), byte-identical; 1.13 replaces two routines;
  no catalog (format 1.9) or native change. Preflight accepts 1.12; upgrade_test.sh v1.12 baseline and 1.13 gate
  (first run caught a harness bug: q() returned the CASCADE NOTICE line, fixed at a96e1cf); restore old_dump_112.
- Acceptance: make test fast 147/147; generator suites 11/11 + make wiring; local upgrade matrix all 13 baselines GREEN
  (v1.0 rerun alone after its first native build was killed by the session reload); restore round trip 21 passed,
  0 failed; CI 45074292407 green on every step; v1.13 rebuilt from git archive gives 14/14 artifacts byte-identical
  to the tested install.
- End to end (tmp/accept_113.sql, the attack from the bug report): drop the sync trigger and both checks, then insert
  an empty range with from > until. Fresh 1.12: 3 drops succeed, 1 bad row accepted. Fresh 1.13 and a 1.12 database
  updated in place to 1.13 (check_integrity clean): all 3 drops refused with the named errors, 0 bad rows.

## 2026-11-22: Purpose headers on the complex and expected-failure tests (no release; hug 7yz6xb)

Every test with intentional failures or an intricate setup now says at the top what it proves. Audit of the
candidates: 139, 146, 061 and 066 already had a description header, and 010 and 016 state their purpose in their
first comments. Added headers:
- 117 (check_integrity adversarial): what each case corrupts, the pass/fail row format of `integrity_g4.attempt`
  (exact P0001 message, catalog snapshot unchanged), the pinned PUBLIC function set, deterministic first error,
  and attribution-safe drops.
- 051 (for_portion_of view): its 13 scenarios, and that the `expect_error` errors are required refusals.
- 052 (current view): the lifecycle it walks and its three required refusals.
- 088 (temporal_merge key columns): scenarios 1-4 and 7 are required refusals, 5 and 6 the valid cases.
- 094 (drop protection): the protected objects, which SAVEPOINT blocks are required refusals and which only scope
  setup. Writing it found a bug: block s9, commented "-- fails (bounds check constraint)" since v1.0, has never
  failed. User DDL can drop an era's bounds check, boundary check and sync trigger; check_integrity detects it, but
  until then empty ranges and from >= until rows are accepted (probed on v1.12). Filed as hug p60d2m (needs a
  release); the s9 comment now says so instead of claiming a refusal.

Validation: the expected-output diffs of 051, 052, 088 and 094 (which echo their SQL) are exactly the new comment
lines (7, 4, 5, 8) plus the changed s9 comment; `make test fast` passes. Also removed a stray empty
`expected/099_api_documentation.out` (no such test).

## 2026-11-22: Acceptance of 1.10-1.12 end to end (released v1.12 against released v1.9)
- One script of public-interface checks (provenance typing, dropped DEFAULT, generated column, check_integrity;
  array/composite/jsonb/numeric through temporal_merge on update and on a new entity's later slice; nested jsonb nulls
  under PATCH and in coalescing; top-level NULL under PATCH still keeps the old value), run under both planners:
  fresh v1.12 24/24 PASS; released v1.9 (own tag binaries) FAIL on jsonb provenance typing (both planners), generated
  column (aborts every write), numeric 12345678901234567890.1234... stored as 123456789012345670..., jsonb later slice
  stored as a string and a nested-null piece stored as "{}" (native), and "malformed array literal" plus [1, {}]
  (PL/pgSQL)
- StatBus-shaped path: a 1.9 database (provenance columns, numeric turnover, current view) updated in place to 1.12:
  existing rows unchanged, check_integrity clean, temporal_merge stores the 20-digit numeric exactly, the current view
  writes, the changed piece carries the writer's provenance, check_integrity clean after the writes
- The v1.12 tag rebuilt from git archive gives the 13 SQL artifacts byte-identical to the tested install

## 2026-11-22: Version 1.12, PL/pgSQL planner keeps nested jsonb nulls (tag v1.12 at 676370d, CI 44996552757 green; hug y37p3x)
- Since v1.0 the PL/pgSQL planner stripped payloads with jsonb_strip_nulls, which also removes nulls nested inside a
  jsonb column's value: MERGE_ENTITY_PATCH stored [1, {"k": null}] as [1, {}], and adjacent pieces that differed only by
  such a null were merged. The native (default) planner was right. Now only top-level null keys are removed, at all
  ten payload sites in src/2k; jsonb_strip_nulls stays as the fast path when jsonpath finds no deeper null
  (200000 payloads: 118 ms against 49 ms for jsonb_strip_nulls, 420 ms for an unconditional key filter)
- Test 162 gained both cases (failing first), identical under both planners. Release gate from every baseline: PATCH
  of [1, {"k": null}] under the PL/pgSQL planner; on the v1.11 binaries the same steps store [1, {}]
- Test 063 was flaky on planning-time buffer counts (3 of 8 runs failed on released v1.11); those lines are masked,
  8 of 8 pass
- Acceptance (local): 147 fast regressions; generator suite 1.4-1.12 and wiring; upgrade paths 1.0..1.11 -> 1.12 GREEN,
  0 FAIL; restore 20/20 incl. old dumps 1.0..1.11. Benchmark 101 under the PL/pgSQL planner (load 11-28): PATCH parent
  831-880 ms against 838-890 (v1.11), child 868-1000 against 867-1000; native planner unchanged (267/274-282 ms)
- doc/upgrade.md describes 1.12, the 1.11 guide is frozen as doc/upgrade-1.11.md

## 2026-11-22: Version 1.11, temporal_merge typed data payload (tag v1.11 at 61343fa, CI 44983601001 green; hug 7t5hd7, nw3qmt)
- Since v1.0, the two planners put different JSON in the plan and the executor read it through `->>` and a text cast:
  the PL/pgSQL planner failed on every array or composite column and on a jsonb holding a JSON string ("malformed
  array literal"); the native (default) planner rounded numeric through f64 (12345678901234567890.1234... stored as
  12345678901234567000, 1.10 as 1.1) and stored a jsonb value of a new entity's later slice as a JSON string
- Fix: the native reader carries numeric exactly and json/jsonb as themselves; the executor (src/2l and
  native/src/executor_cache.rs) reads arrays, composites, json and jsonb (and domains over them) with their type via
  jsonb_populate_record, and keeps the fast text cast for scalars (exact for both planners' scalar forms, checked
  under DateStyle SQL/DMY, IntervalStyle sql_standard and an offset time zone). A first version decoded every column
  through jsonb_populate_record and cost about 2-4% on temporal_merge; reverted to per-type
- Test 162 (failing first) runs one scenario under both planners with identical output; native unit tests for the
  reader (CI). Release gate: from every baseline, an array and a 20-digit numeric after the update; on the v1.10
  binaries the same steps give 12345678901234567000 and "malformed array literal"
- Not in 1.11: the PL/pgSQL planner strips nulls nested inside a jsonb value (hug y37p3x)
- Acceptance (local): 147 fast regressions; generator suite 1.4-1.11 and wiring; upgrade paths 1.0..1.10 -> 1.11 GREEN,
  0 FAIL; restore 12 cases plus old dumps 1.0/1.1/1.2/1.7/1.8/1.9/1.10. Benchmarks, 3 runs each (load 15-28):
  temporal_merge PATCH parent 264-266 ms against 262-265 (v1.10), child 275-278 against 274-277; seeds and DML equal
  within noise
- Release checklist in doc/upgrade.md records the 1.9-1.11 lessons; doc/upgrade-1.10.md frozen

## 2026-11-22: Version 1.10, provenance trigger corrections (tag v1.10 at 39da88a, CI 44971023328 green; hug 9msfzx)
- Probing the 1.9 trigger beyond test 161 found three defects in released 1.9, fixed with hand-written failing
  scenarios first (161: 15-17, both planners): a jsonb provenance DEFAULT was stored as a JSON string (the DEFAULT
  was evaluated as text; now `to_jsonb(DEFAULT)` keeps the type); a provenance column whose DEFAULT was dropped after
  registration stored NULL silently (writes now refused with the repair, and `check_integrity()` reports it); a
  generated column passed registration (pg_attrdef also holds generation expressions) and then broke every write
  (now refused at registration). Rows written by 1.9 are not rewritten
- Routine-only update (provenance_trigger, the shared provenance validation, check_integrity); catalog_format stays
  1.9, so a 1.9 dump restores plainly. First two-digit minor version: the spec tests check every guard and lock
  names exactly `1.10`; the harness compares versions numerically and maps versions to catalog layouts
- Also found, not fixed here: the PL/pgSQL-planner executor fails on array columns in every release (hug 7t5hd7)
- Acceptance (local): 146 fast regressions; generator suite 1.4-1.10 and make wiring; upgrade paths 1.0..1.9 ->
  1.10 GREEN, 0 FAIL (the 1.9 path shows the defect before and the fix after); restore round trips 12 cases plus old
  dumps 1.0, 1.1, 1.2, 1.7, 1.8, 1.9. Benchmarks 100 and 101, v1.9 then 1.10 (load average 13-25): PATCH parent
  265-274 against 262-270 ms, child 276-280 against 274 ms in three of four runs (one 314 ms outlier); seeds and DML
  within 1-5 ms
- doc/upgrade.md describes 1.10, the 1.9 guide is frozen as doc/upgrade-1.9.md

## 2026-11-21: Version 1.9, provenance columns (tag v1.9 at fb9b351, CI 44953800430 green; hug s4bvm1)
- Eras can name provenance columns (`add_era(..., provenance_columns => ...)`, `set_era_provenance_columns`): ephemeral
  columns with a DEFAULT that the managed trigger `<era>_provenance` fills, evaluated as the writing role, on every
  changed or new piece; untouched pieces keep theirs, and pieces with different provenance are not merged. Both
  planners strip provenance on changed pieces; the executor marks untouched INSERTs. check_integrity, drop
  protection and rename following cover the trigger and columns. Design doc/design/provenance.md; test 161 runs every
  scenario under both planners
- Catalog: `era.provenance_columns name[]` after `catalog_format`; catalog_format 1.8 -> 1.9. PUBLIC set extended by
  `set_era_provenance_columns` and the new `add_era` signature (test 117)
- Update scripts: `direct_update.py` gains `replaced_routines` (a signature change drops the old routine after
  comparing its EXECUTE privileges with those a new function gets there, read from a probe, as 1.2 did; any difference
  refuses with the reset and reapply statements) and `commented_routines` (comments from src, then the public
  functions' copy). The 1.1 privilege cases now meet two refusals when default privileges changed (add_system_versioning,
  then add_era) and follow both hints. Preflight accepts the 1.8 shape and lists the add_era privileges it would refuse
- Harness fixes found on the way: v1.0's Makefile does not build its native library, so the 1.0 fixtures loaded the
  candidate's (which reads `provenance_columns`); `upgrade_test.sh` now builds the tag's own. The old-dump
  comparison sorted rows within each COPY block (heap order differs after the 1.9 catalog UPDATE)
- Acceptance (local): 146 fast regressions; generator suite 1.4-1.9 and make wiring; upgrade paths 1.0..1.8 -> 1.9
  GREEN, 0 FAIL; restore round trips 12 cases plus old dumps 1.0, 1.1, 1.2, 1.7, 1.8. Benchmarks 100 and 101, v1.8
  then 1.9, two runs each (load average 23-28): temporal_merge PATCH 263-291 ms against 266-266 ms (parent) and
  274-277 against 277-277 ms (child); seeds 102-107 against 102-103 and 119-120 against 116-120 ms; DML steps within
  1-3 ms except one 1.9 outlier (Child INSERT with index 73 ms in run 1, 45 ms in run 2, 45 ms both v1.8 runs)
- doc/upgrade.md describes 1.9, the 1.8 guide is frozen as doc/upgrade-1.8.md

## 2026-11-18: Version 1.8 (tag v1.8 at ea6542e, CI 44390659266 green)
- `sql_saga.era` loses `audit_schema_name` and `audit_table_name` (left from the periods extension, never written).
  The update drops them only when every row is NULL; catalog_format 1.4 -> 1.8, so a plain restore of an older dump
  is refused at the era COPY (it names the dropped column) and the documented old-dump procedure restores it
- `ALTER TABLE <history> SET UNLOGGED` on a system-versioned table's history is refused at once
  (`Run: ALTER TABLE X SET LOGGED;`). The old check read the never-populated columns and never fired.
  `check_integrity()` reports an unlogged history table (event triggers bypassed) with that repair. Test 160
- temporal_merge builds its key-column SQL in declared order. `string_agg` over `unnest(columns) JOIN pg_attribute`
  had no ORDER BY, so the generated join condition followed the join strategy (test 063 failed in CI runs
  42399588469 and 44353986606); a probe toggling hash, merge and nested-loop joins gave two orders before, one after
- Update scripts: `direct_update.py` gains a schema fragment and `changed_tables` (a catalog table change outside them
  fails generation). The fragment runs after the routine delta: the DROP COLUMN fires the event triggers, which in
  the first matrix run still ran the 1.7 health check and failed every path. Preflight accepts 1.7 and lists audit
  values and unlogged history tables. Frozen v1.7 artifacts built twice from bc0fc53, byte-identical
- Native library built unstripped: before Rust 1.98, cargo's strip leaves the Mach-O string pool 4-byte aligned and
  macOS 27's dyld refuses it (rust-lang/rust#157750); upgrade and restore harnesses build released tags the same way
- Acceptance (local, private stage): 145 fast regressions; generator suite and make wiring; upgrade matrix 1.0..1.7
  -> 1.8 GREEN, 0 FAIL; restore round trips 12 cases plus old dumps 1.0, 1.1, 1.2, 1.7. Benchmarks: 111 scaling
  flags one doubling step at random under load average 350-415 (45 users); A/B back to back, v1.7 then 1.8, three
  rounds: 0/6 flagged each, 39.9/47.0/47.6 s against 39.0/49.3/48.1 s. Other 12 benchmarks pass
- doc/upgrade.md describes 1.8, the 1.7 guide is frozen as doc/upgrade-1.7.md; every tmp/ design citation in installed code
  now points at doc/design/ (five comments in four routines, hug bqtzce)

## 2026-11-16: hug tasks and design documents (no release; nothing installed changes)
- Open work moved from todo.md to hug tasks (branch `hug/tasks`); AGENTS.md, CLAUDE.md and CONVENTIONS.md say how.
  Memory was already wired (771 project memories)
- `doc/design/`: five reviewed designs (history access, manual schema changes, drop protection and check_integrity,
  restore, catalog column order) with an index, checked against the 1.7 code. Citations in src, sql, expected, devops
  and doc point there; 5 inside function bodies released in 1.7 wait for the next change to them (hug bqtzce).
  Cited benchmark kept as `devops/bench_regular_fk_cascade.sh`. CI 43872663796 green on 74b0212
- The local PostgreSQL 18 server had stopped on 2026-11-15 (system out of file descriptors); restarted, benchmark
  settings intact

## 2026-11-15: Clean-code pass after 1.7 (no release; nothing installed changes)
- One direct-update builder, `devops/direct_update.py`; `generate_update_scripts_1_6.py` and `_1_7.py` now hold only
  their release data (about 130 duplicated lines gone). Proof: the 1.6 file on the v1.6 tree reproduces all six frozen
  `versions/sql_saga--*--1.6.sql` byte for byte, and the eight 1.7 scripts keep their SHA-256. 1.4 and 1.5 generators
  stay as released. Makefile keeps only the 1.7 rule (90 unreachable lines for 1.2-1.6 removed; old releases build
  from their tags). Maintainer release recipe added to `doc/upgrade.md`
- Removed 12 tracked expected files no test produces (renamed tests, alternates for the removed plan cache) and 3
  untracked empty ones; `__pycache__/` ignored; merged branches deleted locally and on GitHub (current-view-batch,
  for-portion-delete, view-batch-merge, rust-sweep-line-planner, speedup). Kept: `prototype-valid-ranges` (2 commits
  not in master), `prototype/defer-temporal-checks` (shelved, reference) and the 10 old stashes
- `tmp/` 1.4 GB / 28,065 entries archived to `/Users/jhf/ssb/sql_saga_archive/sql_saga_tmp_2026-11-15.tar.zst` (148 MB,
  listing verified), then pruned to the entries tracked files cite plus current evidence (2.4 MB). On 2026-11-16 the
  design notes moved to `doc/design/` and their tmp/ copies were removed (still in the archive). Two stale git
  worktrees in tmp/ (Oct 17/21) unregistered; their uncommitted diffs kept as `tmp/worktree_*_uncommitted.patch`
- Not done, by decision: one shared helper for the two view apply triggers. It would have to be executable by PUBLIC
  (both triggers run as the caller), widening the PUBLIC function set test 117 pins; it changes released routine
  bodies, so it needs a 1.8 release; and the shared part is about 25 lines of two differently shaped triggers
  (two ordered queues vs one, two modes vs one, ephemeral columns vs founding id)
- AGENTS.md test slots through 159; real test names in AGENTS.md and CONVENTIONS.md examples

## 2026-11-13: Version 1.7 (tag v1.7 at bc0fc53, CI run 43446262515 green)
- Batched INSERT through the current view, consistent with the 1.6 for_portion_of view: the row trigger only queues
  each new row (starting now), and one `AFTER INSERT FOR EACH STATEMENT` apply trigger (`<row trigger>_apply`)
  applies the statement with one MERGE_ENTITY_UPSERT `temporal_merge`, each row its own founding id. Results equal
  1.6 row by row (new entity, existing entity, same entity twice: last row wins, RETURNING). 300 rows 60-74 ms
  (1.6: 6.2-7.3 s); single-row cost unchanged. UPDATE and DELETE through the view unchanged. Test 159
- Nested insert through the same view refused (`object_in_use`); missing apply trigger refused; check_integrity,
  drop protection, trigger-rename following and view reshape know the apply trigger
- Direct update scripts from 1.0-1.6 (frozen v1.6 artifacts, two builds byte-identical,
  `devops/generate_update_scripts_1_7.py`); the update adds the apply trigger to existing current views in place
- Acceptance: 144/144 regressions; local private-stage upgrade matrix 2,742 checks, 0 failures; branch CI
  43440617841 green (generator, regressions, restore, seven released-binary upgrades, concurrency); benchmarks 13/13
  after re-running 111 twice (one scaling step flagged under load average ~50, passed twice at ~25); 1.6 performance
  baselines kept. Evidence: `tmp/journal_current_view_batch.md`, `tmp/cv_insert_perf_1[67].out`

## 2026-11-13: Version 1.6 (tag v1.6 at 252c0f7, CI run 43425840814 green)
- Batched writes through the for_portion_of view: the row trigger only queues each matched row's portion, and one
  `AFTER UPDATE FOR EACH STATEMENT` apply trigger (`<row trigger>_apply`) applies the statement with one
  `temporal_merge`, removals then changes. 300 rows about 0.1 s (1.5: 2.9 s), 3,000 rows about 1.2 s, linear at about
  0.4 ms/row; single-row cost unchanged. Test 158
- A base-table trigger writing through the same view is refused (`object_in_use`); the row trigger refuses when the
  apply trigger is missing; check_integrity, drop protection and rename following know the apply trigger. Owner: code
  on the base table uses temporal_merge directly, the view is the simple interface (PostgREST)
- Direct update scripts from 1.0-1.5 (frozen v1.5 artifacts, `devops/generate_update_scripts_1_6.py`); the update adds
  the apply trigger to existing views in place (view OID, grants, other triggers and data kept). Catalog format 1.4
- Acceptance: CI 43420195486 (branch) and 43425840814 (master head): 143/143 regressions, all six released-binary
  upgrades GREEN, restore round trips, concurrency; generator 53 tests plus wiring; benchmarks 14/14 linear, within
  noise of the 1.5 baselines. Evidence: `tmp/journal_view_batch.md`, `tmp/v16_*`

## 2026-11-13: Version 1.5 (tag v1.5 at 545839a, CI run 43397369063 green)
- for_portion_of view delete protocol (STATBUS-611): `UPDATE view SET id = NULL, valid_from = S, valid_until = E
  WHERE id = 10` removes the record over [S, E) with `DELETE_FOR_PORTION_OF`; no dates removes the whole matched
  history. Composite identities use OLD's values. Changing another column at the same time is refused as ambiguous.
  The caller needs DELETE on the table plus the UPDATE/INSERT a split performs; RLS applies. Fixes the 1.4 silent
  no-op (`UPDATE 1`, nothing changed). Test 157
- Direct update scripts from 1.0, 1.1, 1.2, 1.3 and 1.4; frozen 1.4 artifacts; catalog format stays 1.4; portable
  fail-closed scan refusing cascading DDL in migrations
- Acceptance: CI 43320411030 and 43397369063: 142 regressions, 5 native, 42 generator/safety plus wiring, all five
  released-binary upgrades, existing 1.4 views upgraded in place (OIDs, grants, data kept), six split restores 20/20,
  concurrency suites. Ordinary view UPDATE +1.16% (219.0 vs 221.5 ms for 30 rows). Evidence:
  `doc/for-portion-delete-validation.md`

## 2026-10-27: Version 1.4 (tag v1.4 at 8759b7b)
- Regular-to-temporal foreign keys: `ON DELETE CASCADE`; TRUNCATE of a referenced parent refused, as native
- Security from three review rounds: sql_saga runs actions on user objects as the calling user (D0/D1), so
  PostgreSQL decides permissions; public entry points are caller-recording C trampolines over private workers; FK
  triggers refuse foreign use; history written as the history table's owner; no SECURITY DEFINER with a writable
  search_path; predicates canonicalized; FORCE RLS parity at FK creation (Q7). Release gate test 149: allows and
  refuses exactly what PostgreSQL does, for every kind of user
- Correctness: partitioned/predicated referencing refused, per-transaction FK verification, kept plans freed, XOR
  MATCH SIMPLE documented, messages name tables schema-qualified
- Direct update scripts from 1.0-1.3. Acceptance: 141 regressions, native 5, generator 28, all four upgrade paths,
  six split restores 20/20, concurrency suites; drop gate 13.5 ms (<15 ms). Evidence:
  `tmp/release_1_4_accounting.md`, `tmp/bench_d1_final.md`

## 2026-10-21: Version 1.3 (tag v1.3 at 102e0df, CI run 39587241942 green)
- XOR unique-key constraint order preserved and FK columns paired in that order; historical mispairing diagnosed with
  executable repairs
- Regular FKs enforced by deferred child-side constraint triggers instead of CHECK helpers (restore-safe, REPEATABLE
  READ orphan race closed, bounded two-session concurrency harness in CI)
- Managed views follow ADD/DROP/RENAME/TYPE column changes, keep the parsed current-clock binding, refuse user
  dependants precisely; both view types removed on cascading era removal
- Native planner/executor caches invalidated by structured fingerprints on schema changes, rollback and other-session
  DDL (one-row merge +0.42 ms measured)
- Catalog-format safeguard refuses wrong-version restores; integrity checks cover event-trigger shape and enablement;
  unmanaged history policies named with a quoted manual repair
- Direct generated update scripts from 1.0, 1.1 and 1.2 (authenticated frozen inputs, read-only preflight, final
  integrity gate); 1.0 canonical-ACL guard refuses custom privileges with an owner-controlled recovery
  (`doc/upgrade.md`)
- Acceptance: three-version upgrade matrix 468/478/426, restore 15/15 with every split case 20/20, full regression
  and benchmarks 134/134, generator 56, native 5. Evidence: `tmp/fable_release_evidence_final.md`,
  `tmp/v13_upgrade_harness/logs/final2_claims.txt`. Linux CI caught a GNU make 4 sub-second mtime bug, fixed in
  102e0df before tagging
- No external release notice sent (needs separate owner approval)

## 2026-10-20: Version 1.2
- Drop protection judged per statement (no statement-scoped race); unforgeable policy-sync guard
- `check_integrity()`, attribution-based tolerant drops; final integrity gate in the 1.1/1.0 to 1.2 update
- Column snapshot for system-time families (restore column order compared as a set)
- Managed relation rename/move refused with the safe move sequence; `history_table_must_exist`
- Every system versioning create/drop announced with a NOTICE
- Renames followed: FK child columns, referenced key columns (helper regenerated), era range/boundary columns
- Shared regular-FK helpers upgrade cleanly (1.0 and 1.1); quoted helper names can be shared
- Security: history policy/RLS protection no longer bypassable via `sql_saga.managing_history_policies` (1.1 bug)
- Parallel restore without deadlocks (`sql_saga.parallel_restore`, `sync_all_history_policies()`); the documented
  serial/single-transaction workaround for regular-FK CHECK load order was later found insufficient, prompting 1.3
- Upgrade refuses customised `add_system_versioning` privileges with a whole-set hint; exact pre-upgrade check is a
  rolled-back `ALTER EXTENSION UPDATE` (`doc/upgrade.md`)
- Drop API timing harness (15 ms ceiling), upgrade/restore harnesses extended

## 2026-10-15: Privileges, RLS on history, restore, manual schema changes
- ACL health check replaced by access-time privileges (STATBUS-481/482 REVOKE incident fixed; GRANT/REVOKE need
  no action): derived views security_invoker and granted to PUBLIC, gated history view, history RLS
  with token-named policy copies, FORCE mirrored, fail-closed read check, `sync_history_policies` (af8998c)
- P1 shared plan cache removed (7e107de); P2 current-view INSERT on range-only primary key (c48af0a)
- write_history crash with differing column positions (1a18968)
- User policies on history refused, also when created with event triggers off (de87212)
- Plain restore of a regular FK plus system versioning (0e994cc)
- `pg_restore --clean` supported, opt-in `sql_saga.clean_restore` for psql-fed scripts, hardened regrant (b1ed797)
- Manual schema changes: by-name history writer, `rebuild_system_versioning_views`, actionable errors (2b442f4)
- Relation names in messages quoted once (79cdb0d)
- `sql_saga_native` is an internal library, no control file, no cargo-pgrx (75a7bff)
- Parallel restore documented as a PostgreSQL pg_dump limitation with a workaround (347027b)
- Regular FK helper runs as the referenced table owner, PUBLIC-executable; no parent SELECT needed (eac0ca8)
- Version 1.1 with `sql_saga--1.0--1.1.sql`, frozen v1.0 script in `versions/`, preflight, `doc/upgrade.md`,
  `make test-upgrade` (ae56001); benchmark baselines refreshed (ce66fee)
- CI on Linux runs native unit tests, regression, restore round trips and the upgrade harness
- `devops/benchmark_settings.sh` enables or disables the benchmark server settings (539b89a)

## 2026-02-22: Executor Optimization & Pre-Merge Hardening
- Native Rust executor introspection cache (zero SPI on cache hit)
- Partition-by-NULL optimization for XOR nullable identity columns
- Mutually exclusive partition filters for non-XOR correctness
- PATCH_FOR_PORTION_OF extending-range bug fix
- REPLACE/DELETE_FOR_PORTION_OF extending-range regression tests
- Benchmark EXPLAIN log support for native planner

## 2026-01-22: System Time Feature Complete
- Completed system_time (system versioning) with full test coverage
- Drop/rename protection for history tables, views, query functions, triggers
- Health checks: GRANT/REVOKE/ownership propagation to history objects
- Era-level `ephemeral_columns` (fixes statbus coalescing regression)
- New test: 023_system_versioning_query_functions.sql

## 2026-01-21: temporal_merge ANALYZE Optimization
- Added ANALYZE to temp table before executor DML (5x speedup)
- Fixes PostgreSQL underestimating row counts on temp tables

## 2026-01-20: temporal_merge Performance Optimizations
- Hash join optimizations: `=` instead of `IS NOT DISTINCT FROM` (470-500x speedup for specific queries)
- Pre-extract entity_keys in subquery (30-38% speedup)
- Move DEFAULT column exclusion to planner

## 2026-01-20: Statbus FOR_PORTION_OF Bug Fixes
- Fix name merging bug: compute intersection with OLD row's timeline
- Fix ephemeral column preservation: preserve target values when no source data
- Support explicit NULL assignment via UPDATE_FOR_PORTION_OF mode

## 2026-01-19: Performance Optimization Phase Complete
- Regular DML: ~24,000-45,000 rows/s
- temporal_merge batched: ~2,650-8,310 rows/s
- Removed unused FK trigger columns (fk_insert_trigger, fk_update_trigger)
- Template-based sync triggers: 2.3x faster INSERTs, 2.2x faster UPDATEs
- Eclipse detection optimizations with composite indexes

## 2026-01-18
- Eliminate LATERAL jsonb_populate_record (~48% UPDATE speedup)
- Pre-computed valid_range columns in temporal_merge_plan
- Add compound index (id, valid_range) to unique keys (~20x speedup)

## 2026-01-17
- Split-path approach for resolved_atomic_segments (~10x speedup)
- CASE→OR optimization (36-56% speedup)
- Range-only view tests and same-day DELETE fix
- Makefile `renumber-tests-from` target

## Earlier
- PostgreSQL 18 native temporal features (WITHOUT OVERLAPS, temporal FKs)
- Smart MOVE batching with multirange types
- System versioning implementation
- C-based FK triggers
- Event trigger support
- `[valid_from, valid_until)` period semantics

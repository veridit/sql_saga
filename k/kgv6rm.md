---
id: kgv6rm
title: "temporal_merge INSERT re-parses column DEFAULT text under its own search_path"
state: "done"
type: feature
priority: ""
assignee: ["sabertooth"]
labels: []
group: ""
rank: "zzzzzzzy"
created: 2026-12-02
updated: 2026-12-02
model: "claude-opus"
done_at: "2026-12-02T02:32"
---

## Goal
temporal_merge inserts new time with each column DEFAULT as PostgreSQL bound it, whatever the search_path.

## Purpose
The executor splices pg_get_expr(adbin) text into COALESCE(payload, <default text>) and runs it with search_path = <target schema>, public. A default naming a function in another schema unqualified fails: 'function next_ref() does not exist'. Found while fixing 4e3hxk; present on master before it.

## Principle
Never re-parse stored expression text under another path; leave the column out of the INSERT so PostgreSQL applies its own default, or evaluate the bound expression. No search_path tricks.

## Details
Sites: src/2l_temporal_merge_execute.sql three CASE WHEN attnotnull AND atthasdef branches (~677, 695, 713) and native/src/executor_cache.rs build_column_list_cte_query (same three). Repro: CREATE SCHEMA lib, app; lib.next_ref() volatile; SET search_path = lib, app; app.t(ref int NOT NULL DEFAULT next_ref()); merge a new entity without ref.

## Depends on

## Acceptance
- [x] A regression test with a default function in another schema, unqualified at creation, passes on both planners and both executors
- [x] Red on v1.15

## Notes

Same site, second symptom (found with 4e3hxk test 169): a NULLABLE column whose DEFAULT is volatile (token text DEFAULT md5(random()::text)) is stored NULL when the source does not give it; the executor fills defaults only for NOT NULL columns (COALESCE(payload, <default text>)) and jsonb_populate_record gives NULL for a missing key. Accept: such a column gets a drawn value per row on both planners/executors.


check 1: 44f6114: test 170 (default next_ref() unqualified from schema kd_lib, merge under search_path kd_lib, public; plus nullable md5(random()) default; founding slice, later slice, new time of existing entity) green on both planners and both executors (native executor cache + PL/pgSQL executor via test-plpgsql 154/154).
check 2: Test 170 red on master before the fix ('function next_ref() does not exist', then '0 tokens' for nullable volatile); upgrade gate RED on 1.16 code (both planners: function next_ref() does not exist), GREEN on 1.17.
check 2: Test 170 red on master before 44f6114 ('function next_ref() does not exist'; nullable volatile 0 tokens); the executor default code was unchanged from v1.15 through v1.16 (git log -L on the three sites). Upgrade gate RED on 1.16 code, GREEN on 1.17. CI 46790195090 on 44f6114 green, 22/22 jobs (17 upgrade baselines incl. 1.16), wall 43 min.
Reflection (open, 2026-12-02, sabertooth): Nothing misled me. The task's own suggestion (leave the column out of the INSERT) did not fit because the executor inserts many rows per statement with differing payload keys; evaluating the bound expression per row through a C helper was the clean way.
Precise evidence for check 2: git diff v1.15 v1.16 on src/2l_temporal_merge_execute.sql and native/src/executor_cache.rs touches no adbin/pg_get_expr line (2 lines changed elsewhere), so the default-splicing code red on 1.16 is the same as on v1.15. (The earlier note said 'git log -L'; the check actually run was this diff.)
## History
- 2026-12-02T01:24 todo -> doing/active (take)
- 2026-12-02T02:32 doing/active -> done (done); was doing_since: 2026-12-02T01:24

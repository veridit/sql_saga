\set ECHO none
\set QUIET 1
SET client_min_messages = warning;
\i sql/include/test_setup.sql
-- New time (time without a stored piece) is compared with the pieces beside it as it will be stored: a column the
-- source does not give takes its DEFAULT, as an INSERT would, so an added stretch equal to its stored neighbour
-- coalesces with it (hug 4e3hxk, StatBus dbmsxy). A volatile default is evaluated per row by the INSERT, never in
-- advance. The native planner is the reference; the PL/pgSQL planner gives the same result.
CREATE SCHEMA nd_169;
SET search_path TO nd_169, public;
SET datestyle TO ISO, YMD;
-- A stable default that reads a table, like StatBus status_id DEFAULT status_assigned_by_default().
CREATE TABLE status (id int PRIMARY KEY, by_default boolean NOT NULL);
INSERT INTO status VALUES (1, true), (2, false);
CREATE FUNCTION default_status() RETURNS int LANGUAGE sql STABLE AS $$ SELECT s.id FROM nd_169.status AS s WHERE s.by_default $$;
CREATE TABLE unit (id int NOT NULL, name text NOT NULL, status_id int NOT NULL DEFAULT default_status(),
                   note varchar(4) DEFAULT 'none', valid_range daterange NOT NULL);
SELECT sql_saga.add_era('unit', 'valid_range') AS ignored \gset
SELECT sql_saga.add_unique_key('unit', ARRAY['id'], key_type => 'primary') AS ignored \gset
-- Sources. absent: no status_id or note column. null_cols: both columns present and NULL.
-- adjacent: new time right after the first stored stretch. gap: new time that fills the gap between the stretches.
-- span: from inside the first stretch, over the gap, into the second.
CREATE TABLE absent_adjacent (row_id int, id int, name text, valid_range daterange);
INSERT INTO absent_adjacent VALUES (1, 1, 'A', '[2023-07-01,2023-10-01)');
CREATE TABLE absent_gap (row_id int, id int, name text, valid_range daterange);
INSERT INTO absent_gap VALUES (1, 1, 'A', '[2023-07-01,2024-01-01)');
CREATE TABLE absent_span (row_id int, id int, name text, valid_range daterange);
INSERT INTO absent_span VALUES (1, 1, 'A', '[2023-04-01,2024-04-01)');
CREATE TABLE null_cols_adjacent (row_id int, id int, name text, status_id int, note text, valid_range daterange);
INSERT INTO null_cols_adjacent VALUES (1, 1, 'A', NULL, NULL, '[2023-07-01,2023-10-01)');
CREATE TABLE null_cols_gap (row_id int, id int, name text, status_id int, note text, valid_range daterange);
INSERT INTO null_cols_gap VALUES (1, 1, 'A', NULL, NULL, '[2023-07-01,2024-01-01)');
CREATE TABLE result (planner text, stored text, source text, mode text, pieces text);
DO $grid$
DECLARE
    v_planner text;
    v_stored text;
    v_source text;
    v_mode text;
    v_pieces text;
BEGIN
    FOREACH v_planner IN ARRAY ARRAY['native', 'plpgsql'] LOOP
        -- default: the stored stretches hold the default status 1 and note 'none'. other: they hold status 2.
        FOREACH v_stored IN ARRAY ARRAY['default', 'other'] LOOP
            FOREACH v_source IN ARRAY ARRAY['absent_adjacent', 'absent_gap', 'absent_span', 'null_cols_adjacent', 'null_cols_gap'] LOOP
                FOREACH v_mode IN ARRAY ARRAY['MERGE_ENTITY_PATCH', 'MERGE_ENTITY_UPSERT', 'MERGE_ENTITY_REPLACE',
                                              'PATCH_FOR_PORTION_OF', 'UPDATE_FOR_PORTION_OF', 'REPLACE_FOR_PORTION_OF'] LOOP
                    BEGIN
                        INSERT INTO unit (id, name, status_id, valid_range)
                        VALUES (1, 'A', CASE v_stored WHEN 'default' THEN 1 ELSE 2 END, '[2023-01-01,2023-07-01)'),
                               (1, 'A', CASE v_stored WHEN 'default' THEN 1 ELSE 2 END, '[2024-01-01,2024-07-01)');
                        PERFORM set_config('sql_saga.temporal_merge.use_plpgsql_planner', (v_planner = 'plpgsql')::text, true);
                        CALL sql_saga.temporal_merge(target_table => 'unit', source_table => v_source::regclass,
                                                     mode => v_mode::sql_saga.temporal_merge_mode);
                        SELECT string_agg(format('%s/%s/%s %s', u.name, u.status_id, COALESCE(u.note, '-'), u.valid_range), ', ' ORDER BY u.valid_range)
                        INTO v_pieces FROM unit AS u;
                        RAISE EXCEPTION 'undo the case';
                    EXCEPTION WHEN OTHERS THEN
                        IF SQLERRM <> 'undo the case' THEN v_pieces := 'raised: ' || SQLERRM; END IF;
                    END;
                    INSERT INTO result VALUES (v_planner, v_stored, v_source, v_mode, v_pieces);
                END LOOP;
            END LOOP;
        END LOOP;
    END LOOP;
END;
$grid$;
-- Volatile defaults: a sequence is drawn by each INSERT, so two new entities get their own.
CREATE SEQUENCE ref_seq;
CREATE TABLE ticket (id int NOT NULL, title text NOT NULL, ref int NOT NULL DEFAULT nextval('ref_seq'),
                     valid_range daterange NOT NULL);
SELECT sql_saga.add_era('ticket', 'valid_range') AS ignored \gset
SELECT sql_saga.add_unique_key('ticket', ARRAY['id'], key_type => 'primary') AS ignored \gset
CREATE TABLE new_tickets (row_id int, id int, title text, valid_range daterange);
INSERT INTO new_tickets VALUES (1, 1, 'T1', '[2023-01-01,2024-01-01)'), (2, 2, 'T2', '[2023-01-01,2024-01-01)');
CREATE TABLE volatile_result (planner text, tickets bigint, distinct_refs bigint);
DO $volatile$
DECLARE
    v_planner text;
BEGIN
    FOREACH v_planner IN ARRAY ARRAY['native', 'plpgsql'] LOOP
        PERFORM set_config('sql_saga.temporal_merge.use_plpgsql_planner', (v_planner = 'plpgsql')::text, true);
        CALL sql_saga.temporal_merge(target_table => 'ticket', source_table => 'new_tickets', mode => 'MERGE_ENTITY_PATCH');
        INSERT INTO volatile_result
        SELECT v_planner, count(*), count(DISTINCT t.ref) FROM ticket AS t;
        DELETE FROM ticket;
    END LOOP;
END;
$volatile$;
\set ECHO all
\set QUIET 0
\set VERBOSITY terse

\echo '==== The native planner (the reference): name/status/note per piece'
\echo '-- Stored A/1/none [2023-01-01,2023-07-01) and A/1/none [2024-01-01,2024-07-01); the source gives no status or note.'
\echo '-- MERGE_ENTITY_* modes: the new time takes status 1 and note none from the defaults and joins its neighbours.'
\echo '-- *_FOR_PORTION_OF modes: they never add time, so the stored stretches stay as they are.'
SELECT source, mode, pieces FROM result WHERE planner = 'native' AND stored = 'default' ORDER BY source, mode;

\echo '-- Stored A/2/none: the default status 1 differs from the stored 2, so the new time is a stretch of its own.'
SELECT source, mode, pieces FROM result WHERE planner = 'native' AND stored = 'other' ORDER BY source, mode;

\echo '==== The PL/pgSQL planner gives the same result for every case (no rows)'
SELECT n.stored, n.source, n.mode, n.pieces AS native, p.pieces AS plpgsql
FROM result AS n JOIN result AS p USING (stored, source, mode)
WHERE n.planner = 'native' AND p.planner = 'plpgsql' AND n.pieces IS DISTINCT FROM p.pieces
ORDER BY n.stored, n.source, n.mode;

\echo '==== A volatile default is drawn per row: two new tickets, two refs'
TABLE volatile_result ORDER BY planner;

\set ECHO none
\set QUIET 1
\set VERBOSITY default
DROP SCHEMA nd_169 CASCADE;
RESET search_path;
RESET datestyle;
\i sql/include/test_teardown.sql

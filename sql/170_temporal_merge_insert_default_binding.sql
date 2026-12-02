\set ECHO none
\set QUIET 1
SET client_min_messages = warning;
\i sql/include/test_setup.sql
-- temporal_merge inserts new time with each column DEFAULT as PostgreSQL bound it (hug kgv6rm). A default that calls a
-- function from another schema by an unqualified name (the table was created with that schema on search_path) works
-- whatever search_path the merge runs under; and a nullable column with a volatile default gets a value drawn per row,
-- as a plain INSERT gives it, not NULL. Covered on the three INSERT paths: the founding slice of a new entity, its later
-- slices, and new time of an existing entity; on both planners.
CREATE SCHEMA kd_lib;
CREATE SCHEMA kd_app;
CREATE SEQUENCE kd_lib.ref_seq;
CREATE FUNCTION kd_lib.next_ref() RETURNS int LANGUAGE sql VOLATILE AS $$ SELECT nextval('kd_lib.ref_seq')::int $$;
CREATE FUNCTION kd_lib.house_code() RETURNS text LANGUAGE sql STABLE AS $$ SELECT 'H1' $$;
SET search_path TO kd_lib, kd_app;
CREATE TABLE kd_app.unit (id int NOT NULL, name text NOT NULL,
                          ref int NOT NULL DEFAULT next_ref(),
                          house text NOT NULL DEFAULT house_code(),
                          token text DEFAULT md5(random()::text),
                          valid_range daterange NOT NULL);
RESET search_path;
SET datestyle TO ISO, YMD;
SELECT sql_saga.add_era('kd_app.unit', 'valid_range') AS ignored \gset
SELECT sql_saga.add_unique_key('kd_app.unit', ARRAY['id'], key_type => 'primary') AS ignored \gset
-- Entity 1 is stored; the source adds time to it (different name, so no coalescing) and founds entity 2 with two slices.
CREATE TABLE kd_app.src (row_id int, id int, name text, valid_range daterange);
INSERT INTO kd_app.src VALUES (1, 1, 'A2', '[2024-01-01,2025-01-01)'),
                              (2, 2, 'B', '[2023-01-01,2024-01-01)'),
                              (3, 2, 'B2', '[2024-01-01,2025-01-01)');
CREATE TABLE kd_app.result (planner text, outcome text);
DO $cases$
DECLARE
    v_planner text;
    v_outcome text;
BEGIN
    FOREACH v_planner IN ARRAY ARRAY['native', 'plpgsql'] LOOP
        BEGIN
            INSERT INTO kd_app.unit (id, name, ref, house, token, valid_range) VALUES (1, 'A', 0, 'H0', 'stored', '[2023-01-01,2024-01-01)');
            PERFORM set_config('sql_saga.temporal_merge.use_plpgsql_planner', (v_planner = 'plpgsql')::text, true);
            -- The caller's path names kd_lib, so pg_get_expr prints the default unqualified; the merge must still bind it.
            PERFORM set_config('search_path', 'kd_lib, public', true);
            CALL sql_saga.temporal_merge(target_table => 'kd_app.unit', source_table => 'kd_app.src', mode => 'MERGE_ENTITY_PATCH');
            SELECT format('%s rows; new time: %s refs drawn, %s distinct; house %s; %s tokens, %s distinct',
                          count(*),
                          count(*) FILTER (WHERE u.ref > 0), count(DISTINCT u.ref) FILTER (WHERE u.ref > 0),
                          string_agg(DISTINCT u.house, ',') FILTER (WHERE u.ref > 0),
                          count(u.token) FILTER (WHERE u.ref > 0), count(DISTINCT u.token) FILTER (WHERE u.ref > 0))
            INTO v_outcome FROM kd_app.unit AS u;
            RAISE EXCEPTION 'undo the case';
        EXCEPTION WHEN OTHERS THEN
            IF SQLERRM <> 'undo the case' THEN v_outcome := 'raised: ' || SQLERRM; END IF;
        END;
        INSERT INTO kd_app.result VALUES (v_planner, v_outcome);
    END LOOP;
END;
$cases$;
\set ECHO all
\set QUIET 0
\set VERBOSITY terse

\echo '==== Four rows; the three new ones (entity 1 added time, entity 2 founding and later slice) each draw a ref and a'
\echo '==== token of their own and take house H1, both planners'
TABLE kd_app.result ORDER BY planner;

\set ECHO none
\set QUIET 1
\set VERBOSITY default
DROP SCHEMA kd_app CASCADE;
DROP SCHEMA kd_lib CASCADE;
RESET datestyle;
\i sql/include/test_teardown.sql

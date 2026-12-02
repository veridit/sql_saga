#!/usr/bin/env bash
#
# upgrade_test.sh - prove that databases created with each released sql_saga baseline reach the
# candidate with one ALTER EXTENSION command. Target: the candidate's default_version (UPGRADE_NEW_VERSION
# overrides). PostgreSQL runs the chain of single-release steps from the baseline to the target, in one transaction
# (doc/design/update-chain.md). Design: doc/upgrade.md, doc/design/drop-protection.md and the retained 1.1 upgrade
# assertions.
#
# What it does
#   1. Builds each selected released baseline from its tag, including its install SQL and old binaries.
#   2. Assembles a private extension directory containing that tag-built baseline plus the candidate's
#      files (control, fresh install SQL, and the update steps) from UPGRADE_CANDIDATE_DIR
#      (default: the installed extension dir, i.e. what `make install` deployed). Every scratch database
#      gets `ALTER DATABASE .. SET extension_control_path = '<private dir>:$system'`, so it sees
#      exactly these scripts. NOTHING is written into the global extension directory. Released
#      install scripts are built from their tags and compared byte-for-byte with frozen artifacts.
#   3. Builds old-state fixtures in saga_up_old while that database loads the selected release binaries
#      (per-database dynamic_library_path), then resets the path: the "restart with new binaries".
#   4. Runs ALTER EXTENSION sql_saga UPDATE TO the target, then asserts shape and behaviour,
#      fresh versus upgraded equivalence, idempotence, atomic rollback, preflight acceptance and
#      refusal, query-function preservation, and dump/restore after the upgrade.
#
# Exit status: 0 all assertions pass (GREEN), 1 assertions failed (RED), 2 harness/setup error.
#
# Usage:   devops/upgrade_test.sh            or   make test-upgrade
# Environment:
#   libpq (PGHOST, PGPORT, PGUSER, ...)  needs a superuser (extension_control_path is superuser-only)
#   UPGRADE_NEW_VERSION        default: the repository's default_version, the candidate version every baseline must reach
#   UPGRADE_ONLY_BASELINES     optional space-separated list of baseline versions to run (default: all)
#   UPGRADE_ONLY               artifacts: the candidate artifact gate only; extension_scripts: that section only;
#                              list_baselines: print the baseline versions as a JSON array (the CI matrix) and exit
#   UPGRADE_BASELINE_TAG       default v1.0
#   UPGRADE_BASELINE_COMMIT    default 9e39fcc (the tag must point here)
#   UPGRADE_CANDIDATE_DIR      default $(pg_config --sharedir)/extension
#   UPGRADE_CANDIDATE_LIB_DIR  optional private candidate library directory (otherwise installed $libdir)
#   UPGRADE_RELEASE_ARTIFACT_DIR default repository versions/; private override for probe candidates
#   UPGRADE_PREFLIGHT          default $UPGRADE_CANDIDATE_DIR/sql_saga_upgrade_preflight.sql
#   UPGRADE_OLD_BINARIES       default 1: build fixtures with the selected release binaries
#   UPGRADE_KEEP               default 0; 1 keeps this run's databases, roles and work dir
#   PG_CONFIG                  default pg_config
# Creates and drops only databases and roles bearing this invocation's unique saga_up_* prefix.
# Compatible with macOS /bin/bash 3.2 and set -u.
#
set -u

# md5 of stdin as a bare hex digest, on macOS (md5) and Linux (md5sum) alike. Without it, a missing
# command would turn every fingerprint into the same empty string and make comparisons meaningless.
if ! command -v md5 >/dev/null 2>&1; then
    md5() {
        if [ "${1:-}" = -q ]; then md5sum "$2" | cut -d' ' -f1; else md5sum | cut -d' ' -f1; fi
    }
fi
[ -n "$(printf x | md5)" ] || { echo "HARNESS ERROR: no working md5/md5sum" >&2; exit 2; }

REPO=$(cd "$(dirname "$0")/.." && pwd)
# Released tags strip their native library with rustc's objcopy, whose layout macOS 27's dyld refuses before Rust 1.98
# (rust-lang/rust#157750); unstripped builds of the same sources load. No effect on Linux.
export CARGO_PROFILE_RELEASE_STRIP=none
. "$REPO/devops/upgrade_migration_safety.sh" || exit 2
PG_CONFIG=${PG_CONFIG:-pg_config}
CANDIDATE_DIR=${UPGRADE_CANDIDATE_DIR:-$($PG_CONFIG --sharedir)/extension}
CANDIDATE_LIB_DIR=${UPGRADE_CANDIDATE_LIB_DIR:-}
RELEASE_ARTIFACT_DIR=${UPGRADE_RELEASE_ARTIFACT_DIR:-$REPO/versions}
NEW_VERSION=${UPGRADE_NEW_VERSION:-$(sed -n "s/^default_version[[:space:]]*=[[:space:]]*'\([^']*\)'.*/\1/p" "$REPO/sql_saga.control")}
# The era catalog layout of the candidate (catalog_format): the release that last changed it, not the version.
catalog_format_of() { case "$1" in 1.3) echo 1.3 ;; 1.4|1.5|1.6|1.7) echo 1.4 ;; 1.8) echo 1.8 ;; 1.9|1.10|1.11|1.12|1.13|1.14|1.15|1.16|1.17) echo 1.9 ;; *) echo "unknown catalog layout for $1" ;; esac; }
NEW_CATALOG_FORMAT=$(catalog_format_of "$NEW_VERSION")
# A new release must be added to the map above: an unknown layout made gates compare against an error string.
case "$NEW_CATALOG_FORMAT" in unknown*) echo "HARNESS ERROR: $NEW_CATALOG_FORMAT: add it to catalog_format_of" >&2; exit 2 ;; esac
# Released baselines: tag|version|commit. Only those older than NEW_VERSION are upgrade paths.
RELEASED_BASELINES="v1.0|1.0|9e39fcc v1.1|1.1|9c72e66 v1.2|1.2|835058e v1.3|1.3|102e0df v1.4|1.4|8759b7b v1.5|1.5|545839a v1.6|1.6|252c0f7 v1.7|1.7|bc0fc53 v1.8|1.8|ea6542e v1.9|1.9|fb9b351 v1.10|1.10|39da88a v1.11|1.11|61343fa v1.12|1.12|676370d v1.13|1.13|a96e1cf v1.14|1.14|87085d0 v1.15|1.15|7011af1 v1.16|1.16|2f4657e"
chain_path() {  # chain_path <from> <to>: the released versions from <from> to <to>, joined by --
    local spec v on=0 out=""
    for spec in $RELEASED_BASELINES "x|$NEW_VERSION|x"; do
        v=${spec#*|}; v=${v%%|*}
        [ "$v" = "$1" ] && on=1
        [ $on = 1 ] && out="${out:+$out--}$v"
        [ "$v" = "$2" ] && break
    done
    echo "$out"
}
version_lt() { [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -t. -k1,1n -k2,2n | head -1)" = "$1" ]; }
baseline_specs() {  # the released baselines older than NEW_VERSION
    local spec v
    for spec in $RELEASED_BASELINES; do
        v=${spec#*|}; v=${v%%|*}
        version_lt "$v" "$NEW_VERSION" || continue
        [ -z "${UPGRADE_ONLY_BASELINES:-}" ] || case " $UPGRADE_ONLY_BASELINES " in *" $v "*) ;; *) continue ;; esac
        echo "$spec"
    done
}
# The baseline versions as a JSON array, for CI to run one upgrade path per job (UPGRADE_ONLY_BASELINES).
if [ "${UPGRADE_ONLY:-}" = list_baselines ]; then
    printf '['; sep=''
    for spec in $(baseline_specs); do v=${spec#*|}; printf '%s"%s"' "$sep" "${v%%|*}"; sep=','; done
    printf ']\n'
    exit 0
fi
# The public entry point first verifies the complete candidate artifact set, then runs the same
# assertion suite independently from each released baseline. Keeping each path in a child process
# gives it a unique database/role prefix and cleanup trap without requiring bash newer than 3.2.
if [ "${UPGRADE_PATH_RUNNER:-0}" != 1 ]; then
    ARTIFACT_WORK=$(mktemp -d "${TMPDIR:-/tmp}/saga_up_artifact.XXXXXX") || exit 2
    umask 022
    chmod 755 "$ARTIFACT_WORK"
    artifact_fails=0
    cleanup_artifacts() { rm -rf "$ARTIFACT_WORK"; }
    trap cleanup_artifacts EXIT

    # -----------------------------------------------------------------------------------------
    # Candidate-only section: managed views follow ALTER TABLE run inside ANOTHER extension's script.
    # No baseline needed. Four dummy extensions live in a private extension directory (never the
    # global one); the scratch database sees them, then the candidate, then $system, through
    # extension_control_path. Each script changes a managed table it does not own:
    #   xs_add     ALTER TABLE ... ADD COLUMN               (view extended in place or recreated)
    #   xs_drop    ALTER TABLE ... DROP COLUMN              (view dropped and recreated)
    #   xs_rename  ALTER TABLE ... RENAME COLUMN            (view column renamed)
    #   xs_repair  follow_shape on a stale view, as the 1.3 update script will for StatBus's views
    # After CREATE EXTENSION: the views have the new shape, are not members of the dummy extension,
    # check_integrity is clean, no pending rebuild row is left and pg_dump emits both views.
    # Run alone with UPGRADE_ONLY=extension_scripts.
    # -----------------------------------------------------------------------------------------
    extension_scripts_section() {
        local xs_db="saga_up_xs_${$}_${RANDOM}" xs_root="$ARTIFACT_WORK/xs_ext" xs_fails=0
        local candidate_root case_name statement expect_red got want view
        candidate_root=$(dirname "$CANDIDATE_DIR")
        mkdir -p "$xs_root/extension"
        for case_name in add drop rename repair; do
            printf "comment = 'sql_saga upgrade_test dummy: %s'\ndefault_version = '1'\nrelocatable = false\n" "$case_name" \
                >"$xs_root/extension/xs_$case_name.control"
        done
        echo 'ALTER TABLE xs.t_add ADD COLUMN z int;' >"$xs_root/extension/xs_add--1.sql"
        echo 'ALTER TABLE xs.t_drop DROP COLUMN extra;' >"$xs_root/extension/xs_drop--1.sql"
        echo 'ALTER TABLE xs.t_rename RENAME COLUMN name TO label;' >"$xs_root/extension/xs_rename--1.sql"
        echo "SELECT sql_saga.__internal_updatable_view_follow_shape(ARRAY['xs.t_repair'::regclass::oid]);" \
            >"$xs_root/extension/xs_repair--1.sql"
        chmod -R a+rX "$xs_root"

        xs_sql() { psql -X -At -q -v ON_ERROR_STOP=1 -d "$xs_db" 2>&1 | sed -e 's/^psql:[^ ]*:[0-9]*: //'; }
        xs_q() { printf '%s\n' "$1" | xs_sql | sed -n '1,/ERROR/p' | grep -m1 -E '^ERROR|.'; }
        xs_check() {  # xs_check <expected-red 0|1> <description> <expected> <actual>
            if [ "$3" = "$4" ]; then
                echo "    ok    $2"
            else
                if [ "$1" = 1 ]; then
                    echo "    FAIL [expected RED] $2 (expected '$3', got '$4')"
                else
                    echo "    FAIL [regression] $2 (expected '$3', got '$4')"
                fi
                xs_fails=$((xs_fails + 1))
            fi
        }

        echo
        echo "== candidate: managed views follow ALTER TABLE inside another extension's script"
        createdb "$xs_db" >/dev/null 2>&1 || { echo "HARNESS ERROR: createdb $xs_db" >&2; return 2; }
        psql -X -q -d postgres -c "ALTER DATABASE $xs_db SET extension_control_path = '$xs_root:$candidate_root:\$system'" >/dev/null 2>&1 \
            || { dropdb --if-exists "$xs_db"; echo "HARNESS ERROR: extension_control_path on $xs_db" >&2; return 2; }
        if [ -n "$CANDIDATE_LIB_DIR" ]; then
            psql -X -q -v ON_ERROR_STOP=1 -d postgres -c "ALTER DATABASE $xs_db SET dynamic_library_path = '$CANDIDATE_LIB_DIR:\$libdir'" >/dev/null 2>&1 || { dropdb --if-exists "$xs_db"; return 2; }
        fi
        got=$(xs_sql <<'SQL'
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga;
CREATE SCHEMA xs;
DO $setup$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['t_add', 't_drop', 't_rename', 't_repair'] LOOP
        EXECUTE format('CREATE TABLE xs.%I (id int NOT NULL, name text, extra text, valid_range daterange NOT NULL)', t);
        PERFORM sql_saga.add_era(format('xs.%I', t)::regclass, 'valid_range');
        PERFORM sql_saga.add_unique_key(format('xs.%I', t)::regclass, ARRAY['id'], key_type => 'primary');
        PERFORM sql_saga.add_for_portion_of_view(format('xs.%I', t)::regclass);
        PERFORM sql_saga.add_current_view(format('xs.%I', t)::regclass);
    END LOOP;
END;
$setup$;
SELECT 'setup done';
SQL
)
        if [ "$(printf '%s\n' "$got" | tail -1)" != "setup done" ]; then
            echo "HARNESS ERROR: extension-script fixtures: $got" >&2
            dropdb --if-exists "$xs_db"
            return 2
        fi
        for case_name in add drop rename repair; do
            case $case_name in
                add)    want="id,name,extra,valid_range,z"; expect_red=1 ;;
                drop)   want="id,name,valid_range";         expect_red=0 ;;
                rename) want="id,label,extra,valid_range";  expect_red=0 ;;
                repair) want="id,name,extra,valid_range,z"; expect_red=1
                    # A stale view, as a 1.2 database holds it: ADD COLUMN without the end trigger that
                    # follows it. Made last, because check_integrity (database-wide) refuses it until repaired.
                    xs_check 0 "xs_repair fixture: both views of xs.t_repair are stale (lack z)" "id,name,extra,valid_range|id,name,extra,valid_range" \
                        "$(xs_q "ALTER EVENT TRIGGER sql_saga_rename_following DISABLE; ALTER TABLE xs.t_repair ADD COLUMN z int; ALTER EVENT TRIGGER sql_saga_rename_following ENABLE; SELECT string_agg(attname, ',' ORDER BY attnum) FILTER (WHERE attrelid = 'xs.t_repair__for_portion_of_valid'::regclass) || '|' || string_agg(attname, ',' ORDER BY attnum) FILTER (WHERE attrelid = 'xs.t_repair__current_valid'::regclass) FROM pg_attribute WHERE attrelid IN ('xs.t_repair__for_portion_of_valid'::regclass, 'xs.t_repair__current_valid'::regclass) AND attnum > 0 AND NOT attisdropped")" ;;
            esac
            statement=$(xs_q "CREATE EXTENSION xs_$case_name")
            xs_check $expect_red "xs_$case_name: CREATE EXTENSION succeeds" "CREATE EXTENSION succeeded" \
                "$(printf '%s' "$statement" | grep -q '^ERROR' && echo "$statement" || echo "CREATE EXTENSION succeeded")"
            for view in for_portion_of_valid current_valid; do
                xs_check $expect_red "xs_$case_name: t_${case_name}__$view columns" "$want" \
                    "$(xs_q "SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'xs.t_${case_name}__$view'::regclass AND attnum > 0 AND NOT attisdropped")"
            done
            xs_check $expect_red "xs_$case_name: the views (and their row types) are not members of any extension" "0" \
                "$(xs_q "SELECT count(*) FROM pg_depend AS d WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e' AND ((d.classid = 'pg_class'::regclass AND d.objid IN ('xs.t_${case_name}__for_portion_of_valid'::regclass, 'xs.t_${case_name}__current_valid'::regclass)) OR (d.classid = 'pg_type'::regclass AND d.objid IN (SELECT t.oid FROM pg_type AS t WHERE t.typnamespace = 'xs'::regnamespace)))")"
            xs_check $expect_red "xs_$case_name: the dummy extension has no members" "0" \
                "$(xs_q "SELECT count(*) FROM pg_depend AS d JOIN pg_extension AS x ON x.oid = d.refobjid WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e' AND x.extname = 'xs_$case_name'")"
            xs_check $expect_red "xs_$case_name: check_integrity" "ok" \
                "$(xs_q "SELECT sql_saga.check_integrity(); SELECT 'ok'" | tail -1)"
            xs_check $expect_red "xs_$case_name: no pending rebuild row" "0" \
                "$(xs_q "SELECT count(*) FROM sql_saga.__internal_updatable_view_pending")"
            xs_check $expect_red "xs_$case_name: pg_dump emits both views" "2" \
                "$(pg_dump --schema-only -d "$xs_db" -n xs 2>/dev/null | grep -c -E "^CREATE VIEW xs\.t_${case_name}__(for_portion_of|current)_valid ")"
            xs_check 0 "xs_$case_name: DROP EXTENSION leaves the views" "2" \
                "$(xs_q "SET client_min_messages = warning; DROP EXTENSION IF EXISTS xs_$case_name; SELECT count(*) FROM pg_class WHERE oid IN (to_regclass('xs.t_${case_name}__for_portion_of_valid'), to_regclass('xs.t_${case_name}__current_valid'))" | tail -1)"
        done

        psql -X -q -d postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$xs_db' AND pid <> pg_backend_pid()" >/dev/null 2>&1
        dropdb --if-exists "$xs_db" >/dev/null 2>&1 || echo "cleanup failed to drop database $xs_db" >&2
        if [ "$xs_fails" -ne 0 ]; then
            echo "    RED. extension-script section has $xs_fails failure(s)"
            return 1
        fi
        return 0
    }

    if [ "${UPGRADE_ONLY:-}" = extension_scripts ]; then
        extension_scripts_section
        exit $?
    fi

    echo "== candidate $NEW_VERSION artifacts"
    control_version=""
    if [ -f "$CANDIDATE_DIR/sql_saga.control" ]; then
        control_version=$(sed -n "s/^default_version[[:space:]]*=[[:space:]]*'\([^']*\)'.*/\1/p" "$CANDIDATE_DIR/sql_saga.control")
    fi
    if [ "$control_version" = "$NEW_VERSION" ]; then
        echo "    ok    candidate control default_version $NEW_VERSION"
    else
        echo "    FAIL [expected RED] candidate control default_version (expected '$NEW_VERSION', got '${control_version:-missing}')"
        artifact_fails=$((artifact_fails + 1))
    fi

    for spec in $(baseline_specs); do
        tag=${spec%%|*}; rest=${spec#*|}; version=${rest%%|*}; commit=${rest#*|}
        tag_dir="$ARTIFACT_WORK/$version"
        mkdir -p "$tag_dir"
        tag_commit=$(git -C "$REPO" rev-parse --verify -q "$tag^{commit}") || {
            echo "HARNESS ERROR: tag $tag not found" >&2
            exit 2
        }
        case "$tag_commit" in
            "$commit"*) echo "    ok    $tag is released commit $commit" ;;
            *) echo "    FAIL [prerequisite] $tag is $tag_commit, not released commit $commit"; artifact_fails=$((artifact_fails + 1)) ;;
        esac
        git -C "$REPO" archive "$tag" | tar -x -C "$tag_dir" || exit 2
        make -C "$tag_dir" PG_CONFIG="$PG_CONFIG" "sql_saga--$version.sql" >"$ARTIFACT_WORK/$version.build.log" 2>&1 || {
            echo "HARNESS ERROR: building $tag install script (see $ARTIFACT_WORK/$version.build.log)" >&2
            exit 2
        }
        frozen="$RELEASE_ARTIFACT_DIR/sql_saga--$version.sql"
        if [ -f "$frozen" ] && cmp -s "$tag_dir/sql_saga--$version.sql" "$frozen"; then
            echo "    ok    versions/sql_saga--$version.sql is byte-identical to $tag"
        elif [ ! -f "$frozen" ]; then
            echo "    FAIL [expected RED] versions/sql_saga--$version.sql is missing"
            artifact_fails=$((artifact_fails + 1))
        else
            echo "    FAIL [prerequisite] versions/sql_saga--$version.sql differs from $tag"
            artifact_fails=$((artifact_fails + 1))
        fi
    done

    # Chain package (doc/design/update-chain.md): every released install script byte-identical to versions/; exactly
    # one update step per release and no other update script; the released steps byte-identical to versions/, which
    # holds exactly the documented transformation of the steps the tags shipped (devops/chain_steps.py).
    for spec in $RELEASED_BASELINES; do
        v=${spec#*|}; v=${v%%|*}
        version_lt "$v" "$NEW_VERSION" || continue
        if cmp -s "$CANDIDATE_DIR/sql_saga--$v.sql" "$RELEASE_ARTIFACT_DIR/sql_saga--$v.sql"; then
            echo "    ok    candidate install sql_saga--$v.sql is byte-identical to versions/"
        else
            echo "    FAIL [prerequisite] candidate install sql_saga--$v.sql differs from versions/ (released scripts are immutable)"; artifact_fails=$((artifact_fails + 1))
        fi
    done
    expected_steps=""
    prev=""
    for spec in $RELEASED_BASELINES "x|$NEW_VERSION|x"; do
        v=${spec#*|}; v=${v%%|*}
        version_lt "$v" "$NEW_VERSION" || [ "$v" = "$NEW_VERSION" ] || continue
        if [ -n "$prev" ]; then
            step="sql_saga--$prev--$v.sql"
            expected_steps="$expected_steps $step"
            if [ ! -f "$CANDIDATE_DIR/$step" ]; then
                echo "    FAIL [expected RED] candidate ships update step $step"; artifact_fails=$((artifact_fails + 1))
            elif [ "$v" = "$NEW_VERSION" ]; then
                echo "    ok    candidate ships the new update step $step"
            elif cmp -s "$CANDIDATE_DIR/$step" "$RELEASE_ARTIFACT_DIR/$step"; then
                echo "    ok    candidate update step $step is byte-identical to versions/"
            else
                echo "    FAIL [prerequisite] candidate update step $step differs from versions/ (released steps are immutable)"; artifact_fails=$((artifact_fails + 1))
            fi
        fi
        prev=$v
    done
    shipped_steps=$(cd "$CANDIDATE_DIR" && ls sql_saga--*--*.sql 2>/dev/null | sort | tr '\n' ' ')
    wanted_steps=$(printf '%s\n' $expected_steps | sort | tr '\n' ' ')
    if [ "$shipped_steps" = "$wanted_steps" ]; then
        echo "    ok    candidate ships no update script other than the chain steps"
    else
        echo "    FAIL [expected RED] candidate update scripts (expected '$wanted_steps', got '$shipped_steps')"; artifact_fails=$((artifact_fails + 1))
    fi
    if "${SQL_SAGA_PYTHON:-python3}" "$REPO/devops/chain_steps.py" --check "$RELEASE_ARTIFACT_DIR" >"$ARTIFACT_WORK/chain_steps.log" 2>&1; then
        echo "    ok    versions/ steps are the documented transformation of the steps v1.0 to v1.16 shipped"
    else
        echo "    FAIL [prerequisite] versions/ steps: $(head -1 "$ARTIFACT_WORK/chain_steps.log")"; artifact_fails=$((artifact_fails + 1))
    fi

    if [ "$artifact_fails" -ne 0 ]; then
        echo
        echo "RED. Candidate $NEW_VERSION artifact gate has $artifact_fails failure(s); upgrade fixtures were not created."
        exit 1
    fi

    if [ "${UPGRADE_ONLY:-}" = artifacts ]; then exit 0; fi

    overall=0
    # The extension-script section needs no baseline: run it in the full run, not in each per-baseline CI job.
    if [ -z "${UPGRADE_ONLY_BASELINES:-}" ]; then
        extension_scripts_section
        case $? in 0) ;; 1) overall=1 ;; *) exit 2 ;; esac
    fi
    for spec in $(baseline_specs); do
        tag=${spec%%|*}; rest=${spec#*|}; version=${rest%%|*}; commit=${rest#*|}
        echo
        echo "################################################################################"
        echo "# upgrade path $tag ($version) -> $NEW_VERSION"
        echo "################################################################################"
        UPGRADE_PATH_RUNNER=1 UPGRADE_BASELINE_TAG="$tag" UPGRADE_BASELINE_VERSION="$version" \
            UPGRADE_BASELINE_COMMIT="$commit" "$0" || overall=1
    done
    exit "$overall"
fi

RUN_SUFFIX="${$}_${RANDOM}"
PREFIX="saga_up_${RUN_SUFFIX}"
BASELINE_TAG=${UPGRADE_BASELINE_TAG:-v1.0}
BASELINE_VERSION=${UPGRADE_BASELINE_VERSION:-1.0}
BASELINE_COMMIT=${UPGRADE_BASELINE_COMMIT:-9e39fcc}
PREFLIGHT=${UPGRADE_PREFLIGHT:-$CANDIDATE_DIR/sql_saga_upgrade_preflight.sql}
OLD_BINARIES=${UPGRADE_OLD_BINARIES:-1}
KEEP=${UPGRADE_KEEP:-0}

# The server process reads extension scripts and released libraries from the work tree; it may run as
# another OS user (postgres on Linux packages), so everything under it must be readable and searchable by
# others, whatever umask the caller has.
umask 022
WORK=$(mktemp -d "${TMPDIR:-/tmp}/saga_up.XXXXXX")
chmod 755 "$WORK"
LOG="$WORK/log"
# extension_control_path entries name a directory that CONTAINS extension/ (like $system = sharedir).
EXT_ROOT="$WORK/ext"                       # private extension dir: selected tag + candidate 1.2
EXT="$EXT_ROOT/extension"
FOREIGN_ROOT="$WORK/ext_foreign"           # a non-release build claiming the selected baseline
FOREIGN_EXT="$FOREIGN_ROOT/extension"
FAILS=()
PASSES=0
RED_REASON=""
UPDATE_ERROR=""
FAILURE_CLASS=prerequisite
CREATED_DBS=()
CREATED_ROLES=()
CLEANUP_FAILURES=()

# ---------------------------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------------------------
ok()   { PASSES=$((PASSES + 1)); echo "    ok    $*"; }
fail() { FAILS+=("$FAILURE_CLASS|$SECTION: $*"); echo "    FAIL [$FAILURE_CLASS] $*"; [ -n "$RED_REASON" ] || RED_REASON="$FAILURE_CLASS: $SECTION: $*"; }
section() { SECTION=$1; FAILURE_CLASS=${2:-prerequisite}; echo; echo "== $1"; }
die() { echo "HARNESS ERROR: $*" >&2; echo "logs: $WORK" >&2; exit 2; }
# check <description> <expected> <actual>
check() { if [ "$2" = "$3" ]; then ok "$1"; else fail "$1 (expected '$2', got '$3')"; fi; }

# ---------------------------------------------------------------------------------------------
# psql helpers
# ---------------------------------------------------------------------------------------------
# sql <db> [psql args]: script on stdin, unaligned, errors folded to "ERROR: <message>" lines.
sql() {
    local db=$1; shift
    psql -X -At -q -v ON_ERROR_STOP=1 -d "$db" "$@" 2>&1 | sed -e 's/^psql:[^ ]*:[0-9]*: //'
}
# q <db> <statement>: one statement, first error line only when it fails.
q() { printf '%s\n' "$2" | sql "$1" | sed -n '1,/ERROR/p' | grep -m1 -E '^ERROR|.' ; }
# as_role <db> <role> <statement>: result rows joined by ',', or "denied: <message>".
as_role() {
    local out
    out=$(printf 'SET ROLE %s;\n%s\n' "$2" "$3" | sql "$1")
    if printf '%s\n' "$out" | grep -q '^ERROR'; then
        echo "denied: $(printf '%s\n' "$out" | grep -m1 '^ERROR' | sed 's/^ERROR:  *//')"
    else
        printf '%s\n' "$out" | paste -sd, -
    fi
}
db_exists() { [ "$(psql -X -At -d postgres -c "SELECT count(*) FROM pg_database WHERE datname = '$1'")" = 1 ]; }

new_role() {  # new_role <name> [IN ROLE <name>]
    local role=$1 clause=${2:-}
    psql -X -q -v ON_ERROR_STOP=1 -d postgres -c "CREATE ROLE \"$role\" $clause" >>"$LOG" 2>&1 || die "creating role $role"
    CREATED_ROLES+=("$role")
}

new_db() {  # new_db <name> <extension_control_path root or empty for $system> [libdir for 1.0 binaries]
    local db=$1 ext=$2 lib=${3:-$CANDIDATE_LIB_DIR}
    createdb "$db" >>"$LOG" 2>&1 || die "createdb $db"
    CREATED_DBS+=("$db")
    if [ -n "$ext" ]; then
        psql -X -q -d postgres -c "ALTER DATABASE $db SET extension_control_path = '$ext:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $db"
    fi
    if [ -n "$lib" ]; then
        psql -X -q -d postgres -c "ALTER DATABASE $db SET dynamic_library_path = '$lib:\$libdir'" >>"$LOG" 2>&1 || die "dynamic_library_path on $db"
    fi
}

cleanup() {
    local saved_status=$? db role out
    if [ "$KEEP" = 1 ]; then
        echo "UPGRADE_KEEP=1: kept this run's databases: ${CREATED_DBS[*]:-(none)}"
        echo "UPGRADE_KEEP=1: kept this run's roles: ${CREATED_ROLES[*]:-(none)}"
        echo "UPGRADE_KEEP=1: kept work directory: $WORK"
        return $saved_status
    fi
    for db in "${CREATED_DBS[@]-}"; do
        [ -n "$db" ] || continue
        if ! out=$(psql -X -At -d postgres -v ON_ERROR_STOP=1 -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$db' AND pid <> pg_backend_pid()" 2>&1); then
            CLEANUP_FAILURES+=("terminate sessions for database $db: $out")
        fi
        if ! out=$(dropdb --if-exists "$db" 2>&1); then
            CLEANUP_FAILURES+=("drop database $db: $out")
        fi
    done
    for role in "${CREATED_ROLES[@]-}"; do
        [ -n "$role" ] || continue
        if ! out=$(psql -X -At -d postgres -v ON_ERROR_STOP=1 -c "DROP OWNED BY \"$role\"; DROP ROLE \"$role\"" 2>&1); then
            CLEANUP_FAILURES+=("drop role $role: $out")
        fi
    done
    if [ ${#CLEANUP_FAILURES[@]} -gt 0 ]; then
        echo "cleanup left scratch objects:" >&2
        printf '    %s\n' "${CLEANUP_FAILURES[@]}" >&2
        saved_status=2
    else
        echo "cleanup complete for run prefix $PREFIX"
    fi
    rm -rf "$WORK" || { echo "cleanup failed to remove work directory $WORK" >&2; saved_status=2; }
    return $saved_status
}

# ---------------------------------------------------------------------------------------------
# Fixtures (section 5.3). Core fixtures run identically on the old and the fresh database; the
# old-only fixtures need 1.0 (cache API) or 1.0 behaviour (derived grants it could not see).
# ---------------------------------------------------------------------------------------------
fixture_core() {  # $1 = extension version to CREATE
    cat <<SQL
\set VERBOSITY terse
SET client_min_messages = warning;
SET datestyle = 'ISO, YMD';
-- (8) hardened defaults: no PUBLIC EXECUTE on new functions, set before anything is created
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE ${PREFIX}_owner REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
GRANT CREATE ON SCHEMA public TO ${PREFIX}_owner;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$1';

-- (1) FOR PORTION OF + current view, no RLS, named-role grants that 1.0 mirrors onto the views.
-- The temporal PRIMARY KEY with a range-only era is the P2 current-view identity case.
CREATE TABLE fp (id int, valid_range daterange NOT NULL, x text, PRIMARY KEY (id, valid_range WITHOUT OVERLAPS));
SELECT sql_saga.add_era('fp', 'valid_range', 'valid');
SELECT sql_saga.add_for_portion_of_view('fp', 'valid');
SELECT sql_saga.add_current_view('fp', 'valid');
INSERT INTO fp VALUES (1, '[2024-01-01,infinity)', 'a'), (2, '[2024-01-01,infinity)', 'b');
GRANT SELECT, INSERT, UPDATE, DELETE ON fp TO ${PREFIX}_r1;
GRANT SELECT ON fp TO ${PREFIX}_regular;

-- (1)(7) system versioning, grants mirrored by 1.0, inherited membership (admin IN ROLE regular)
CREATE TABLE sv (id int PRIMARY KEY, x text);
SELECT sql_saga.add_system_versioning('sv');
INSERT INTO sv VALUES (1, 'v1'), (2, 'v1');
UPDATE sv SET x = 'v2';

-- (2)(7) RLS base owned by a non-superuser: permissive SELECT, permissive ALL, restrictive SELECT
-- with a role array, and an INSERT-only policy that must not be copied.
SET ROLE ${PREFIX}_owner;
CREATE TABLE rdoc (id int PRIMARY KEY, tenant text NOT NULL, body text);
RESET ROLE;
SELECT sql_saga.add_system_versioning('rdoc');
INSERT INTO rdoc VALUES (1, 'a', 'v1'), (2, 'b', 'v1');
UPDATE rdoc SET body = 'v2';
ALTER TABLE rdoc ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_a ON rdoc FOR SELECT TO ${PREFIX}_r1 USING (tenant = 'a');
CREATE POLICY tenant_b ON rdoc FOR ALL TO ${PREFIX}_regular USING (tenant = 'b');
CREATE POLICY has_body ON rdoc AS RESTRICTIVE FOR SELECT TO ${PREFIX}_r1, ${PREFIX}_regular USING (body IS NOT NULL);
CREATE POLICY ins_only ON rdoc FOR INSERT TO ${PREFIX}_r1 WITH CHECK (true);

-- (3)(4) FORCE RLS; base and pre-created history share a dropped-column attnum hole (same layout,
-- so the 1.0 C library is not exercised on mismatched layouts). The history-only column is added
-- after the 1.0 writes (the 1.0 writer maps positionally and refuses it); after the upgrade the
-- by-name writer must accept it (behaviour section).
SET ROLE ${PREFIX}_owner;
CREATE TABLE fdoc (id int PRIMARY KEY, junk int, tenant text NOT NULL, body text);
ALTER TABLE fdoc DROP COLUMN junk;
CREATE TABLE fdoc_history (id int NOT NULL, junk int, tenant text NOT NULL, body text, system_valid_range tstzrange NOT NULL);
ALTER TABLE fdoc_history DROP COLUMN junk;
RESET ROLE;
SELECT sql_saga.add_system_versioning('fdoc');
INSERT INTO fdoc (id, tenant, body) VALUES (1, 'a', 'v1'), (2, 'b', 'v1');
UPDATE fdoc SET body = 'v2';
ALTER TABLE fdoc_history ADD COLUMN archived_note text;
ALTER TABLE fdoc ENABLE ROW LEVEL SECURITY;
ALTER TABLE fdoc FORCE ROW LEVEL SECURITY;
CREATE POLICY only_a ON fdoc FOR ALL TO PUBLIC USING (tenant = 'a');

-- (5) custom history/view/function names sorting before the base
CREATE TABLE zbase (id int PRIMARY KEY, x text);
SELECT sql_saga.add_system_versioning('zbase', history_table_name => 'aa_hist', view_name => 'ab_view',
    function_as_of_name => 'zb_at', function_between_name => 'zb_between',
    function_between_symmetric_name => 'zb_between_sym', function_from_to_name => 'zb_from_to');
INSERT INTO zbase VALUES (1, 'v1');

-- (11) foreign keys: temporal-to-temporal and regular-to-temporal (C triggers, helper function)
CREATE TABLE par (id int, valid_range daterange NOT NULL, valid_from date, valid_until date, name text);
SELECT sql_saga.add_era('par', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('par', ARRAY['id']::name[], 'valid', key_type => 'natural');
CREATE TABLE pred (id int, category text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('pred', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('pred', ARRAY['id']::name[], 'valid', key_type => 'predicated', predicate => 'category IS NOT NULL', unique_key_name => 'pred_id_valid');
CREATE TABLE pkey (id int NOT NULL, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('pkey', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('pkey', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'pkey_id_valid');
SELECT sql_saga.add_for_portion_of_view('par', 'valid');
CREATE TABLE tchild (id int, par_id int, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('tchild', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
CREATE TABLE rchild (id int PRIMARY KEY, par_id int);
INSERT INTO par (id, valid_from, valid_until, name) VALUES (1, '2024-01-01', 'infinity', 'p1'), (2, '2024-01-01', '2025-01-01', 'p2');
SELECT sql_saga.add_foreign_key('tchild', ARRAY['par_id']::name[], 'par', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('rchild', ARRAY['par_id']::name[], 'par', ARRAY['id']::name[]);
INSERT INTO tchild (id, par_id, valid_from, valid_until) VALUES (1, 1, '2024-06-01', 'infinity');
INSERT INTO rchild VALUES (1, 2);
GRANT SELECT, INSERT, UPDATE, DELETE ON par, tchild, rchild TO ${PREFIX}_r1;
GRANT INSERT ON rchild TO ${PREFIX}_blind;

-- Grants on system-versioned tables, all in ONE statement and after every other GRANT: 1.0's
-- health_checks refuses any GRANT once a history table has an explicit ACL (it counts the owner's
-- own DELETE there as a grant to a read-only object), so this is the only shape a 1.0 database
-- with several granted families can have. Same statement on the fresh 1.1 side.
GRANT SELECT ON sv, rdoc, fdoc, zbase TO ${PREFIX}_r1, ${PREFIX}_regular;

-- (12) managed table inheritance, after every GRANT (1.0 refuses later GRANTs, see above). A
-- system-versioned parent with an independently system-versioned child (the child inherits the
-- parent's system_valid_range column), and an era parent with an era child carrying its own natural
-- key and FOR PORTION OF view. Writes through the parent reach the child's family as well.
CREATE TABLE ip (id int PRIMARY KEY, x text);
CREATE TABLE ic (y text) INHERITS (ip);
ALTER TABLE ic ADD PRIMARY KEY (id);
SELECT sql_saga.add_system_versioning('ip');
SELECT sql_saga.add_system_versioning('ic');
INSERT INTO ip VALUES (1, 'a');
INSERT INTO ic VALUES (2, 'b', 'c');
UPDATE ip SET x = x || '2';
CREATE TABLE ep (id int, valid_range daterange NOT NULL, valid_from date, valid_until date, x text);
CREATE TABLE ec (y text) INHERITS (ep);
SELECT sql_saga.add_era('ep', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_era('ec', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('ec', ARRAY['id']::name[], 'valid', key_type => 'natural');
SELECT sql_saga.add_for_portion_of_view('ec', 'valid');
INSERT INTO ec (id, valid_from, valid_until, x, y) VALUES (1, '2024-01-01', 'infinity', 'a', 'b');

-- temporal_merge on the range-only era (populates the 1.0 shared cache)
CREATE TEMP TABLE src_fp (row_id int, id int, valid_range daterange, x text);
INSERT INTO src_fp VALUES (1, 3, '[2024-06-01,infinity)', 'c');
CALL sql_saga.temporal_merge(target_table => 'fp', source_table => 'src_fp',
    primary_identity_columns => '{id}', mode => 'MERGE_ENTITY_UPSERT', era_name => 'valid');
SQL
}

fixture_old_only() {
    cat <<SQL
\set VERBOSITY terse
SET client_min_messages = warning;
-- (6) administrator-added direct grants on derived objects. 1.0 refused these while its event
-- triggers ran, so they exist only where they were added with event triggers off.
SET session_replication_role = replica;
GRANT SELECT ON sv_with_history TO ${PREFIX}_none;
GRANT SELECT ON fp__for_portion_of_valid TO ${PREFIX}_none;
SELECT format('GRANT EXECUTE ON FUNCTION %s TO ${PREFIX}_none', sv.func_as_of)
FROM sql_saga.system_versioning AS sv WHERE sv.table_name = 'sv' \gexec
RESET session_replication_role;

-- (9) every old cache API, leaving rows in the shared cache
SELECT sql_saga.temporal_merge_source_columns_hash('fp', '{id}', '{valid_range}', 'row_id') IS NOT NULL;
CALL sql_saga.temporal_merge_cache_store('upgrade-test-key', 'h', '[]'::jsonb);
SELECT sql_saga.temporal_merge_cache_lookup('upgrade-test-key', 'h') IS NOT NULL;
SELECT sql_saga.temporal_merge_cache_maybe_purge(1000, 0, 30) >= 0;
CALL sql_saga.temporal_merge_invalidate_cache('sv');
SELECT total_entries > 0 FROM sql_saga.temporal_merge_cache_stats();
SQL
}

# (10) a user policy on a history table: preflight must stop, the update must fail atomically.
fixture_histpol() {
    cat <<SQL
\set VERBOSITY terse
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE hp (id int PRIMARY KEY, x text);
SELECT sql_saga.add_system_versioning('hp');
INSERT INTO hp VALUES (1, 'v1');
UPDATE hp SET x = 'v2';
GRANT SELECT ON hp TO ${PREFIX}_r1;
ALTER TABLE hp_history ENABLE ROW LEVEL SECURITY;
SET session_replication_role = replica;
CREATE POLICY user_history_policy ON hp_history FOR SELECT USING (true);
RESET session_replication_role;
SQL
}

# ---------------------------------------------------------------------------------------------
# Observations
# ---------------------------------------------------------------------------------------------
# Effective ACL of every relation and function outside system schemas, owners excluded.
# acl_entries <db>: the rows acl_digest hashes (object|grantee|privilege, grantee role names, grant option
# marked with *), one per line, sorted. acl_digest itself is unchanged (restore and idempotence use it).
acl_entries() {
    sql "$1" <<'SQL'
WITH objs AS (
    SELECT format('rel %s', c.oid::regclass) AS obj, c.relowner AS owner,
           COALESCE(c.relacl, acldefault(CASE WHEN c.relkind = 'S' THEN 's' ELSE 'r' END::"char", c.relowner)) AS acl
    FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') AND c.relkind IN ('r', 'v', 'm', 'S', 'p')
    UNION ALL
    SELECT format('fn %s', p.oid::regprocedure), p.proowner, COALESCE(p.proacl, acldefault('f', p.proowner))
    FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
    WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
)
SELECT e.entry FROM (
    SELECT format('%s|%s|%s%s', o.obj, CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END, a.privilege_type, CASE WHEN a.is_grantable THEN '*' ELSE '' END) AS entry
    FROM objs AS o CROSS JOIN LATERAL aclexplode(o.acl) AS a
    WHERE a.grantee <> o.owner
) AS e
ORDER BY e.entry COLLATE "C";
SQL
}

acl_digest() {
    sql "$1" <<'SQL'
WITH objs AS (
    SELECT format('rel %s', c.oid::regclass) AS obj, c.relowner AS owner,
           COALESCE(c.relacl, acldefault(CASE WHEN c.relkind = 'S' THEN 's' ELSE 'r' END::"char", c.relowner)) AS acl
    FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
    WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') AND c.relkind IN ('r', 'v', 'm', 'S', 'p')
    UNION ALL
    SELECT format('fn %s', p.oid::regprocedure), p.proowner, COALESCE(p.proacl, acldefault('f', p.proowner))
    FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
    WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
), entries AS (
    SELECT o.obj, CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END AS grantee, a.privilege_type
    FROM objs AS o CROSS JOIN LATERAL aclexplode(o.acl) AS a
    WHERE a.grantee <> o.owner
)
SELECT md5(COALESCE(string_agg(format('%s|%s|%s', obj, grantee, privilege_type), E'\n' ORDER BY obj, grantee, privilege_type), ''))
FROM entries;
SQL
}

# Extension-level semantic snapshot (pg_dump omits extension members): routines with body digest,
# relations with columns/ACL/options, enum labels, event triggers, configuration tables, members.
ext_snapshot() {
    sql "$1" <<'SQL'
WITH ns AS (SELECT oid FROM pg_namespace WHERE nspname = 'sql_saga'),
acl AS (
    SELECT 'fn' AS k, p.oid, (SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END || ':' || a.privilege_type, ',' ORDER BY 1)
                              FROM aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) AS a) AS acl
    FROM pg_proc AS p WHERE p.pronamespace = (SELECT oid FROM ns)
    UNION ALL
    SELECT 'rel', c.oid, (SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END || ':' || a.privilege_type, ',' ORDER BY 1)
                          FROM aclexplode(COALESCE(c.relacl, acldefault(CASE WHEN c.relkind = 'S' THEN 's' ELSE 'r' END::"char", c.relowner))) AS a)
    FROM pg_class AS c WHERE c.relnamespace = (SELECT oid FROM ns)
)
SELECT line FROM (
    SELECT format('routine %s kind=%s ret=%s secdef=%s vol=%s config=%s owner=%s acl=%s body=%s', p.oid::regprocedure, p.prokind,
                  pg_get_function_result(p.oid), p.prosecdef, p.provolatile, p.proconfig, p.proowner::regrole,
                  a.acl, md5(COALESCE(p.prosrc, '') || COALESCE(p.probin, ''))) AS line
    FROM pg_proc AS p JOIN acl AS a ON a.k = 'fn' AND a.oid = p.oid
    WHERE p.pronamespace = (SELECT oid FROM ns)
    UNION ALL
    SELECT format('relation %s kind=%s options=%s owner=%s acl=%s cols=%s', c.oid::regclass, c.relkind, c.reloptions, c.relowner::regrole, a.acl,
                  (SELECT string_agg(format('%s:%s:%s', at.attname, format_type(at.atttypid, at.atttypmod), at.attnotnull), ',' ORDER BY at.attnum)
                   FROM pg_attribute AS at WHERE at.attrelid = c.oid AND at.attnum > 0 AND NOT at.attisdropped))
    FROM pg_class AS c JOIN acl AS a ON a.k = 'rel' AND a.oid = c.oid
    WHERE c.relnamespace = (SELECT oid FROM ns) AND c.relkind <> 'i'
    UNION ALL
    SELECT format('view %s %s', c.oid::regclass, md5(pg_get_viewdef(c.oid)))
    FROM pg_class AS c WHERE c.relnamespace = (SELECT oid FROM ns) AND c.relkind = 'v'
    UNION ALL
    SELECT format('constraint %s.%s %s', co.conrelid::regclass, co.conname, pg_get_constraintdef(co.oid))
    FROM pg_constraint AS co WHERE co.connamespace = (SELECT oid FROM ns) AND co.conrelid <> 0
    UNION ALL
    SELECT format('index %s', pg_get_indexdef(i.indexrelid))
    FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indrelid WHERE c.relnamespace = (SELECT oid FROM ns)
    UNION ALL
    SELECT format('type %s labels=%s', t.oid::regtype, (SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) FROM pg_enum AS e WHERE e.enumtypid = t.oid))
    FROM pg_type AS t WHERE t.typnamespace = (SELECT oid FROM ns) AND t.typtype IN ('e', 'c', 'd', 'r') AND t.typrelid = 0
    UNION ALL
    SELECT format('trigger %s.%s %s enabled=%s', t.tgrelid::regclass, t.tgname, pg_get_triggerdef(t.oid), t.tgenabled)
    FROM pg_trigger AS t JOIN pg_class AS c ON c.oid = t.tgrelid WHERE c.relnamespace = (SELECT oid FROM ns) AND NOT t.tgisinternal
    UNION ALL
    SELECT format('routine_def %s %s', p.oid::regprocedure, md5(pg_get_functiondef(p.oid)))
    FROM pg_proc AS p WHERE p.pronamespace = (SELECT oid FROM ns) AND p.prokind IN ('f', 'p')
    UNION ALL
    SELECT format('event_trigger %s on=%s fn=%s enabled=%s tags=%s', e.evtname, e.evtevent, e.evtfoid::regproc, e.evtenabled, e.evttags)
    FROM pg_event_trigger AS e
    UNION ALL
    SELECT format('extension %s config=%s', x.extname, (SELECT array_agg(c::regclass::text ORDER BY c::regclass::text) FROM unnest(x.extconfig) AS c))
    FROM pg_extension AS x WHERE x.extname = 'sql_saga'
    UNION ALL
    SELECT format('member %s', pg_describe_object(d.classid, d.objid, d.objsubid))
    FROM pg_depend AS d WHERE d.refclassid = 'pg_extension'::regclass AND d.deptype = 'e'
      AND d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'sql_saga')
) AS s ORDER BY line;
SQL
}

# Exhaustive semantic state compared between fresh and upgraded installations. Normalization is
# deliberately limited to nondeterministic installation-token material: the token value becomes
# <token>, fixed policy suffixes become <token>, and copied-policy hashes become copy-of-<base-name>.
# No timestamps are normalized because this is schema/catalog state, not volatile history data.
# OID references are rendered as qualified reg* names so object identity is preserved across DBs.
# Aggregates have no pg_get_functiondef: their routine line marks them, and a separate aggregate line
# carries every pg_aggregate field. Initial privileges of current members are compared in full.
semantic_sql() {
    cat <<'SQL'
WITH token AS (
    SELECT CASE WHEN to_regclass('sql_saga.installation') IS NULL THEN NULL
                ELSE (xpath('//row/token/text()', query_to_xml('SELECT token FROM sql_saga.installation', false, false, '')))[1]::text END AS value
), families AS (
    SELECT format('%I.%I', sv.table_schema, sv.table_name)::regclass AS base,
           format('%I.%I', sv.history_schema_name, sv.history_table_name)::regclass AS hist
    FROM sql_saga.system_versioning AS sv
), policy_names AS (
    SELECT hp.oid, 'copy-of-' || bp.polname AS normalized
    FROM families AS f JOIN pg_policy AS hp ON hp.polrelid = f.hist
    JOIN pg_policy AS bp ON bp.polrelid = f.base
    CROSS JOIN token AS t
    WHERE hp.polname = 'sql_saga_' || left(md5(bp.polname || t.value), 16)
), lines AS (
    SELECT format('relation|%I.%I|kind=%s|persistence=%s|replica_identity=%s|access_method=%s|options=%s|rls=%s|force=%s',
                  n.nspname, c.relname, c.relkind, c.relpersistence, c.relreplident,
                  coalesce(am.amname, ''), coalesce(c.reloptions::text, ''), c.relrowsecurity, c.relforcerowsecurity) AS line
    FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
    LEFT JOIN pg_am AS am ON am.oid = c.relam
    WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND n.nspname !~ '^pg_(toast_)?temp' AND c.relkind <> 'i'
    UNION ALL
    SELECT format('column|%I.%I|%s|type=%s|notnull=%s|default=%s|generated=%s|identity=%s|collation=%s',
                  n.nspname, c.relname, a.attname, format_type(a.atttypid,a.atttypmod), a.attnotnull,
                  coalesce(pg_get_expr(d.adbin,d.adrelid),''), a.attgenerated, a.attidentity,
                  CASE WHEN a.attcollation = 0 THEN '' ELSE a.attcollation::regcollation::text END)
    FROM pg_attribute AS a JOIN pg_class AS c ON c.oid=a.attrelid JOIN pg_namespace AS n ON n.oid=c.relnamespace
    LEFT JOIN pg_attrdef AS d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
    WHERE a.attnum>0 AND NOT a.attisdropped AND n.nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND n.nspname !~ '^pg_(toast_)?temp'
    UNION ALL
    SELECT format('policy|%I.%I|name=%s|cmd=%s|permissive=%s|roles=%s|qual=%s|with_check=%s',
                  n.nspname,c.relname,coalesce(pn.normalized,regexp_replace(p.polname,'^(sql_saga_history_(reader|base_select))_[0-9a-z]+$','\1_<token>')),
                  p.polcmd,p.polpermissive,(SELECT string_agg(CASE WHEN r=0 THEN 'PUBLIC' ELSE r::regrole::text END,',' ORDER BY CASE WHEN r=0 THEN 'PUBLIC' ELSE r::regrole::text END) FROM unnest(p.polroles) AS r),
                  coalesce(pg_get_expr(p.polqual,p.polrelid),''),coalesce(pg_get_expr(p.polwithcheck,p.polrelid),''))
    FROM pg_policy AS p JOIN pg_class AS c ON c.oid=p.polrelid JOIN pg_namespace AS n ON n.oid=c.relnamespace
    LEFT JOIN policy_names AS pn ON pn.oid=p.oid
    WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND n.nspname !~ '^pg_(toast_)?temp'
    UNION ALL
    SELECT format('routine|%s|kind=%s|secdef=%s|volatile=%s|parallel=%s|leakproof=%s|config=%s|return=%s|args=%s|owner=%s|acl=%s|definition=%s',
                  p.oid::regprocedure,p.prokind,p.prosecdef,p.provolatile,p.proparallel,p.proleakproof,coalesce(p.proconfig::text,''),
                  p.prorettype::regtype,pg_get_function_arguments(p.oid),p.proowner::regrole,
                  coalesce((SELECT string_agg(CASE WHEN x.grantee=0 THEN 'PUBLIC' ELSE x.grantee::regrole::text END||':'||x.privilege_type,',' ORDER BY 1) FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) AS x),''),
                  CASE WHEN p.prokind IN ('f','p','w') THEN md5(pg_get_functiondef(p.oid)) ELSE '<aggregate: see aggregate line>' END)
    FROM pg_proc AS p WHERE p.pronamespace='sql_saga'::regnamespace
    UNION ALL
    SELECT format('type|%s|kind=%s|enum=%s|domain_base=%s|domain_default=%s|domain_notnull=%s|composite=%s',t.oid::regtype,t.typtype,
                  coalesce((SELECT string_agg(e.enumlabel,',' ORDER BY e.enumsortorder) FROM pg_enum AS e WHERE e.enumtypid=t.oid),''),
                  CASE WHEN t.typtype='d' THEN t.typbasetype::regtype::text ELSE '' END,coalesce(t.typdefault,''),t.typnotnull,
                  coalesce((SELECT string_agg(a.attname||':'||format_type(a.atttypid,a.atttypmod),',' ORDER BY a.attnum) FROM pg_attribute AS a WHERE a.attrelid=t.typrelid AND a.attnum>0 AND NOT a.attisdropped),''))
    FROM pg_type AS t WHERE t.typnamespace='sql_saga'::regnamespace AND t.typtype IN ('e','d','c')
    UNION ALL
    SELECT format('comment|%s|%s',pg_describe_object(d.classoid,d.objoid,d.objsubid),d.description)
    FROM pg_description AS d WHERE d.classoid IN ('pg_class'::regclass,'pg_proc'::regclass,'pg_type'::regclass,'pg_namespace'::regclass,'pg_constraint'::regclass,'pg_trigger'::regclass,'pg_policy'::regclass)
      AND pg_describe_object(d.classoid,d.objoid,d.objsubid) !~ 'pg_catalog|information_schema|pg_toast'
    UNION ALL
    SELECT format('security_label|%s|%s|%s',pg_describe_object(s.classoid,s.objoid,s.objsubid),s.provider,s.label) FROM pg_seclabel AS s
    UNION ALL
    SELECT 'catalog-era|' || ((to_jsonb(e)-'range_type'-'multirange_type'-'range_subtype') || jsonb_build_object('range_type',e.range_type::text,'multirange_type',e.multirange_type::text,'range_subtype',e.range_subtype::text))::text FROM sql_saga.era AS e
    UNION ALL SELECT 'catalog-unique_keys|'||to_jsonb(u)::text FROM sql_saga.unique_keys AS u
    UNION ALL SELECT 'catalog-foreign_keys|'||to_jsonb(f)::text FROM sql_saga.foreign_keys AS f
    UNION ALL SELECT 'catalog-updatable_view|'||to_jsonb(v)::text FROM sql_saga.updatable_view AS v
    UNION ALL SELECT 'catalog-system_versioning|'||to_jsonb(s)::text FROM sql_saga.system_versioning AS s
    UNION ALL SELECT 'catalog-system_time_era|'||to_jsonb(s)::text FROM sql_saga.system_time_era AS s
    UNION ALL
    SELECT format('aggregate|%s|kind=%s|transfn=%s|finalfn=%s|combinefn=%s|serialfn=%s|deserialfn=%s|mtransfn=%s|minvtransfn=%s|mfinalfn=%s|finalextra=%s|mfinalextra=%s|finalmodify=%s|mfinalmodify=%s|sortop=%s|transtype=%s|transspace=%s|mtranstype=%s|mtransspace=%s|initval=%s|minitval=%s|numdirect=%s|parallel=%s|strict=%s|volatile=%s|owner=%s|acl=%s',
                  p.oid::regprocedure, ag.aggkind, ag.aggtransfn::regprocedure,
                  CASE WHEN ag.aggfinalfn = 0 THEN '' ELSE ag.aggfinalfn::regprocedure::text END,
                  CASE WHEN ag.aggcombinefn = 0 THEN '' ELSE ag.aggcombinefn::regprocedure::text END,
                  CASE WHEN ag.aggserialfn = 0 THEN '' ELSE ag.aggserialfn::regprocedure::text END,
                  CASE WHEN ag.aggdeserialfn = 0 THEN '' ELSE ag.aggdeserialfn::regprocedure::text END,
                  CASE WHEN ag.aggmtransfn = 0 THEN '' ELSE ag.aggmtransfn::regprocedure::text END,
                  CASE WHEN ag.aggminvtransfn = 0 THEN '' ELSE ag.aggminvtransfn::regprocedure::text END,
                  CASE WHEN ag.aggmfinalfn = 0 THEN '' ELSE ag.aggmfinalfn::regprocedure::text END,
                  ag.aggfinalextra, ag.aggmfinalextra, ag.aggfinalmodify, ag.aggmfinalmodify,
                  CASE WHEN ag.aggsortop = 0 THEN '' ELSE ag.aggsortop::regoperator::text END,
                  ag.aggtranstype::regtype, ag.aggtransspace,
                  CASE WHEN ag.aggmtranstype = 0 THEN '' ELSE ag.aggmtranstype::regtype::text END, ag.aggmtransspace,
                  coalesce(ag.agginitval, '<null>'), coalesce(ag.aggminitval, '<null>'), ag.aggnumdirectargs,
                  p.proparallel, p.proisstrict, p.provolatile, p.proowner::regrole,
                  coalesce((SELECT string_agg(CASE WHEN x.grantee=0 THEN 'PUBLIC' ELSE x.grantee::regrole::text END||':'||x.privilege_type,',' ORDER BY 1) FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) AS x),''))
    FROM pg_proc AS p JOIN pg_aggregate AS ag ON ag.aggfnoid = p.oid
    WHERE p.pronamespace='sql_saga'::regnamespace
    UNION ALL
    -- Initial privileges of every current sql_saga member, fresh and upgraded alike.
    SELECT format('initpriv|%s|privtype=%s|acl=%s', pg_describe_object(i.classoid, i.objoid, i.objsubid), i.privtype,
                  coalesce((SELECT string_agg(CASE WHEN x.grantee=0 THEN 'PUBLIC' ELSE x.grantee::regrole::text END||':'||x.privilege_type||CASE WHEN x.is_grantable THEN '*' ELSE '' END||'/'||CASE WHEN x.grantor=0 THEN 'PUBLIC' ELSE x.grantor::regrole::text END,',' ORDER BY 1) FROM aclexplode(i.initprivs) AS x),''))
    FROM pg_init_privs AS i
    WHERE EXISTS (SELECT FROM pg_depend AS d JOIN pg_extension AS e ON e.oid = d.refobjid
                  WHERE e.extname = 'sql_saga' AND d.deptype = 'e'
                    AND (d.classid, d.objid) = (i.classoid, i.objoid))
)
-- One record per output line: embedded newlines (multi-line comments, expressions) are escaped.
SELECT replace(replace(replace(line,(SELECT value FROM token),'<token>'), E'\\', E'\\\\'), E'\n', E'\\n') FROM lines ORDER BY 1;
SQL
}
semantic_snapshot() { semantic_sql | sql "$1"; }

# Minimum line count per semantic_snapshot section for the core fixture, fresh or upgraded. Catalog
# sections are exact fixture counts (13 eras: 6 system_time + fp, par, pred, pkey, tchild, ep, ec;
# 6 system-versioned families; 4 unique keys; 2 foreign keys; 4 updatable views). Object sections are
# floors below the observed counts, so routine growth does not break them, while an erroring, empty
# or truncated snapshot (the ERROR-only false positive of the step 6 audit) fails at once. Every
# section the snapshot emits must be listed; an unlisted section or a continuation line fails too.
SEMANTIC_COVERAGE="relation:45 column:250 policy:20 routine:100 aggregate:2 type:20 comment:1000 catalog-era:13 catalog-unique_keys:4 catalog-foreign_keys:2 catalog-updatable_view:4 catalog-system_versioning:6 catalog-system_time_era:6 initpriv:40"
# semantic_coverage_faults <file>: one line per missing/thin section or foreign line; empty = covered.
semantic_coverage_faults() {
    local file=$1 spec sec min n
    if [ ! -s "$file" ]; then echo "snapshot is empty"; return; fi
    if grep -q -E '^(ERROR|FATAL|WARNING|psql:)' "$file"; then
        echo "snapshot contains diagnostics: $(grep -m1 -E '^(ERROR|FATAL|WARNING|psql:)' "$file")"
    fi
    for spec in $SEMANTIC_COVERAGE; do
        sec=${spec%%:*}; min=${spec#*:}
        n=$(grep -c "^$sec|" "$file" || true)
        [ "$n" -ge "$min" ] || echo "section $sec has $n lines, expected at least $min"
    done
    cut -d'|' -f1 "$file" | LC_ALL=C sort -u | while IFS= read -r sec; do
        case " $SEMANTIC_COVERAGE " in *" $sec:"*) ;; *) echo "unexpected section or line '$sec'" ;; esac
    done
}
# semantic_capture <db> <file>: run semantic_snapshot with its real exit status (no stderr folding),
# then require full coverage. Any failure is fatal for the comparison: prints faults and returns 1.
semantic_capture() {
    local db=$1 file=$2 status faults
    semantic_snapshot_raw "$db" >"$file" 2>"$file.stderr"
    status=$?
    faults=$(semantic_coverage_faults "$file")
    if [ "$status" -ne 0 ] || [ -s "$file.stderr" ] || [ -n "$faults" ]; then
        printf 'semantic snapshot of %s failed (psql status %s): %s %s\n' "$db" "$status" \
            "$(head -1 "$file.stderr" 2>/dev/null)" "$(printf '%s' "$faults" | paste -sd';' -)"
        return 1
    fi
    return 0
}
# The snapshot query itself, unfolded: psql's own status and stderr are what semantic_capture checks.
semantic_snapshot_raw() {
    semantic_sql | psql -X -At -q -v ON_ERROR_STOP=1 -d "$1"
}

# All four generated query functions of every family. This captures exact definitions, execution
# properties and EXPLAIN plan text so a 1.2 update cannot silently regenerate the released 1.1 form.
query_function_snapshot() {
    sql "$1" <<'SQL'
BEGIN;
CREATE TEMP TABLE pg_temp.query_function_snapshot (line text) ON COMMIT DROP;
DO $snapshot$
DECLARE
    r record;
    fn_oid oid;
    call_sql text;
    plan_line text;
    plan_text text;
BEGIN
    FOR r IN
        SELECT format('%I.%I', sv.table_schema, sv.table_name) AS family, q.kind, q.identity,
               split_part(q.identity, '(', 1) || q.args AS call_sql
        FROM sql_saga.system_versioning AS sv
        CROSS JOIN LATERAL (VALUES
            ('as_of', sv.func_as_of, '(now())'),
            ('between', sv.func_between, '(now() - interval ''1 day'', now())'),
            ('between_symmetric', sv.func_between_symmetric, '(now(), now() - interval ''1 day'')'),
            ('from_to', sv.func_from_to, '(now() - interval ''1 day'', now())')
        ) AS q(kind, identity, args)
        ORDER BY 1, 2
    LOOP
        fn_oid := to_regprocedure(r.identity);
        INSERT INTO pg_temp.query_function_snapshot (line)
        SELECT format('function|%s|%s|definition=%s|volatility=%s|strict=%s|parallel=%s|security=%s|config=%s|owner=%s|acl=%s',
                      r.family, r.kind, md5(pg_get_functiondef(p.oid)), p.provolatile, p.proisstrict,
                      p.proparallel, p.prosecdef, coalesce(p.proconfig::text, ''), p.proowner::regrole,
                      coalesce((SELECT string_agg(CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END || ':' || a.privilege_type,
                                                 ',' ORDER BY CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END, a.privilege_type)
                                FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) AS a), ''))
        FROM pg_proc AS p WHERE p.oid = fn_oid;
        plan_text := '';
        call_sql := r.call_sql;
        FOR plan_line IN EXECUTE format('EXPLAIN (COSTS OFF) SELECT * FROM %s', call_sql)
        LOOP
            plan_text := plan_text || CASE WHEN plan_text = '' THEN '' ELSE E'\n' END || plan_line;
        END LOOP;
        INSERT INTO pg_temp.query_function_snapshot (line)
        VALUES (format('plan|%s|%s|%s', r.family, r.kind, md5(plan_text)));
    END LOOP;
END;
$snapshot$;
SELECT line FROM pg_temp.query_function_snapshot ORDER BY line;
COMMIT;
SQL
}

# Schema dump of the user side. Remove only volatile headers. CREATE POLICY statements are sorted at
# the comparison site because their pg_dump order follows object OIDs. ACL statements remain intact:
# omitting them would hide pg_init_privs defects that suppress GRANT/REVOKE output.
dump_schema() {
    pg_dump -s -d "$1" 2>>"$LOG" | grep -v -E '^-- Dumped (from|by)|^\\(un)?restrict '
}

# Token-normalizing sed script: installation token -> <token>, policy copy -> copy-of-<base policy>.
token_sed() {
    sql "$1" <<'SQL'
SELECT 's/' || hp.polname || '/sql_saga_copy_of_' || bp.polname || '/g'
FROM sql_saga.system_versioning AS sv
JOIN pg_policy AS hp ON hp.polrelid = format('%I.%I', sv.history_schema_name, sv.history_table_name)::regclass
JOIN pg_policy AS bp ON bp.polrelid = format('%I.%I', sv.table_schema, sv.table_name)::regclass
CROSS JOIN (SELECT (xpath('//row/token/text()', query_to_xml('SELECT token FROM sql_saga.installation', false, false, '')))[1]::text AS token
            WHERE to_regclass('sql_saga.installation') IS NOT NULL) AS t
WHERE hp.polname = 'sql_saga_' || left(md5(bp.polname || t.token), 16)
UNION ALL
SELECT 's/' || (xpath('//row/token/text()', query_to_xml('SELECT token FROM sql_saga.installation', false, false, '')))[1]::text || '/<token>/g'
WHERE to_regclass('sql_saga.installation') IS NOT NULL;
SQL
}

# Catalog rows touched since a point in time: xmin of everything user- and extension-defined.
xmin_digest() {
    sql "$1" <<'SQL'
SELECT md5(string_agg(x, ',' ORDER BY x)) FROM (
    SELECT 'class' || c.oid || ':' || c.xmin::text FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace
     WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') AND n.nspname !~ '^pg_(toast_)?temp'
    UNION ALL SELECT 'proc' || p.oid || ':' || p.xmin::text FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace
     WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
    UNION ALL SELECT 'policy' || oid || ':' || xmin::text FROM pg_policy
    UNION ALL SELECT 'rewrite' || oid || ':' || xmin::text FROM pg_rewrite WHERE ev_class >= 16384
    UNION ALL SELECT 'trigger' || oid || ':' || xmin::text FROM pg_trigger WHERE NOT tgisinternal
    UNION ALL SELECT 'evt' || oid || ':' || xmin::text FROM pg_event_trigger
    UNION ALL SELECT 'ext' || oid || ':' || xmin::text FROM pg_extension
) AS s(x);
SQL
}

# Missing, orphaned or stale history policy copies (0 = in sync); see devops/restore_roundtrip.sh.
policy_copy_faults() {
    sql "$1" <<'SQL' | tail -1
BEGIN;
CREATE TEMP TABLE pg_temp.fam ON COMMIT DROP AS
    SELECT format('%I.%I', sv.table_schema, sv.table_name)::regclass AS base,
           format('%I.%I', sv.history_schema_name, sv.history_table_name)::regclass AS hist
    FROM sql_saga.system_versioning AS sv;
CREATE TEMP TABLE pg_temp.want ON COMMIT DROP AS
    SELECT f.hist, 'sql_saga_' || left(md5(p.polname || t.token), 16) AS copy_name,
           p.polroles, p.polpermissive, pg_get_expr(p.polqual, p.polrelid) AS base_qual,
           NULL::text AS qual, 'sql_saga_probe_' || row_number() OVER () AS probe
    FROM pg_temp.fam AS f JOIN pg_policy AS p ON p.polrelid = f.base
    CROSS JOIN (SELECT (xpath('//row/token/text()', query_to_xml('SELECT token FROM sql_saga.installation', false, false, '')))[1]::text AS token
                WHERE to_regclass('sql_saga.installation') IS NOT NULL) AS t
    WHERE p.polcmd IN ('r', '*');
SET LOCAL session_replication_role = replica;
SELECT format('CREATE POLICY %I ON %s FOR SELECT USING (%s)', w.probe, w.hist, w.base_qual)
FROM pg_temp.want AS w WHERE w.base_qual IS NOT NULL \gexec
UPDATE pg_temp.want AS w SET qual = pg_get_expr(p.polqual, p.polrelid)
FROM pg_policy AS p WHERE p.polrelid = w.hist AND p.polname = w.probe;
SELECT CASE WHEN to_regclass('sql_saga.installation') IS NULL THEN 'no installation token' ELSE (
       (SELECT count(*) FROM pg_temp.want AS w
         WHERE NOT EXISTS (SELECT FROM pg_policy AS p WHERE p.polrelid = w.hist AND p.polname = w.copy_name))
     + (SELECT count(*) FROM pg_temp.fam AS f JOIN pg_policy AS p ON p.polrelid = f.hist
         WHERE p.polname ~ '^sql_saga_[0-9a-f]{16}$'
           AND NOT EXISTS (SELECT FROM pg_temp.want AS w WHERE w.hist = f.hist AND w.copy_name = p.polname))
     + (SELECT count(*) FROM pg_temp.want AS w JOIN pg_policy AS p ON p.polrelid = w.hist AND p.polname = w.copy_name
         WHERE p.polcmd <> 'r' OR p.polroles <> w.polroles OR p.polpermissive <> w.polpermissive
            OR pg_get_expr(p.polqual, p.polrelid) IS DISTINCT FROM w.qual))::text END;
ROLLBACK;
SQL
}

# Missing or stale SYSTEM_TIME base-column snapshots (0 = every family's snapshot equals its live
# columns as a set). The snapshot only detects added/removed columns, so column order is not part of
# the contract: a restore recreates inherited children with inherited columns first (coordinator
# decision, step 6). Snapshot writes stay attnum-ordered; only comparisons are order-independent.
snapshot_faults() {
    local db=$1
    if [ "$(q "$db" "SELECT EXISTS (SELECT FROM pg_catalog.pg_attribute AS a WHERE a.attrelid = 'sql_saga.system_time_era'::regclass AND a.attname = 'table_columns_snapshot' AND a.attnum > 0 AND NOT a.attisdropped)")" != t ]; then
        echo missing
        return
    fi
    q "$db" "SELECT count(*) FROM sql_saga.system_time_era AS ste WHERE (SELECT array_agg(s ORDER BY s COLLATE \"C\") FROM unnest(ste.table_columns_snapshot) AS s) IS DISTINCT FROM (SELECT array_agg(a.attname ORDER BY a.attname COLLATE \"C\") FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS ns ON ns.oid = c.relnamespace JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid WHERE (ns.nspname, c.relname) = (ste.table_schema, ste.table_name) AND a.attnum > 0 AND NOT a.attisdropped)"
}

ids_as() {  # ids_as <db> <role> <relation>: sorted ids, or denied
    local r
    r=$(as_role "$1" "$2" "SELECT 'ids=' || coalesce(string_agg(id::text, ',' ORDER BY id), '') FROM $3")
    case "$r" in ids=*) echo "${r#ids=}" ;; *) echo denied ;; esac
}

# What every role sees and may do through every user relation and as-of function: the behavioural
# fingerprint compared between the fresh and the upgraded database (rows are counted, not listed).
role_matrix() {
    local db=$1 role rel out family kind call
    for rel in $(q "$db" "SELECT string_agg(format('%I', c.relname), ' ' ORDER BY c.relname) FROM pg_class AS c WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'v')"); do
        for role in ${PREFIX}_owner ${PREFIX}_r1 ${PREFIX}_regular ${PREFIX}_admin ${PREFIX}_none ${PREFIX}_blind; do
            out="$(as_role "$db" "$role" "SELECT count(*) FROM $rel")"
            echo "$rel $role select=$out"
            for priv in INSERT UPDATE DELETE; do
                echo "$rel $role $priv=$(q "$db" "SELECT has_table_privilege('$role', 'public.$rel', '$priv')")"
            done
        done
    done
    # Every registered query function, including custom names, is executed for every family/role.
    while IFS='|' read -r family kind call; do
        [ -n "$call" ] || continue
        for role in ${PREFIX}_owner ${PREFIX}_r1 ${PREFIX}_regular ${PREFIX}_admin ${PREFIX}_none ${PREFIX}_blind; do
            out="$(as_role "$db" "$role" "SELECT count(*) FROM $call")"
            echo "$family $kind $role execute=$out"
        done
    done <<EOF
$(q "$db" "SELECT string_agg(format('%I.%I|%s|%s', sv.table_schema, sv.table_name, q.kind, CASE q.kind WHEN 'as_of' THEN sv.func_as_of || '(now())' WHEN 'between' THEN sv.func_between || '(now() - interval ''1 day'', now())' WHEN 'between_symmetric' THEN sv.func_between_symmetric || '(now(), now() - interval ''1 day'')' ELSE sv.func_from_to || '(now() - interval ''1 day'', now())' END), E'\\n' ORDER BY sv.table_schema,sv.table_name,q.ord) FROM sql_saga.system_versioning AS sv CROSS JOIN (VALUES (1,'as_of'),(2,'between'),(3,'between_symmetric'),(4,'from_to')) AS q(ord,kind)")
EOF
}

tenant_isolation() {
    local db=$1 out="" role
    for role in ${PREFIX}_r1 ${PREFIX}_regular ${PREFIX}_admin ${PREFIX}_none; do
        out="$out $role:$(ids_as "$db" "$role" rdoc_with_history)"
    done
    echo "${out# }"
}
ISOLATION_EXPECTED="${PREFIX}_r1:1,1 ${PREFIX}_regular:2,2 ${PREFIX}_admin:2,2 ${PREFIX}_none:denied"

# Extension initial privileges on a managed user object are valid only while that object is an
# extension member. The upgrade must leave all family objects and FK helpers detached and free of
# privtype='e' rows, just like a fresh installation.
nonmember_managed_initprivs() {
    q "$1" "WITH managed(classoid,objoid) AS (
        SELECT 'pg_class'::regclass::oid, x.oid::oid FROM sql_saga.system_versioning AS sv
        CROSS JOIN LATERAL unnest(ARRAY[
            to_regclass(format('%I.%I',sv.history_schema_name,sv.history_table_name)),
            to_regclass(format('%I.%I',sv.history_schema_name,sv.history_table_name || '_gated')),
            to_regclass(format('%I.%I',sv.view_schema_name,sv.view_table_name))]) AS x(oid)
        UNION SELECT 'pg_class'::regclass::oid, to_regclass(format('%I.%I',uv.view_schema,uv.view_name))::oid FROM sql_saga.updatable_view AS uv
        UNION SELECT 'pg_proc'::regclass::oid, x.oid::oid FROM sql_saga.system_versioning AS sv
        CROSS JOIN LATERAL unnest(ARRAY[to_regprocedure(sv.func_as_of),to_regprocedure(sv.func_between),to_regprocedure(sv.func_between_symmetric),to_regprocedure(sv.func_from_to)]) AS x(oid)
        UNION SELECT 'pg_proc'::regclass::oid, to_regprocedure(fk.fk_helper_function)::oid FROM sql_saga.foreign_keys AS fk WHERE fk.type='regular_to_temporal'
    ) SELECT count(*) FROM pg_init_privs AS i JOIN managed AS m ON (m.classoid,m.objoid)=(i.classoid,i.objoid)
      WHERE i.privtype='e' AND NOT EXISTS (SELECT FROM pg_depend AS d JOIN pg_extension AS e ON e.oid=d.refobjid
        WHERE e.extname='sql_saga' AND (d.classid,d.objid,d.deptype)=(i.classoid,i.objoid,'e'::\"char\"))"
}

# ---------------------------------------------------------------------------------------------
# Section 5.5 structural assertions: one line per violated invariant.
# ---------------------------------------------------------------------------------------------
structural_violations() {
    sql "$1" <<SQL
CREATE TEMP TABLE violation (n serial, msg text);
DO \$chk\$
DECLARE
    v text;
    n bigint;
    tok text;
    r record;
    fam record;
    obj record;
    acl text;
    def text;
    want text;
    rw text := 'PUBLIC:DELETE,PUBLIC:INSERT,PUBLIC:SELECT,PUBLIC:UPDATE';
BEGIN
    SELECT x.extversion INTO v FROM pg_extension AS x WHERE x.extname = 'sql_saga';
    IF v IS DISTINCT FROM '$NEW_VERSION' THEN
        INSERT INTO violation (msg) VALUES (format('extversion is %s, expected $NEW_VERSION', v));
    END IF;

    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_attribute AS a
        WHERE a.attrelid = 'sql_saga.system_time_era'::regclass
          AND a.attname = 'table_columns_snapshot'
          AND a.attnum > 0
          AND NOT a.attisdropped
    ) THEN
        INSERT INTO violation (msg) VALUES ('system_time_era.table_columns_snapshot is missing');
    ELSE
        EXECUTE \$snapshot\$
            SELECT count(*)
            FROM sql_saga.system_time_era AS ste
            WHERE (SELECT array_agg(s ORDER BY s COLLATE "C") FROM unnest(ste.table_columns_snapshot) AS s) IS DISTINCT FROM (
                SELECT array_agg(a.attname ORDER BY a.attname COLLATE "C")
                FROM pg_catalog.pg_class AS c
                JOIN pg_catalog.pg_namespace AS ns ON ns.oid = c.relnamespace
                JOIN pg_catalog.pg_attribute AS a ON a.attrelid = c.oid
                WHERE (ns.nspname, c.relname) = (ste.table_schema, ste.table_name)
                  AND a.attnum > 0
                  AND NOT a.attisdropped
            )
        \$snapshot\$ INTO n;
        IF n <> 0 THEN
            INSERT INTO violation (msg) VALUES (format('%s system_time_era snapshots differ from live columns', n));
        END IF;
    END IF;

    IF to_regclass('sql_saga.installation') IS NULL THEN
        INSERT INTO violation (msg) VALUES ('sql_saga.installation is missing (no installation token)');
    ELSE
        EXECUTE 'SELECT count(*), min(token) FROM sql_saga.installation' INTO n, tok;
        IF n <> 1 THEN
            INSERT INTO violation (msg) VALUES (format('sql_saga.installation has %s rows, expected exactly 1', n));
        END IF;
        IF EXISTS (SELECT FROM pg_extension AS x WHERE x.extname = 'sql_saga' AND to_regclass('sql_saga.installation') = ANY (x.extconfig)) THEN
            INSERT INTO violation (msg) VALUES ('sql_saga.installation is an extension configuration table (it must not be dumped)');
        END IF;
    END IF;

    IF to_regclass('sql_saga.temporal_merge_cache') IS NOT NULL THEN
        INSERT INTO violation (msg) VALUES ('obsolete table sql_saga.temporal_merge_cache still exists');
    END IF;
    FOR r IN
        SELECT p.oid::regprocedure AS routine FROM pg_proc AS p
        WHERE p.pronamespace = 'sql_saga'::regnamespace
          AND p.proname IN ('temporal_merge_source_columns_hash', 'temporal_merge_cache_key', 'temporal_merge_cache_lookup',
                            'temporal_merge_cache_maybe_purge', 'temporal_merge_cache_store', 'temporal_merge_invalidate_cache',
                            'temporal_merge_cache_stats', 'temporal_merge_cache_invalidation')
        ORDER BY 1
    LOOP
        INSERT INTO violation (msg) VALUES (format('obsolete cache routine %s still exists', r.routine));
    END LOOP;
    IF EXISTS (SELECT FROM pg_event_trigger WHERE evtname = 'sql_saga_cache_invalidation') THEN
        INSERT INTO violation (msg) VALUES ('obsolete event trigger sql_saga_cache_invalidation still exists');
    END IF;
    FOR r IN SELECT evtname FROM pg_event_trigger WHERE evtfoid::regproc::text LIKE 'sql_saga.%' AND evtenabled = 'D' LOOP
        INSERT INTO violation (msg) VALUES (format('event trigger %s is disabled', r.evtname));
    END LOOP;
    -- every routine and relation in schema sql_saga is an extension member
    FOR r IN
        SELECT format('function %s', p.oid::regprocedure) AS o FROM pg_proc AS p
        WHERE p.pronamespace = 'sql_saga'::regnamespace
          AND NOT EXISTS (SELECT FROM pg_depend AS d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e')
          -- per-table synchronization functions generated by add_era are user-table objects by design
          AND p.proname NOT IN (SELECT e.sync_temporal_trg_function_name FROM sql_saga.era AS e WHERE e.sync_temporal_trg_function_name IS NOT NULL)
        UNION ALL
        SELECT format('relation %s', c.oid::regclass) FROM pg_class AS c
        WHERE c.relnamespace = 'sql_saga'::regnamespace AND c.relkind IN ('r', 'v', 'm', 'p')
          AND NOT EXISTS (SELECT FROM pg_depend AS d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
    LOOP
        INSERT INTO violation (msg) VALUES (format('%s in schema sql_saga is not an extension member', r.o));
    END LOOP;

    -- system-versioning families
    FOR fam IN
        SELECT sv.*, b.oid AS base, h.oid AS hist, w.oid AS wh, b.relowner AS owner,
               b.relforcerowsecurity AS base_force, h.relrowsecurity AS hist_rls, h.relforcerowsecurity AS hist_force,
               to_regclass(format('%I.%I', sv.history_schema_name, sv.history_table_name || '_gated')) AS gated
        FROM sql_saga.system_versioning AS sv
        JOIN pg_class AS b ON b.oid = to_regclass(format('%I.%I', sv.table_schema, sv.table_name))
        JOIN pg_class AS h ON h.oid = to_regclass(format('%I.%I', sv.history_schema_name, sv.history_table_name))
        LEFT JOIN pg_class AS w ON w.oid = to_regclass(format('%I.%I', sv.view_schema_name, sv.view_table_name))
        ORDER BY b.oid
    LOOP
        -- ownership and fixed ACLs of every derived object
        FOR obj IN
            SELECT 'history '  || fam.hist::regclass AS what, c.relowner AS owner, c.relacl AS acl, 'r'::"char" AS k, 'PUBLIC:SELECT' AS want FROM pg_class AS c WHERE c.oid = fam.hist
            UNION ALL SELECT 'with-history view ' || c.oid::regclass, c.relowner, c.relacl, 'r', 'PUBLIC:SELECT' FROM pg_class AS c WHERE c.oid = fam.wh
            UNION ALL SELECT 'history-gated view ' || c.oid::regclass, c.relowner, c.relacl, 'r', 'PUBLIC:SELECT' FROM pg_class AS c WHERE c.oid = fam.gated
            UNION ALL SELECT 'function ' || p.oid::regprocedure, p.proowner, p.proacl, 'f', 'PUBLIC:EXECUTE'
                FROM pg_proc AS p WHERE p.oid = ANY (ARRAY[to_regprocedure(fam.func_as_of), to_regprocedure(fam.func_between),
                                                         to_regprocedure(fam.func_between_symmetric), to_regprocedure(fam.func_from_to)])
        LOOP
            IF obj.owner <> fam.owner THEN
                INSERT INTO violation (msg) VALUES (format('%s is owned by %s, not by the base owner %s', obj.what, obj.owner::regrole, fam.owner::regrole));
            END IF;
            SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END || ':' || a.privilege_type, ','
                              ORDER BY CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END, a.privilege_type)
            INTO acl FROM aclexplode(COALESCE(obj.acl, acldefault(obj.k, obj.owner))) AS a WHERE a.grantee <> obj.owner;
            IF acl IS DISTINCT FROM obj.want THEN
                INSERT INTO violation (msg) VALUES (format('%s ACL is {%s}, expected the fixed {%s}', obj.what, acl, obj.want));
            END IF;
        END LOOP;

        IF fam.gated IS NULL THEN
            INSERT INTO violation (msg) VALUES (format('family %I.%I has no history-gated view %s_gated', fam.table_schema, fam.table_name, fam.history_table_name));
        ELSE
            def := pg_get_viewdef(fam.gated);
            IF def !~ 'has_table_privilege' OR def !~ 'row_security_active' OR def !~ '::regclass' THEN
                INSERT INTO violation (msg) VALUES (format('%s is not the canonical gate (has_table_privilege + row_security_active with regclass constants)', fam.gated));
            END IF;
            IF def ~ '''?[0-9]{4,}''?::oid' THEN
                INSERT INTO violation (msg) VALUES (format('%s persists a bare OID instead of a qualified regclass constant', fam.gated));
            END IF;
            IF EXISTS (SELECT FROM pg_class AS c WHERE c.oid = fam.gated AND 'security_invoker=on' = ANY (coalesce(c.reloptions, '{}'))) THEN
                INSERT INTO violation (msg) VALUES (format('%s must be owner-rights, not security_invoker', fam.gated));
            END IF;
        END IF;
        IF fam.wh IS NULL THEN
            INSERT INTO violation (msg) VALUES (format('family %I.%I lost its with-history view', fam.table_schema, fam.table_name));
        ELSE
            def := pg_get_viewdef(fam.wh);
            IF (SELECT count(*) FROM regexp_matches(def, 'UNION ALL', 'g')) <> 2
               OR fam.gated IS NULL OR position(fam.history_table_name || '_gated' IN def) = 0
               OR def !~ 'row_security_active' OR def !~ '__internal_history_policies_synchronized' THEN
                INSERT INTO violation (msg) VALUES (format('%s is not the three-branch with-history view (base, gated, RLS history)', fam.wh::regclass));
            END IF;
            IF def ~ '''?[0-9]{4,}''?::oid' THEN
                INSERT INTO violation (msg) VALUES (format('%s persists a bare OID instead of a qualified regclass constant', fam.wh::regclass));
            END IF;
            IF NOT EXISTS (SELECT FROM pg_class AS c WHERE c.oid = fam.wh AND c.reloptions && ARRAY['security_invoker=on', 'security_invoker=true']) THEN
                INSERT INTO violation (msg) VALUES (format('%s is not security_invoker', fam.wh::regclass));
            END IF;
        END IF;
        FOR r IN
            SELECT p.oid::regprocedure AS routine FROM pg_proc AS p
            WHERE p.oid = ANY (ARRAY[to_regprocedure(fam.func_as_of), to_regprocedure(fam.func_between),
                                     to_regprocedure(fam.func_between_symmetric), to_regprocedure(fam.func_from_to)])
              AND p.prosecdef
        LOOP
            INSERT INTO violation (msg) VALUES (format('%s must be SECURITY INVOKER', r.routine));
        END LOOP;

        -- history RLS, FORCE parity, fixed and copied policies
        IF NOT fam.hist_rls THEN
            INSERT INTO violation (msg) VALUES (format('history %s does not have row level security enabled', fam.hist::regclass));
        END IF;
        IF fam.hist_force <> fam.base_force THEN
            INSERT INTO violation (msg) VALUES (format('history %s FORCE row level security is %s, base %s has %s', fam.hist::regclass, fam.hist_force, fam.base::regclass, fam.base_force));
        END IF;
        IF tok IS NOT NULL THEN
            SELECT count(*) INTO n FROM pg_policy AS p WHERE p.polrelid = fam.hist AND p.polname = 'sql_saga_history_reader_' || tok AND p.polpermissive AND p.polcmd = 'r';
            IF n <> 1 THEN
                INSERT INTO violation (msg) VALUES (format('history %s has %s permissive reader policies for the current token, expected 1', fam.hist::regclass, n));
            END IF;
            SELECT count(*) INTO n FROM pg_policy AS p WHERE p.polrelid = fam.hist AND p.polname = 'sql_saga_history_base_select_' || tok AND NOT p.polpermissive AND p.polcmd = 'r';
            IF n <> 1 THEN
                INSERT INTO violation (msg) VALUES (format('history %s has %s restrictive base-select policies for the current token, expected 1', fam.hist::regclass, n));
            END IF;
            FOR r IN SELECT p.polname FROM pg_policy AS p WHERE p.polrelid = fam.hist AND p.polname ~ '^sql_saga_history_(reader|base_select)_'
                       AND p.polname NOT IN ('sql_saga_history_reader_' || tok, 'sql_saga_history_base_select_' || tok) LOOP
                INSERT INTO violation (msg) VALUES (format('history %s keeps fixed policy %s of another installation token', fam.hist::regclass, r.polname));
            END LOOP;
        END IF;
        FOR r IN SELECT p.polname FROM pg_policy AS p WHERE p.polrelid = fam.hist
                   AND p.polname !~ '^sql_saga_([0-9a-f]{16}|history_reader_[0-9a-z]+|history_base_select_[0-9a-z]+)$' LOOP
            INSERT INTO violation (msg) VALUES (format('history %s has non-managed policy %s', fam.hist::regclass, r.polname));
        END LOOP;
    END LOOP;

    -- FOR PORTION OF and current views
    FOR obj IN
        SELECT uv.*, c.oid AS vid, c.relowner AS vowner, c.relacl AS vacl, c.reloptions AS opts, b.relowner AS bowner, e.range_column_name,
               e.valid_from_column_name, e.valid_until_column_name, e.valid_to_column_name
        FROM sql_saga.updatable_view AS uv
        JOIN sql_saga.era AS e USING (table_schema, table_name, era_name)
        JOIN pg_class AS c ON c.oid = to_regclass(format('%I.%I', uv.view_schema, uv.view_name))
        JOIN pg_class AS b ON b.oid = to_regclass(format('%I.%I', uv.table_schema, uv.table_name))
        ORDER BY 1, 2
    LOOP
        IF obj.vowner <> obj.bowner THEN
            INSERT INTO violation (msg) VALUES (format('%s view %s is owned by %s, not by the base owner', obj.view_type, obj.vid::regclass, obj.vowner::regrole));
        END IF;
        SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END || ':' || a.privilege_type, ','
                          ORDER BY CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END, a.privilege_type)
        INTO acl FROM aclexplode(COALESCE(obj.vacl, acldefault('r', obj.vowner))) AS a WHERE a.grantee <> obj.vowner;
        IF acl IS DISTINCT FROM rw THEN
            INSERT INTO violation (msg) VALUES (format('%s view %s ACL is {%s}, expected the fixed {%s}', obj.view_type, obj.vid::regclass, acl, rw));
        END IF;
        IF NOT coalesce(obj.opts, '{}') && ARRAY['security_invoker=on', 'security_invoker=true'] THEN
            INSERT INTO violation (msg) VALUES (format('%s view %s is not security_invoker', obj.view_type, obj.vid::regclass));
        END IF;
        IF obj.view_type = 'current' THEN
            IF NOT coalesce(obj.opts, '{}') && ARRAY['security_barrier=true', 'security_barrier=on'] THEN
                INSERT INTO violation (msg) VALUES (format('current view %s is not security_barrier', obj.vid::regclass));
            END IF;
            FOR r IN
                SELECT a.arg FROM pg_trigger AS t
                CROSS JOIN LATERAL unnest(string_to_array(encode(t.tgargs, 'escape'), '\\000')) AS a(arg)
                WHERE t.tgrelid = obj.vid AND t.tgname = obj.trigger_name
                  AND a.arg IN (obj.range_column_name, obj.valid_from_column_name, obj.valid_until_column_name, obj.valid_to_column_name)
            LOOP
                INSERT INTO violation (msg) VALUES (format('current view %s identity still includes era column %s (P2 range-only identity fix not applied)', obj.vid::regclass, r.arg));
            END LOOP;
        END IF;
    END LOOP;
END;
\$chk\$;
SELECT msg FROM violation ORDER BY n;
SQL
}

# ---------------------------------------------------------------------------------------------
# Section 5.6 behaviour (run against both the upgraded and the fresh database)
# ---------------------------------------------------------------------------------------------
behaviour() {
    local db=$1 r out tok copy
    echo "  -- behaviour on $db"
    check "tenant isolation through rdoc_with_history" "$ISOLATION_EXPECTED" "$(tenant_isolation "$db")"
    check "r1 reads only tenant a history directly from rdoc_history" "1" "$(ids_as "$db" ${PREFIX}_r1 rdoc_history)"
    check "regular reads only tenant b history directly from rdoc_history" "2" "$(ids_as "$db" ${PREFIX}_regular rdoc_history)"
    r=$(ids_as "$db" ${PREFIX}_none rdoc_history)
    case "$r" in ""|denied) ok "a role without SELECT on rdoc reads no rows from rdoc_history" ;; *) fail "saga_up_none read rdoc_history rows '$r'" ;; esac
    r=$(ids_as "$db" ${PREFIX}_none sv_history)
    case "$r" in ""|denied) ok "a role without SELECT on sv reads no rows from sv_history" ;; *) fail "saga_up_none read sv_history rows '$r'" ;; esac
    for rel in sv sv_with_history sv_history_gated "sv__as_of(now())" "sv__between(now() - interval '1 day', now())"; do
        r=$(as_role "$db" ${PREFIX}_none "SELECT count(*) FROM $rel")
        check "saga_up_none is refused by the base table through $rel" "denied: permission denied for table sv" "$r"
    done
    check "FORCE owner is filtered identically on fdoc_with_history" "1,1" "$(ids_as "$db" ${PREFIX}_owner fdoc_with_history)"
    check "FORCE owner is filtered identically on fdoc_history" "1" "$(ids_as "$db" ${PREFIX}_owner fdoc_history)"
    check "r1 reads custom-named family through zb_at()" "1" "$(as_role "$db" ${PREFIX}_r1 "SELECT count(*) FROM zb_at(now())")"
    check "r1 (hardened defaults) runs the as-of function sv__as_of()" "2" "$(as_role "$db" ${PREFIX}_r1 "SELECT count(*) FROM sv__as_of(now())")"
    check "admin (inherits regular) reads sv_with_history" "4" "$(as_role "$db" ${PREFIX}_admin "SELECT count(*) FROM sv_with_history")"

    out=$(sql "$db" <<SQL
BEGIN;
CREATE TEMP TABLE acl0 AS
    SELECT string_agg(c.oid::regclass || '=' || coalesce(c.relacl::text, ''), ';' ORDER BY c.oid::regclass::text) AS a
    FROM pg_class AS c WHERE c.relname IN ('sv_with_history', 'sv_history', 'sv_history_gated');
GRANT SELECT ON sv TO ${PREFIX}_none;
SET ROLE ${PREFIX}_none;
SELECT 'n=' || count(*) FROM sv_with_history;
RESET ROLE;
SELECT 'acl_unchanged=' || ((SELECT a FROM acl0) = (SELECT string_agg(c.oid::regclass || '=' || coalesce(c.relacl::text, ''), ';' ORDER BY c.oid::regclass::text)
                                                    FROM pg_class AS c WHERE c.relname IN ('sv_with_history', 'sv_history', 'sv_history_gated')));
ROLLBACK;
SQL
)
    check "GRANT on the base takes effect at once and leaves derived ACLs alone" "n=4,acl_unchanged=true" "$(printf '%s\n' "$out" | paste -sd, -)"
    out=$(sql "$db" <<SQL
BEGIN;
REVOKE SELECT ON sv FROM ${PREFIX}_r1;
SET ROLE ${PREFIX}_r1;
SELECT count(*) FROM sv_with_history;
ROLLBACK;
SQL
)
    check "REVOKE on the base takes effect at once" "ERROR:  permission denied for table sv" "$(printf '%s\n' "$out" | grep -m1 ERROR)"

    tok=$(printf "SELECT (xpath('//row/token/text()', query_to_xml('SELECT token FROM sql_saga.installation', false, false, '')))[1]::text WHERE to_regclass('sql_saga.installation') IS NOT NULL\n" | sql "$db")
    copy="sql_saga_$(printf '%s' "tenant_c$tok" | md5 2>/dev/null || printf '%s' "tenant_c$tok" | md5sum)"
    copy=$(printf '%s' "$copy" | cut -c1-25)
    out=$(sql "$db" <<SQL
BEGIN;
SET client_min_messages = notice;
CREATE POLICY tenant_c ON rdoc FOR SELECT TO ${PREFIX}_none USING (tenant = 'c');
DROP POLICY tenant_c ON rdoc;
ROLLBACK;
SQL
)
    check "CREATE POLICY on the base creates the tokenized history copy (exact NOTICE)" \
        "NOTICE:  sql_saga: Created policy $copy on public.rdoc_history as the history copy of policy tenant_c on public.rdoc" \
        "$(printf '%s\n' "$out" | grep -m1 'Created policy')"
    check "DROP POLICY on the base drops the history copy (exact NOTICE)" \
        "NOTICE:  sql_saga: Dropped policy $copy on public.rdoc_history, the history copy of policy tenant_c on public.rdoc" \
        "$(printf '%s\n' "$out" | grep -m1 'Dropped policy')"
    out=$(sql "$db" -v VERBOSITY=default <<SQL
BEGIN;
SET LOCAL session_replication_role = replica;
SELECT format('DROP POLICY %I ON rdoc_history', 'sql_saga_' || left(md5('tenant_a' || '$tok'), 16)) \gexec
SET LOCAL session_replication_role = origin;
SET ROLE ${PREFIX}_r1;
SELECT count(*) FROM rdoc_with_history;
ROLLBACK;
SQL
)
    check "a missing policy copy fails closed" "ERROR:  sql_saga: history of rdoc is not synchronized (1 policy copies missing, 0 stale)" "$(printf '%s\n' "$out" | grep -m1 ERROR)"
    check "the fail-closed error tells how to repair" "HINT:  Run: SELECT sql_saga.sync_history_policies('rdoc');" "$(printf '%s\n' "$out" | grep -m1 HINT)"

    out=$(sql "$db" <<SQL
BEGIN;
SET ROLE ${PREFIX}_r1;
UPDATE fp__for_portion_of_valid SET x = 'by r1' WHERE id = 1;
SELECT 'fpo_ok';
INSERT INTO fp__current_valid (id, x) VALUES (9, 'new');
SELECT 'current_ok=' || count(*) FROM fp WHERE id = 9;
ROLLBACK;
SQL
)
    check "authorized FOR PORTION OF update and current-view insert (range-only identity) succeed" "fpo_ok,current_ok=1" "$(printf '%s\n' "$out" | paste -sd, -)"
    r=$(as_role "$db" ${PREFIX}_regular "UPDATE fp__for_portion_of_valid SET x = 'no' WHERE id = 1")
    check "unauthorized FOR PORTION OF update is refused at the base table" "denied: permission denied for table fp" "$r"
    out=$(sql "$db" <<SQL
BEGIN;
SET ROLE ${PREFIX}_r1;
CREATE TEMP TABLE src_r1 (row_id int, id int, valid_range daterange, x text) ON COMMIT DROP;
INSERT INTO src_r1 VALUES (1, 7, '[2025-01-01,infinity)', 'merged');
CALL sql_saga.temporal_merge(target_table => 'fp', source_table => 'src_r1',
    primary_identity_columns => '{id}', mode => 'MERGE_ENTITY_UPSERT', era_name => 'valid');
SELECT 'merged=' || count(*) FROM fp WHERE id = 7;
ROLLBACK;
SQL
)
    check "temporal_merge works for a hardened non-superuser without the shared cache" "merged=1" "$(printf '%s\n' "$out" | grep -m1 -E 'merged=|ERROR')"
    check "history policy copies in sync" "0" "$(policy_copy_faults "$db")"

    # Writes and history after the upgrade (1.1 by-name writer: history-only column, dropped slot).
    out=$(sql "$db" <<SQL
BEGIN;
UPDATE fdoc SET body = 'v3' WHERE id = 1;
SET LOCAL row_security = off;
SELECT 'fdoc_hist=' || count(*) || ',' || count(*) FILTER (WHERE archived_note IS NULL) FROM fdoc_history WHERE id = 1;
UPDATE sv SET x = 'v3' WHERE id = 1;
SELECT 'sv_hist=' || count(*) FROM sv_history WHERE id = 1;
ROLLBACK;
SQL
)
    check "writes record history by column name (history-only column, dropped slot)" "fdoc_hist=2,2,sv_hist=2" "$(printf '%s\n' "$out" | grep -E '^(fdoc_hist|sv_hist)=|ERROR' | paste -sd, -)"
    out=$(sql "$db" <<SQL
BEGIN;
SET client_min_messages = notice;
ALTER TABLE sv ADD COLUMN y int;
ALTER TABLE sv_history ADD COLUMN y int;
SELECT sql_saga.rebuild_system_versioning_views('sv');
SELECT 'cols=' || count(*) FROM pg_attribute WHERE attrelid = 'sv_with_history'::regclass AND attname = 'y';
SET ROLE ${PREFIX}_r1;
SELECT 'r1=' || count(*) FROM sv__as_of(now());
ROLLBACK;
SQL
)
    check "rebuild_system_versioning_views after a manual column add" "NOTICE:  sql_saga: Rebuilt SYSTEM VERSIONING views and query functions for table public.sv,cols=1,r1=2" \
        "$(printf '%s\n' "$out" | grep -E 'Rebuilt|^cols=|^r1=|ERROR' | paste -sd, -)"

    # Managed table inheritance: the parent and child families both stay managed, a write through the
    # parent records history in the child's own family, and a parent column add propagates to the
    # child's snapshot (the inheritance branch of the rename/shape follower) and rebuilds cleanly.
    check "inheritance fixture: ip and ic are a managed parent/child pair, ep and ec too" "ic<ip,ec<ep|ic,ip|ec,ep" \
        "$(q "$db" "SELECT (SELECT string_agg(i.inhrelid::regclass || '<' || i.inhparent::regclass, ',' ORDER BY 1) FROM pg_inherits AS i WHERE i.inhparent IN ('ip'::regclass, 'ep'::regclass)) || '|' || (SELECT string_agg(table_name, ',' ORDER BY table_name) FROM sql_saga.system_versioning WHERE table_name IN ('ip','ic')) || '|' || (SELECT string_agg(table_name, ',' ORDER BY table_name) FROM sql_saga.era WHERE table_name IN ('ep','ec'))")"
    out=$(sql "$db" <<SQL
BEGIN;
SET client_min_messages = warning;
UPDATE ip SET x = x || '3';
SET LOCAL row_security = off;
SELECT 'hist=' || (SELECT count(*) FROM ONLY ip_history) || ',' || (SELECT count(*) FROM ic_history);
ALTER TABLE ip ADD COLUMN z int;
ALTER TABLE ip_history ADD COLUMN z int;
ALTER TABLE ic_history ADD COLUMN z int;
SELECT sql_saga.rebuild_system_versioning_views('ip');
SELECT sql_saga.rebuild_system_versioning_views('ic');
SELECT 'snap=' || (SELECT string_agg(s, ',' ORDER BY s COLLATE "C") FROM sql_saga.system_time_era, unnest(table_columns_snapshot) AS s WHERE table_name = 'ic');
SELECT sql_saga.check_integrity();
SELECT 'integrity=ok';
UPDATE ec__for_portion_of_valid SET x = 'q', valid_from = '2025-01-01', valid_until = 'infinity' WHERE id = 1;
SELECT 'ec=' || count(*) FROM ec;
ROLLBACK;
SQL
)
    check "inheritance: parent write records child history, parent column add reaches the child family, FOR PORTION OF on the era child splits" \
        "hist=2,2,snap=id,system_valid_range,x,y,z,integrity=ok,ec=2" \
        "$(printf '%s\n' "$out" | grep -E '^(hist|snap|integrity|ec)=|ERROR' | paste -sd, -)"

    # Foreign keys created under 1.0 (temporal and regular) still enforce after the upgrade.
    out=$(sql "$db" <<SQL
BEGIN;
SET ROLE ${PREFIX}_r1;
INSERT INTO tchild (id, par_id, valid_from, valid_until) VALUES (2, 1, '2024-02-01', '2024-03-01');
INSERT INTO rchild VALUES (2, 1);
SELECT 'fk_ok';
ROLLBACK;
SQL
)
    check "valid temporal and regular FK inserts succeed" "fk_ok" "$(printf '%s\n' "$out" | grep -m1 -E 'fk_ok|ERROR')"
    r=$(as_role "$db" ${PREFIX}_r1 "INSERT INTO tchild (id, par_id, valid_from, valid_until) VALUES (3, 2, '2024-06-01', '2026-01-01')")
    case "$r" in *"violates foreign key"*) ok "temporal FK refuses a child outliving its parent" ;; *) fail "temporal FK did not refuse an uncovered child: '$r'" ;; esac
    r=$(as_role "$db" ${PREFIX}_r1 "INSERT INTO rchild VALUES (3, 99)")
    case "$r" in denied*) ok "regular FK refuses a missing parent" ;; *) fail "regular FK accepted a missing parent: '$r'" ;; esac
    r=$(as_role "$db" ${PREFIX}_r1 "DELETE FROM par WHERE id = 2")
    case "$r" in denied*) ok "regular FK protects a referenced parent from DELETE" ;; *) fail "referenced parent deleted: '$r'" ;; esac

    out=$(sql "$db" <<SQL
BEGIN;
SET ROLE ${PREFIX}_blind;
INSERT INTO rchild VALUES (20, 1);
SELECT 'blind_valid';
ROLLBACK;
SQL
)
    check "INSERT-only regular-FK role inserts a valid reference without parent SELECT" "blind_valid" "$(printf '%s\n' "$out" | grep -m1 -E 'blind_valid|ERROR')"
    r=$(as_role "$db" ${PREFIX}_blind "INSERT INTO rchild VALUES (21, 999)")
    # Adapted for 1.3 (Design B, sql/129): the referencing side is a constraint trigger, so a missing key
    # raises its foreign key violation; up to 1.2 it was the child CHECK's violation.
    if [ "$NEW_VERSION" = 1.2 ]; then want_violation="violates check constraint"; else want_violation="violates foreign key constraint"; fi
    case "$r" in *"$want_violation"*) ok "INSERT-only regular-FK role gets the $want_violation error for a missing key" ;; *"permission denied"*) fail "regular FK leaked a parent SELECT requirement: '$r'" ;; *) fail "regular FK missing-key result was not its check violation: '$r'" ;; esac

    check "fixtures cover every unique_key_type enum value" "" \
        "$(q "$db" "SELECT coalesce(string_agg(v::text,',' ORDER BY v::text),'') FROM unnest(enum_range(NULL::sql_saga.unique_key_type)) AS v WHERE NOT EXISTS (SELECT FROM sql_saga.unique_keys AS u WHERE u.key_type=v)")"
    check "fixtures cover every fg_type enum value" "" \
        "$(q "$db" "SELECT coalesce(string_agg(v::text,',' ORDER BY v::text),'') FROM unnest(enum_range(NULL::sql_saga.fg_type)) AS v WHERE NOT EXISTS (SELECT FROM sql_saga.foreign_keys AS f WHERE f.type=v)")"
    check "fixtures cover every updatable_view_type enum value" "" \
        "$(q "$db" "SELECT coalesce(string_agg(v::text,',' ORDER BY v::text),'') FROM unnest(enum_range(NULL::sql_saga.updatable_view_type)) AS v WHERE NOT EXISTS (SELECT FROM sql_saga.updatable_view AS u WHERE u.view_type=v)")"

    # Native library (internal to sql_saga, never a separately installable extension).
    r=$(q "$db" "SELECT sql_saga.native_library_version() = (SELECT extversion FROM pg_extension WHERE extname='sql_saga')")
    check "native library version equals sql_saga extversion" "t" "$r"
    check "sql_saga_native is not an available extension" "0" "$(q "$db" "SELECT count(*) FROM pg_available_extensions WHERE name = 'sql_saga_native'")"

    # --clean restore teardown predicate and the as-of regrant trigger exist and are wired.
    check "--clean teardown predicate exists, not executable by PUBLIC" "t|f" \
        "$(q "$db" "SELECT (to_regprocedure('sql_saga.__internal_is_clean_teardown()') IS NOT NULL) || '|' || coalesce(has_function_privilege('public', 'sql_saga.__internal_is_clean_teardown()', 'EXECUTE')::text, 'missing')" | sed 's/true/t/g; s/false/f/g')"
    check "system_versioning regrant trigger present" "1" \
        "$(q "$db" "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'sql_saga.system_versioning'::regclass AND tgname = 'system_versioning_grant_query_functions' AND tgenabled <> 'D'")"
}

assert_structure() {
    local db=$1 v n=0
    echo "  -- structure of $db"
    v=$(structural_violations "$db")
    if printf '%s\n' "$v" | grep -q '^ERROR'; then
        fail "structural check could not run on $db: $(printf '%s\n' "$v" | grep -m1 '^ERROR')"
        return
    fi
    while IFS= read -r line; do
        [ -n "$line" ] || continue
        n=$((n + 1))
        if [ $n -le 25 ]; then fail "$line"; fi
    done <<EOF
$v
EOF
    if [ $n -gt 25 ]; then fail "... and $((n - 25)) more structural violations on $db (full list: $WORK/$db.structure)"; fi
    printf '%s\n' "$v" >"$WORK/$db.structure"
    [ $n -eq 0 ] && ok "all section 5.5 invariants hold on $db"
}

assert_integrity() {
    local db=$1 result
    result=$(q "$db" "SELECT sql_saga.check_integrity()::text = ''")
    check "check_integrity passes on $db" "t" "$result"
}

run_preflight() {  # run_preflight <db>: prints output, returns psql status
    psql -X -q -v ON_ERROR_STOP=1 -d "$1" -f "$PREFLIGHT" 2>&1
}

# The 8 routines released 1.0 created without pg_init_privs and that the 1.0--1.1 part grants to PUBLIC
# (exact regprocedure identities; devops/test_generate_update_scripts.py ACL_GUARD_ROUTINES_10).
CANON10_ROUTINES="sql_saga.for_portion_of_trigger()
sql_saga.current_view_trigger()
sql_saga.temporal_merge(regclass,regclass,text[],sql_saga.temporal_merge_mode,name,name,name,boolean,text[],sql_saga.temporal_merge_delete_mode,boolean,name,name,name,name,text[],boolean)
sql_saga.temporal_merge_plan(regclass,regclass,sql_saga.temporal_merge_mode,name,text[],name,name,sql_saga.temporal_merge_delete_mode,jsonb,text[],boolean,boolean)
sql_saga.temporal_merge_plan_native(oid,oid,text,text,text[],text,text,text,jsonb,text[],boolean,boolean)
sql_saga.temporal_merge_execute(regclass,regclass,text[],sql_saga.temporal_merge_mode,name,name,name,boolean,text[],sql_saga.temporal_merge_delete_mode,boolean,name,name,name,name,text[],boolean)
sql_saga.temporal_merge_drop_temp_tables()
sql_saga.temporal_merge_executor_introspect(oid,oid,text[],text[],text,text[],text,text)"
canon10_grants() { local r; printf '%s\n' "$CANON10_ROUTINES" | while IFS= read -r r; do echo "GRANT EXECUTE ON ROUTINE $r TO PUBLIC;"; done; }
# acl10_refusal <db> <label> <routine named first>: the 1.0 update refuses a noncanonical routine ACL, atomically,
# with the frozen guard text of the released 1.0 to 1.3 update (versions/sql_saga--1.0--1.3.sql).
ACL10_HINT="The update would record the current privileges as the extension's initial privileges, so pg_dump would no longer dump them. Check each of the eight routines listed in doc/upgrade.md. In one transaction, as the routine owner: note the exact current grants, change EXECUTE so that only the routine owner and PUBLIC hold it (without grant option), run ALTER EXTENSION sql_saga UPDATE, then reapply the noted site changes outside the extension in the same transaction. doc/upgrade.md has examples."
acl10_refusal() {
    local db=$1 label=$2 routine=$3 before out acl
    acl=$(q "$db" "SELECT coalesce(proacl::text, '<missing>') FROM pg_proc WHERE oid = to_regprocedure('$routine')")
    before="$(ext_snapshot "$db" | md5)|$(dump_schema "$db" | md5)|$(acl_digest "$db")"
    out=$(printf "\\set VERBOSITY verbose\nALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$db" 2>&1 | sed -e 's/^psql:[^ ]*:[0-9]*: //')
    check "$label: the update refuses with the exact guard message" \
        "ERROR:  55000: sql_saga: routine $routine has privileges $acl that differ from the standard sql_saga privileges (EXECUTE for its owner and PUBLIC); the update from 1.0 cannot carry them over" \
        "$(printf '%s\n' "$out" | grep -m1 '^ERROR:')"
    check "$label: the HINT gives the exact owner recipe" "HINT:  $ACL10_HINT" "$(printf '%s\n' "$out" | grep -m1 '^HINT:')"
    check "$label: refusal leaves extversion 1.0" "1.0" "$(v13_version "$db")"
    check "$label: refusal leaves extension objects, schema and ACLs unchanged" "$before" \
        "$(ext_snapshot "$db" | md5)|$(dump_schema "$db" | md5)|$(acl_digest "$db")"
}
# health10_route <statements after the restore, before COMMIT>: one owner transaction on a released 1.0 database
# whose sql_saga_health_checks refuses GRANTs once a history table has an explicit ACL: record its mode, disable
# ONLY that event trigger, grant the canonical ACL, restore the exact prior mode, then the given statements.
health10_route() {
    printf "BEGIN;
SELECT set_config('upgrade_test.health_checks_mode', (SELECT evtenabled::text FROM pg_event_trigger WHERE evtname = 'sql_saga_health_checks'), true);
ALTER EVENT TRIGGER sql_saga_health_checks DISABLE;
%s
DO \$restore\$ BEGIN
    EXECUTE format('ALTER EVENT TRIGGER sql_saga_health_checks %%s', CASE current_setting('upgrade_test.health_checks_mode')
        WHEN 'O' THEN 'ENABLE' WHEN 'A' THEN 'ENABLE ALWAYS' WHEN 'R' THEN 'ENABLE REPLICA' WHEN 'D' THEN 'DISABLE' END);
END \$restore\$;
%s
COMMIT;\n" "$(canon10_grants)" "$1"
}
v13_version() { q "$1" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'"; }

# =============================================================================================
trap cleanup EXIT
command -v psql >/dev/null || die "psql not found"
[ "$(psql -X -At -d postgres -c 'SELECT rolsuper FROM pg_roles WHERE rolname = current_user' 2>>"$LOG")" = t ] || die "needs a superuser via the libpq environment"
echo "upgrade test: $BASELINE_TAG ($BASELINE_VERSION) -> $NEW_VERSION   server: $(psql -X -At -d postgres -c 'SHOW server_version')   work: $WORK"

# ---------------------------------------------------------------------------------------------
section "artifact"
# ---------------------------------------------------------------------------------------------
TAG_COMMIT=$(git -C "$REPO" rev-parse --verify -q "$BASELINE_TAG^{commit}") || die "tag $BASELINE_TAG not found"
case "$TAG_COMMIT" in "$BASELINE_COMMIT"*) ok "$BASELINE_TAG is commit $BASELINE_COMMIT" ;; *) fail "$BASELINE_TAG is $TAG_COMMIT, not the released $BASELINE_COMMIT" ;; esac
BASELINE_BUILD="$WORK/baseline-$BASELINE_VERSION"
mkdir -p "$BASELINE_BUILD" "$WORK/head" "$EXT" "$FOREIGN_EXT"
git -C "$REPO" archive "$BASELINE_TAG" | tar -x -C "$BASELINE_BUILD" || die "git archive $BASELINE_TAG"
if [ "$OLD_BINARIES" = 1 ]; then
    make -C "$BASELINE_BUILD" PG_CONFIG="$PG_CONFIG" >"$WORK/baseline.build.log" 2>&1 || die "building $BASELINE_TAG (see $WORK/baseline.build.log)"
    OLD_LIB="$BASELINE_BUILD"
    ls "$OLD_LIB"/sql_saga.* >/dev/null 2>&1 || die "no $BASELINE_VERSION C library in $OLD_LIB"
    # v1.0's Makefile does not build its native planner (installed separately then); build it from the tag as later
    # Makefiles do, or the fixture would load the candidate's library, which reads the candidate's catalog layout.
    if [ -f "$BASELINE_BUILD/native/Cargo.toml" ] && ! ls "$BASELINE_BUILD"/native/target/release/*sql_saga_native* >/dev/null 2>&1; then
        (
            cd "$BASELINE_BUILD/native" || exit 1
            if [ "$(uname)" = Darwin ]; then
                export LIBCLANG_PATH="${LIBCLANG_PATH:-$(dirname "$(xcrun --find clang)")/../lib}"
                export BINDGEN_EXTRA_CLANG_ARGS="${BINDGEN_EXTRA_CLANG_ARGS:--isysroot $(xcrun --show-sdk-path)}"
            fi
            PGRX_PG_CONFIG_PATH=$(command -v "$PG_CONFIG") cargo build --release --lib --locked --no-default-features \
                --features "pg$("$PG_CONFIG" --version | sed -E 's/^PostgreSQL ([0-9]+).*/\1/')"
        ) >>"$WORK/baseline.build.log" 2>&1 || die "building the $BASELINE_TAG native library (see $WORK/baseline.build.log)"
    fi
    if ls "$BASELINE_BUILD"/native/target/release/*sql_saga_native* >/dev/null 2>&1; then
        # Cargo prefixes cdylibs with lib, while PostgreSQL loads sql_saga_native.
        # Stage the runtime name explicitly so old fixtures cannot silently use the global candidate.
        BASELINE_NATIVE_DIR="$WORK/baseline-native"
        mkdir -p "$BASELINE_NATIVE_DIR"
        case "$(uname)" in Darwin) native_suffix=dylib ;; *) native_suffix=so ;; esac
        cp "$BASELINE_BUILD/native/target/release/libsql_saga_native.$native_suffix" "$BASELINE_NATIVE_DIR/sql_saga_native.$native_suffix" || die "staging released native library"
        OLD_LIB="$OLD_LIB:$BASELINE_NATIVE_DIR"
    fi
else
    make -C "$BASELINE_BUILD" PG_CONFIG="$PG_CONFIG" "sql_saga--$BASELINE_VERSION.sql" >"$WORK/baseline.build.log" 2>&1 || die "building $BASELINE_TAG SQL"
    OLD_LIB=""
fi
if [ "$BASELINE_VERSION" = 1.0 ] && [ "$OLD_BINARIES" = 1 ]; then
    V11_BUILD="$WORK/baseline-1.1"
    mkdir -p "$V11_BUILD"
    git -C "$REPO" archive v1.1 | tar -x -C "$V11_BUILD" || die "git archive v1.1"
    make -C "$V11_BUILD" PG_CONFIG="$PG_CONFIG" >"$WORK/baseline-1.1.build.log" 2>&1 || die "building v1.1 for the query-function anchor (see $WORK/baseline-1.1.build.log)"
    V11_LIB="$WORK/baseline-1.1-lib"
    mkdir -p "$V11_LIB"
    V11_C_LIB=$(find "$V11_BUILD" -maxdepth 1 \( -name 'sql_saga.so' -o -name 'sql_saga.dylib' \) -print | head -1)
    [ -n "$V11_C_LIB" ] || die "no v1.1 C library for the query-function anchor"
    cp "$V11_C_LIB" "$V11_LIB/"
    V11_NATIVE_LIB=$(find "$V11_BUILD/native/target/release" -maxdepth 1 \( -name 'libsql_saga_native.so' -o -name 'libsql_saga_native.dylib' \) -print | head -1)
    [ -n "$V11_NATIVE_LIB" ] || die "no v1.1 native library for the query-function anchor"
    case "$V11_NATIVE_LIB" in
        *.dylib) cp "$V11_NATIVE_LIB" "$V11_LIB/sql_saga_native.dylib" ;;
        *.so) cp "$V11_NATIVE_LIB" "$V11_LIB/sql_saga_native.so" ;;
        *) die "unrecognized v1.1 native library suffix: $V11_NATIVE_LIB" ;;
    esac
else
    V11_LIB=""
fi
[ -s "$BASELINE_BUILD/sql_saga--$BASELINE_VERSION.sql" ] || die "$BASELINE_TAG produced no sql_saga--$BASELINE_VERSION.sql"
cp "$BASELINE_BUILD/sql_saga--$BASELINE_VERSION.sql" "$EXT/" || die "copy $BASELINE_VERSION script"
echo "    $BASELINE_VERSION script from $BASELINE_TAG: md5 $(md5 -q "$EXT/sql_saga--$BASELINE_VERSION.sql" 2>/dev/null || md5sum "$EXT/sql_saga--$BASELINE_VERSION.sql" | cut -d' ' -f1)"

CANDIDATE_OK=1
if [ -f "$CANDIDATE_DIR/sql_saga.control" ]; then
    cp "$CANDIDATE_DIR/sql_saga.control" "$EXT/"
    DEFV=$(sed -n "s/^default_version[[:space:]]*=[[:space:]]*'\([^']*\)'.*/\1/p" "$EXT/sql_saga.control")
    check "candidate control default_version" "$NEW_VERSION" "$DEFV"
else
    fail "no sql_saga.control in $CANDIDATE_DIR"; CANDIDATE_OK=0
    cp "$BASELINE_BUILD/sql_saga.control" "$EXT/"
fi
for f in "sql_saga--$NEW_VERSION.sql" $(cd "$CANDIDATE_DIR" && ls sql_saga--*.sql); do
    [ "$f" = "sql_saga--$BASELINE_VERSION.sql" ] && continue
    if [ -f "$CANDIDATE_DIR/$f" ]; then cp "$CANDIDATE_DIR/$f" "$EXT/"; ok "candidate ships $f"
    else fail "candidate ships $f (missing in $CANDIDATE_DIR)"; CANDIDATE_OK=0; fi
done
if [ -f "$CANDIDATE_DIR/sql_saga--$BASELINE_VERSION.sql" ]; then
    if cmp -s "$CANDIDATE_DIR/sql_saga--$BASELINE_VERSION.sql" "$BASELINE_BUILD/sql_saga--$BASELINE_VERSION.sql"; then
        ok "shipped sql_saga--$BASELINE_VERSION.sql is byte-identical to $BASELINE_TAG"
    else
        fail "shipped sql_saga--$BASELINE_VERSION.sql differs from $BASELINE_TAG (released scripts are immutable)"
    fi
else
    fail "candidate does not ship frozen sql_saga--$BASELINE_VERSION.sql"
fi
# executable_migration_sql <file>: the update script's migration statements, with comments, string
# literals and routine bodies (CREATE FUNCTION/PROCEDURE dollar-quoted text) removed. DO blocks stay:
# they run during the update. Used by the static safety scans (CASCADE etc.).
executable_migration_sql() {
    perl -0777 -ne '
        my $s = $_; my $o = ""; my $stmt = "";
        while (length $s) {
            if ($s =~ s/\A--[^\n]*//) { next }
            if ($s =~ s/\A\/\*.*?\*\///s) { next }
            if ($s =~ s/\A\x27(?:[^\x27]|\x27\x27)*\x27//s) { $o .= "\x27\x27"; next }
            if ($s =~ s/\A(\$[A-Za-z_0-9]*\$)(.*?)\1//s) {
                my ($tag, $body) = ($1, $2);
                if ($stmt =~ /\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:FUNCTION|PROCEDURE)\b/i) { $o .= "$tag$tag" }
                else { $o .= "$tag$body$tag" }
                next;
            }
            $s =~ s/\A(.)//s; my $c = $1; $o .= $c; $stmt .= $c; $stmt = "" if $c eq ";";
        }
        print $o;' "$1"
}
# Chain (doc/design/update-chain.md): PostgreSQL runs every released step from the baseline, in one transaction.
# Every step: no transaction control, no cascading DROP/TRUNCATE into user objects.
for step in $(ls "$EXT"/sql_saga--*--*.sql); do
    body=$(executable_migration_sql "$step") || die "scanning $step"
    if printf '%s\n' "$body" | grep -qiE '^[[:space:]]*(BEGIN|COMMIT)[[:space:]]*;'; then fail "$(basename "$step") contains BEGIN/COMMIT"; fi
    assert_no_cascading_ddl "$body"
done
EXPECTED_PATH=$(chain_path "$BASELINE_VERSION" "$NEW_VERSION")
ACTUAL_PATH=$(q postgres "SET extension_control_path = '$EXT_ROOT:\$system'; SELECT path FROM pg_extension_update_paths('sql_saga') WHERE source = '$BASELINE_VERSION' AND target = '$NEW_VERSION';")
check "PostgreSQL chooses the approved $BASELINE_VERSION to $NEW_VERSION update path" "$EXPECTED_PATH" "$ACTUAL_PATH"
if [ -f "$PREFLIGHT" ]; then ok "preflight script present ($PREFLIGHT)"; else fail "preflight script missing ($PREFLIGHT)"; fi

# Construct a baseline-specific non-release artifact. It installs normally but deliberately lacks a
# release-shape sentinel, so preflight must reject it. Setup failure is fatal rather than a skipped test.
cp "$BASELINE_BUILD/sql_saga--$BASELINE_VERSION.sql" "$FOREIGN_EXT/sql_saga--$BASELINE_VERSION.sql" || die "copy foreign baseline SQL"
cp "$BASELINE_BUILD/sql_saga.control" "$FOREIGN_EXT/" || die "copy foreign baseline control"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    printf '\nDROP TABLE sql_saga.temporal_merge_cache CASCADE;\n' >>"$FOREIGN_EXT/sql_saga--$BASELINE_VERSION.sql"
else
    printf '\nDROP TABLE sql_saga.installation CASCADE;\n' >>"$FOREIGN_EXT/sql_saga--$BASELINE_VERSION.sql"
fi
FOREIGN_SQL="$FOREIGN_EXT/sql_saga--$BASELINE_VERSION.sql"
[ -s "$FOREIGN_SQL" ] || die "building non-release $BASELINE_VERSION artifact"

# ---------------------------------------------------------------------------------------------
section "roles and fixtures"
# Helpers used by several baseline-specific sections below (defined unconditionally).
v13_db() {  # v13_db <db> <setup sql>: a baseline database with btree_gist + sql_saga <baseline>
    local out
    new_db "$1" "$EXT_ROOT" "$OLD_LIB"
    out=$(printf "SET client_min_messages = warning;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n%s\n" "$BASELINE_VERSION" "$2" | sql "$1")
    printf '%s\n' "$out" | grep -q '^ERROR' && die "fixture $1: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    return 0
}
v13_restart() {
    if [ -n "$CANDIDATE_LIB_DIR" ]; then
        psql -X -q -v ON_ERROR_STOP=1 -d postgres -c "ALTER DATABASE $1 SET dynamic_library_path = '$CANDIDATE_LIB_DIR:\$libdir'" >>"$LOG" 2>&1 || die "candidate dynamic_library_path on $1"
    else
        psql -X -q -v ON_ERROR_STOP=1 -d postgres -c "ALTER DATABASE $1 RESET dynamic_library_path" >>"$LOG" 2>&1 || die "reset dynamic_library_path on $1"
    fi
}
v13_probe() { if q "$1" "BEGIN; SET CONSTRAINTS ALL IMMEDIATE; $2; SET CONSTRAINTS ALL IMMEDIATE; ROLLBACK" | grep -q '^ERROR'; then echo refused; else echo accepted; fi; }
# ---------------------------------------------------------------------------------------------
new_role "${PREFIX}_owner"
new_role "${PREFIX}_r1"
new_role "${PREFIX}_regular"
new_role "${PREFIX}_admin" "IN ROLE \"${PREFIX}_regular\""
new_role "${PREFIX}_none"
new_role "${PREFIX}_blind"

OLD=${PREFIX}_old
new_db "$OLD" "$EXT_ROOT" "$OLD_LIB"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    { fixture_core "$BASELINE_VERSION"; fixture_old_only; } | sql "$OLD" >"$WORK/old.fixture.log"
else
    fixture_core "$BASELINE_VERSION" | sql "$OLD" >"$WORK/old.fixture.log"
fi
grep -q '^ERROR' "$WORK/old.fixture.log" && die "$BASELINE_VERSION fixture failed: $(grep -m1 '^ERROR' "$WORK/old.fixture.log") (see $WORK/old.fixture.log)"
check "fixture database runs extension version $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$OLD" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "fixture database installed the $BASELINE_TAG script (not the server's)" "$EXT_ROOT:\$system" "$(q "$OLD" "SHOW extension_control_path")"
# The 1.0 C library maps history positionally: a history-only column makes it refuse the write.
# The 1.1 library maps by name. This tells which library the fixture sessions loaded.
# Probed in a sibling database with the same settings (separate committed transactions: the writer
# skips rows inserted in the same transaction), so the fixture database stays untouched.
writer_probe() {  # writer_probe <libdir or empty>
    local p=${PREFIX}_libprobe r
    new_db "$p" "$EXT_ROOT" "$1"
    r=$(sql "$p" <<SQL | grep -m1 -E 'ERROR|by-name'
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE lib_probe (id int PRIMARY KEY, x text);
SELECT sql_saga.add_system_versioning('lib_probe');
INSERT INTO lib_probe VALUES (1, 'a');
ALTER TABLE lib_probe_history ADD COLUMN extra int;
UPDATE lib_probe SET x = 'b';
SELECT 'by-name writer';
SQL
)
    dropdb --if-exists "$p" >>"$LOG" 2>&1
    echo "$r"
}
if [ "$BASELINE_VERSION" = 1.0 ]; then
    if [ -n "$OLD_LIB" ]; then
        check "fixture sessions run the $BASELINE_TAG C library (positional writer)" "ERROR:  could not convert row type" "$(writer_probe "$OLD_LIB")"
    fi
    # Prove this is a genuine 1.0 install before anything is upgraded.
    check "1.0 baseline: shared cache holds rows" "t" "$(q "$OLD" "SELECT count(*) > 0 FROM sql_saga.temporal_merge_cache")"
    check "1.0 baseline: 8 cache routines and the cache event trigger exist" "8|1" \
        "$(q "$OLD" "SELECT (SELECT count(*) FROM pg_proc WHERE pronamespace = 'sql_saga'::regnamespace AND proname ~ '^temporal_merge_(cache|source_columns_hash|invalidate_cache)') || '|' || (SELECT count(*) FROM pg_event_trigger WHERE evtname = 'sql_saga_cache_invalidation')")"
    check "1.0 baseline: no installation token, no gated views" "true|0" \
        "$(q "$OLD" "SELECT (to_regclass('sql_saga.installation') IS NULL) || '|' || (SELECT count(*) FROM pg_class WHERE relname LIKE '%\_gated')")"
    check "1.0 baseline: base grants mirrored onto with-history, FPO view and as-of function" "true|true|true" \
        "$(q "$OLD" "SELECT (SELECT relacl::text LIKE '%${PREFIX}_r1=%' FROM pg_class WHERE oid = 'sv_with_history'::regclass)::text
                     || '|' || (SELECT relacl::text LIKE '%${PREFIX}_r1=%' FROM pg_class WHERE oid = 'fp__for_portion_of_valid'::regclass)
                     || '|' || (SELECT proacl::text LIKE '%${PREFIX}_r1=%' FROM pg_proc WHERE oid = 'sv__as_of(timestamptz)'::regprocedure)")"
    check "1.0 baseline: owner-rights with-history leaks other tenants' history to r1" "1,1,2,2" "$(ids_as "$OLD" ${PREFIX}_r1 rdoc_with_history)"
else
    if [ -n "$OLD_LIB" ]; then
        check "fixture sessions run the $BASELINE_TAG C library (by-name writer)" "by-name writer" "$(writer_probe "$OLD_LIB")"
    fi
    check "1.1 baseline: installation token and gated views exist" "false|6" \
        "$(q "$OLD" "SELECT (to_regclass('sql_saga.installation') IS NULL) || '|' || (SELECT count(*) FROM pg_class WHERE relname LIKE '%\_gated')")"
    check "1.1 baseline: shared cache is absent" "t" "$(q "$OLD" "SELECT to_regclass('sql_saga.temporal_merge_cache') IS NULL")"
fi
# The "restart": every later session loads the new binaries.
v13_restart "$OLD"
if [ -n "$OLD_LIB" ]; then
    check "after the restart the installed candidate C library serves the $BASELINE_VERSION SQL" "by-name writer" "$(writer_probe "")"
fi
if [ "$BASELINE_VERSION" = 1.0 ] && [ "$NEW_VERSION" != 1.2 ]; then
    # The core fixture is hardened (default privileges revoke PUBLIC EXECUTE), so released 1.0 created the 8
    # routines owner-only and the 1.3 update refuses (fail closed, no guess). The owner then applies the
    # canonical ACL explicitly, before the update, and every later section (clones included) runs on that.
    section "hardened 1.0 routine ACL: the update refuses, the owner grants the canonical ACL explicitly" "expected RED"
    # The refusal is probed on a clone, so a missing guard (RED) cannot move the core fixture itself to 1.3.
    ACL10_PROBE=${PREFIX}_acl10_core_probe
    createdb -T "$OLD" "$ACL10_PROBE" >>"$LOG" 2>&1 || die "createdb $ACL10_PROBE from $OLD"
    CREATED_DBS+=("$ACL10_PROBE")
    v13_restart "$ACL10_PROBE"
    psql -X -q -d postgres -c "ALTER DATABASE $ACL10_PROBE SET extension_control_path = '$EXT_ROOT:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $ACL10_PROBE"
    acl10_refusal "$ACL10_PROBE" "hardened 1.0 core fixture" "sql_saga.for_portion_of_trigger()"
    # The documented recovery, in ONE owner transaction on the refused clone. First with an injected late error:
    # everything rolls back (version, health_checks mode, routine ACLs). Then for real: 1.3 and integrity.
    acl10_probe_state="SELECT (SELECT extversion FROM pg_extension WHERE extname = 'sql_saga') || '|' || (SELECT evtenabled::text FROM pg_event_trigger WHERE evtname = 'sql_saga_health_checks') || '|' || (SELECT md5(string_agg(coalesce(p.proacl::text, ''), ',' ORDER BY p.oid)) FROM pg_proc AS p WHERE p.pronamespace = 'sql_saga'::regnamespace)"
    acl10_probe_before=$(q "$ACL10_PROBE" "$acl10_probe_state")
    check "hardened 1.0 core fixture: a late error rolls the one-transaction recovery back" "ERROR:  division by zero" \
        "$(health10_route "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION';
SELECT 1/0;" | sql "$ACL10_PROBE" | grep -m1 '^ERROR')"
    check "hardened 1.0 core fixture: the rollback restores version, health_checks mode and routine ACLs" "$acl10_probe_before" \
        "$(q "$ACL10_PROBE" "$acl10_probe_state")"
    check "hardened 1.0 core fixture: the one-transaction recovery (health_checks off, canonical GRANT, exact mode back, UPDATE) succeeds" "" \
        "$(health10_route "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION';" | sql "$ACL10_PROBE" | grep -m1 '^ERROR')"
    check "hardened 1.0 core fixture: the recovered clone is at $NEW_VERSION and passes check_integrity" "$NEW_VERSION|" \
        "$(v13_version "$ACL10_PROBE")|$(q "$ACL10_PROBE" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
    # Fixture precondition (not the recovery proof, which is the clone above): the core fixture itself gets the
    # canonical ACL committed now, through the same route without the UPDATE, so its clones and the main update
    # section below start from the state the recovery produces.
    check "hardened 1.0 core fixture (precondition): canonical ACL committed through the health_checks route" "" \
        "$(health10_route "" | sql "$OLD" | grep -m1 '^ERROR')"
    check "hardened 1.0 core fixture: sql_saga_health_checks is back in its prior mode" "O" \
        "$(q "$OLD" "SELECT evtenabled FROM pg_event_trigger WHERE evtname = 'sql_saga_health_checks'")"
fi
OLD_DIGEST=$(acl_digest "$OLD")
acl_entries "$OLD" >"$WORK/acl_entries.before"
# The 1.4 default-ACL repair grants these existing entry points only when their pre-update ACL is the applicable
# default. Capture that exact set before the update so a site REVOKE is never mistaken for a new PUBLIC grant.
if ! version_lt "$NEW_VERSION" 1.4 && version_lt "$BASELINE_VERSION" 1.4; then
    printf '%s\n' "SELECT format('fn %s|PUBLIC|EXECUTE', p.oid::regprocedure) FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid=p.pronamespace WHERE n.nspname='sql_saga' AND p.oid IN (to_regprocedure('sql_saga.drop_protection()'), to_regprocedure('sql_saga.health_checks()'), to_regprocedure('sql_saga.rename_following()'), to_regprocedure('sql_saga.sync_history_policies(regclass)')) AND (p.proacl IS NULL OR p.proacl=acldefault('f',p.proowner) OR EXISTS (SELECT 1 FROM pg_default_acl AS d WHERE d.defaclrole=p.proowner AND d.defaclnamespace IN (0,n.oid) AND d.defaclobjtype='f' AND d.defaclacl=p.proacl)) ORDER BY 1;" \
        | sql "$OLD" >"$WORK/default_event_entries.before"
else
    : >"$WORK/default_event_entries.before"
fi
# Catalogued regular-FK helpers of the baseline, as acl_entries prints them (oid::regprocedure text).
# One row per helper through sql (q keeps only the first line).
printf '%s\n' "SELECT DISTINCT to_regprocedure(fk.fk_helper_function)::text FROM sql_saga.foreign_keys AS fk WHERE fk.type = 'regular_to_temporal' AND to_regprocedure(fk.fk_helper_function) IS NOT NULL ORDER BY 1;" | sql "$OLD" >"$WORK/fk_helpers.before"
grep -q '^ERROR' "$WORK/fk_helpers.before" && die "capturing baseline regular-FK helpers: $(grep -m1 '^ERROR' "$WORK/fk_helpers.before")"

# Anchor generated query functions to the released 1.1 state. The direct v1.1 path captures the
# pristine fixture. The v1.0 path uses a sibling clone upgraded only through immutable 1.0--1.1.
# The v1.2 path anchors to its own pristine released state (a later release cannot step back to 1.1).
if [ "$BASELINE_VERSION" != 1.0 ]; then
    QUERY_ANCHOR="$OLD"
else
    QUERY_ANCHOR=${PREFIX}_query_anchor_11
    createdb -T "$OLD" "$QUERY_ANCHOR" >>"$LOG" 2>&1 || die "createdb $QUERY_ANCHOR from $OLD"
    CREATED_DBS+=("$QUERY_ANCHOR")
    psql -X -q -d postgres -c "ALTER DATABASE $QUERY_ANCHOR SET extension_control_path = '$EXT_ROOT:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $QUERY_ANCHOR"
    [ -n "$V11_LIB" ] || die "released v1.1 libraries were not built for the query-function anchor"
    psql -X -q -d postgres -c "ALTER DATABASE $QUERY_ANCHOR SET dynamic_library_path = '$V11_LIB:\$libdir'" >>"$LOG" 2>&1 || die "v1.1 dynamic_library_path on $QUERY_ANCHOR"
    out=$(q "$QUERY_ANCHOR" "ALTER EXTENSION sql_saga UPDATE TO '1.1'")
    printf '%s\n' "$out" | grep -q '^ERROR' && die "creating released 1.1 query-function anchor: $out"
    v13_restart "$QUERY_ANCHOR"

    HOP_REFUSAL=${PREFIX}_explicit_11_with_12
    createdb -T "$OLD" "$HOP_REFUSAL" >>"$LOG" 2>&1 || die "createdb $HOP_REFUSAL from $OLD"
    CREATED_DBS+=("$HOP_REFUSAL")
    v13_restart "$HOP_REFUSAL"
    psql -X -q -d postgres -c "ALTER DATABASE $HOP_REFUSAL SET extension_control_path = '$EXT_ROOT:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $HOP_REFUSAL"
    # A step accepts a newer library, so an update may stop at an intermediate release; a plain update resumes there.
    out=$(q "$HOP_REFUSAL" "ALTER EXTENSION sql_saga UPDATE TO '1.1'")
    check "explicit 1.0 to 1.1 step with the $NEW_VERSION libraries succeeds" "" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    check "explicit intermediate step stops at 1.1" "1.1" \
        "$(q "$HOP_REFUSAL" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    out=$(q "$HOP_REFUSAL" "ALTER EXTENSION sql_saga UPDATE")
    check "a plain update resumes from the intermediate stop" "" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    check "the resumed update reaches $NEW_VERSION" "$NEW_VERSION" \
        "$(q "$HOP_REFUSAL" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    assert_integrity "$HOP_REFUSAL"
fi
query_function_snapshot "$QUERY_ANCHOR" >"$WORK/query_functions.before"
if grep -q '^ERROR' "$WORK/query_functions.before"; then
    die "capturing released 1.1 query functions: $(grep -m1 '^ERROR' "$WORK/query_functions.before")"
fi
EXPECTED_QUERY_LINES=$(q "$QUERY_ANCHOR" "SELECT count(*) * 8 FROM sql_saga.system_versioning")
check "released 1.1 query snapshot covers four functions and plans for every family" "$EXPECTED_QUERY_LINES" "$(wc -l <"$WORK/query_functions.before" | tr -d ' ')"

# Clone the genuine 1.0 fixture, then replace its generated helper with a body that matched the old
# permissive validator. Exact validation must reject it before any update mutation.
TAMPER=${PREFIX}_tampered_helper
createdb -T "$OLD" "$TAMPER" >>"$LOG" 2>&1 || die "createdb $TAMPER from $OLD"
CREATED_DBS+=("$TAMPER")
v13_restart "$TAMPER"
psql -X -q -d postgres -c "ALTER DATABASE $TAMPER SET extension_control_path = '$EXT_ROOT:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $TAMPER"
q "$TAMPER" "CREATE OR REPLACE FUNCTION public.par_id_exists(integer) RETURNS boolean LANGUAGE sql STABLE STRICT AS 'SELECT EXISTS (SELECT 1 FROM public.par AS uk WHERE uk.id = \$1) OR true;'" >/dev/null

# A released 1.1 database must not carry the old 1.0 helper shape. Recreate that exact body and
# properties on a clone while preserving the helper signature and owner. The 1.1--1.2 update must
# require the canonical released-1.1 SECURITY DEFINER helper instead of accepting this downgrade.
DOWNLEVEL=""
if [ "$BASELINE_VERSION" = 1.1 ]; then
    DOWNLEVEL=${PREFIX}_downlevel_helper
    createdb -T "$OLD" "$DOWNLEVEL" >>"$LOG" 2>&1 || die "createdb $DOWNLEVEL from $OLD"
    CREATED_DBS+=("$DOWNLEVEL")
    v13_restart "$DOWNLEVEL"
    psql -X -q -d postgres -c "ALTER DATABASE $DOWNLEVEL SET extension_control_path = '$EXT_ROOT:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $DOWNLEVEL"
    out=$(sql "$DOWNLEVEL" <<'SQL'
CREATE OR REPLACE FUNCTION public.par_id_exists(integer) RETURNS boolean
LANGUAGE sql STABLE STRICT
AS $v1_body$
                SELECT EXISTS (SELECT 1 FROM public.par AS uk WHERE uk.id = $1);
            $v1_body$;
ALTER FUNCTION public.par_id_exists(integer) SECURITY INVOKER;
ALTER FUNCTION public.par_id_exists(integer) RESET ALL;
SELECT (prosrc = $expected_v1_body$
                SELECT EXISTS (SELECT 1 FROM public.par AS uk WHERE uk.id = $1);
            $expected_v1_body$)::text || '|' || prosecdef || '|' || coalesce(array_to_string(proconfig, ','), 'NULL')
FROM pg_proc WHERE oid = 'public.par_id_exists(integer)'::regprocedure;
SQL
)
    check "damaged 1.1 fixture has the exact released-v1.0 helper body and properties" \
        "true|false|NULL" "$out"
fi

# ---------------------------------------------------------------------------------------------
section "preflight"
# ---------------------------------------------------------------------------------------------
HP=${PREFIX}_histpol
new_db "$HP" "$EXT_ROOT"
fixture_histpol | sql "$HP" >"$WORK/histpol.fixture.log"
grep -q '^ERROR' "$WORK/histpol.fixture.log" && die "history-policy fixture failed: $(grep -m1 '^ERROR' "$WORK/histpol.fixture.log")"
FOREIGN=${PREFIX}_foreign
new_db "$FOREIGN" "$FOREIGN_ROOT"
printf "SET client_min_messages = warning;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n" "$BASELINE_VERSION" | sql "$FOREIGN" >"$WORK/foreign.fixture.log"
grep -q '^ERROR' "$WORK/foreign.fixture.log" && die "foreign $BASELINE_VERSION fixture failed: $(grep -m1 '^ERROR' "$WORK/foreign.fixture.log")"
if [ -f "$PREFLIGHT" ]; then
    before="$(ext_snapshot "$OLD" | md5)$(acl_digest "$OLD")"
    if out=$(run_preflight "$OLD"); then ok "preflight passes on the $BASELINE_VERSION fixture database"; else fail "preflight refuses the $BASELINE_VERSION fixture database: $(printf '%s\n' "$out" | grep -m1 ERROR)"; fi
    printf '%s\n' "$out" >"$WORK/preflight.old.out"
    if [ "$BASELINE_VERSION" = 1.0 ]; then
        if printf '%s\n' "$out" | grep -q "${PREFIX}_none"; then ok "preflight reports the derived grants that normalization removes"
        else fail "preflight does not report the direct derived grants to ${PREFIX}_none"; fi
    elif printf '%s\n' "$out" | grep -q 'derived grant'; then
        fail "preflight reports unexpected derived grants on the pristine v1.1 fixture"
    else
        ok "preflight accepts pristine v1.1 without derived-grant warnings"
    fi
    check "preflight is read-only" "$before" "$(ext_snapshot "$OLD" | md5)$(acl_digest "$OLD")"
    if out=$(run_preflight "$HP"); then fail "preflight passes despite a user policy on hp_history"
    elif printf '%s\n' "$out" | grep -q user_history_policy; then ok "preflight stops on the user policy on hp_history and names it"
    else fail "preflight stops on hp, but does not name user_history_policy"; fi
    if out=$(run_preflight "$FOREIGN"); then fail "preflight accepts a non-release $BASELINE_VERSION artifact"
    else ok "preflight refuses a non-release $BASELINE_VERSION artifact"; fi
else
    fail "preflight not run: script missing"
fi

# ---------------------------------------------------------------------------------------------
section "atomic failure (history user policy)" "not meaningful (dependent)"
# ---------------------------------------------------------------------------------------------
hp_before="$(ext_snapshot "$HP" | md5)$(dump_schema "$HP" | md5)"
out=$(q "$HP" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
case "$out" in
    *user_history_policy*) ok "update refuses the user policy on hp_history and names it" ;;
    ERROR*) fail "update fails, but not because of the user policy: $out" ;;
    *) fail "update succeeded despite a user policy on hp_history" ;;
esac
check "failed update leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$HP" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "failed update leaves catalog and family untouched" "$hp_before" "$(ext_snapshot "$HP" | md5)$(dump_schema "$HP" | md5)"
q "$HP" "DROP POLICY user_history_policy ON hp_history" >/dev/null
out=$(q "$HP" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
check "update succeeds once the user policy is removed" "$NEW_VERSION" "$(q "$HP" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"

# ---------------------------------------------------------------------------------------------
if version_lt "$BASELINE_VERSION" 1.3; then  # a regular-FK helper exists only up to 1.2; not reachable from 1.3
section "atomic failure (tampered regular-FK helper)" "not meaningful (dependent)"
# ---------------------------------------------------------------------------------------------
tamper_before="$(ext_snapshot "$TAMPER" | md5)$(dump_schema "$TAMPER" | md5)"
out=$(q "$TAMPER" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
case "$out" in
    *par_id_exists*exact*helper*) [ "$BASELINE_VERSION" != 1.2 ] && ok "update rejects the regex-matching helper body and names the function" || fail "1.2 update refused with the frozen exact-helper text instead of the conversion refusal: $out" ;;
    *"cannot convert the referencing side of foreign key rchild_par_id_fkey to a constraint trigger: CHECK constraint rchild_par_id_check on table public.rchild or its function public.par_id_exists(integer) is not the one sql_saga created"*)
        # Baseline-specific path: 1.2--1.3 runs no frozen helper validator; the Design B conversion refuses instead.
        if [ "$BASELINE_VERSION" = 1.2 ]; then ok "1.2 update refuses the tampered helper in the conversion, naming FK, CHECK and helper"
        else fail "update rejects the tampered helper, but without the actionable exact-helper error: $out"; fi ;;
    ERROR*) fail "update rejects the tampered helper, but without the actionable exact-helper error: $out" ;;
    *) fail "update succeeded despite the tampered regular-FK helper body" ;;
esac
if [ "$BASELINE_VERSION" = 1.2 ]; then
    out=$(printf "\\set VERBOSITY verbose\nALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$TAMPER" 2>&1)
    check "1.2 tampered helper: SQLSTATE 55000" "ERROR:  55000:" "$(printf '%s\n' "$out" | grep -m1 '^ERROR' | cut -c1-14)"
    check "1.2 tampered helper: the HINT gives the repair (restore, or drop on the current version, update, add again)" \
        "HINT:  Restore them as sql_saga created them, or drop the foreign key on the current version (SELECT sql_saga.drop_foreign_key_by_name('public.rchild', 'rchild_par_id_fkey')), run ALTER EXTENSION sql_saga UPDATE, then add it again." \
        "$(printf '%s\n' "$out" | grep -m1 '^HINT')"
fi
check "tampered-helper failure leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$TAMPER" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "tampered-helper failure is atomic" "$tamper_before" "$(ext_snapshot "$TAMPER" | md5)$(dump_schema "$TAMPER" | md5)"
check "tampered helper body remains untouched after refusal" "t" "$(q "$TAMPER" "SELECT prosrc LIKE '%OR true%' FROM pg_proc WHERE oid='public.par_id_exists(integer)'::regprocedure")"

if [ "$BASELINE_VERSION" = 1.1 ]; then
    section "atomic failure (released-v1.0 helper shape on v1.1)" "expected RED"
    downlevel_before="$(ext_snapshot "$DOWNLEVEL" | md5)$(dump_schema "$DOWNLEVEL" | md5)"
    out=$(q "$DOWNLEVEL" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
    case "$out" in
        *par_id_exists*canonical*1.1*helper*) ok "v1.1 update rejects the exact released-v1.0 helper shape with the canonical-1.1 message" ;;
        ERROR*) fail "v1.1 update rejects the released-v1.0 helper shape, but without the canonical-1.1 message: $out" ;;
        *) fail "v1.1 update accepted the exact released-v1.0 helper shape" ;;
    esac
    check "downlevel-helper refusal leaves extversion 1.1" "1.1" \
        "$(q "$DOWNLEVEL" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    check "downlevel-helper refusal is atomic" "$downlevel_before" \
        "$(ext_snapshot "$DOWNLEVEL" | md5)$(dump_schema "$DOWNLEVEL" | md5)"
fi

fi
# ---------------------------------------------------------------------------------------------
section "atomic failure (damaged family, complete final integrity gate)" "expected RED"
# ---------------------------------------------------------------------------------------------
# Design 6.2 item 7: the update ends with the complete check_integrity() gate, after every definition
# and privilege change, inside the update transaction. Each case clones the fixture, applies one
# damage that the legacy (pre-1.2) drop-protection checks accept, and requires that the update fails
# with exactly the message check_integrity() gives for it, leaves extversion and every prior object
# untouched, and then succeeds once the damage is repaired the way that message says.
# 1.0 path: query functions, history RLS and policy copies are rebuilt by the frozen 1.0--1.1 hop
# (1.0 has no copies), so that damage is reconciled, not refused. Era synchronization objects are
# carried over as they are on both paths.
# Contents of every sql_saga configuration/catalog table that is an extension member, whatever the
# baseline has (1.0: temporal_merge_cache, no installation; 1.1: installation). Rows are rendered as
# jsonb, sorted; reg* columns render by name. Nothing is masked, the installation token included: the
# fingerprint compares one database before and after a refused update, which must not change it.
catalog_rows_sql() {
    cat <<'SQL'
DO $catalog_rows$
DECLARE
    r record;
    line text;
BEGIN
    CREATE TEMP TABLE pg_temp.catalog_rows (line text) ON COMMIT PRESERVE ROWS;
    FOR r IN
        SELECT c.oid::regclass AS rel, c.relname
        FROM pg_class AS c
        JOIN pg_depend AS d ON (d.classid, d.objid, d.deptype) = ('pg_class'::regclass, c.oid, 'e')
        JOIN pg_extension AS x ON x.oid = d.refobjid AND x.extname = 'sql_saga'
        WHERE c.relnamespace = 'sql_saga'::regnamespace AND c.relkind IN ('r', 'p')
        ORDER BY c.relname COLLATE "C"
    LOOP
        EXECUTE format($q$
            INSERT INTO pg_temp.catalog_rows (line)
            SELECT %L || '|' || to_jsonb(t)::text
            FROM %s AS t
            UNION ALL SELECT %L || '|rows=' || count(*) FROM %s
        $q$, r.relname, r.rel, r.relname, r.rel);
    END LOOP;
END;
$catalog_rows$;
SELECT line FROM pg_temp.catalog_rows ORDER BY line COLLATE "C";
SQL
}
# fingerprint_part <label> <cmd...>: run a capture, print its md5. Any nonzero status, stderr output,
# ERROR line or empty stream is a capture failure: print a token that never equals a hash, return 1.
fingerprint_part() {
    local label=$1 out err status
    shift
    err=$(mktemp "$WORK/fp.XXXXXX")
    # In this subshell only, sql() keeps psql's own exit status and stderr instead of folding errors
    # into stdout, so ext_snapshot/query_function_snapshot failures are visible as failures.
    out=$(sql() { local db=$1; shift; psql -X -At -q -v ON_ERROR_STOP=1 -d "$db" "$@"; }
          "$@" 2>"$err"; echo "status=$?")
    status=${out##*status=}
    out=${out%status=*}
    if [ "$status" != 0 ] || [ -s "$err" ] || [ -z "$out" ] || printf '%s\n' "$out" | grep -q -E '^(ERROR|FATAL)'; then
        echo "CAPTURE-FAILED:$label:$status:$(head -c 200 "$err")$(printf '%s\n' "$out" | grep -m1 -E '^(ERROR|FATAL)')"
        rm -f "$err"
        return 1
    fi
    rm -f "$err"
    printf '%s' "$out" | md5
}
raw_dump_schema() { pg_dump -s -d "$1" | grep -v -E '^-- Dumped (from|by)|^\\(un)?restrict '; return "${PIPESTATUS[0]}"; }
raw_catalog_rows() { catalog_rows_sql | psql -X -At -q -v ON_ERROR_STOP=1 -d "$1"; }
damage_state() {  # damage_state <db>: extension objects + user dump + query functions + catalog rows
    local parts="" p rc=0
    p=$(fingerprint_part ext ext_snapshot "$1") || rc=1; parts="$p"
    p=$(fingerprint_part dump raw_dump_schema "$1") || rc=1; parts="$parts|$p"
    p=$(fingerprint_part query_functions query_function_snapshot "$1") || rc=1; parts="$parts|$p"
    p=$(fingerprint_part catalog_rows raw_catalog_rows "$1") || rc=1; parts="$parts|$p"
    echo "$parts"
    return $rc
}
damage_case() {  # damage_case <label> <damage sql> <exact checker message> <repair sql>
    local label=$1 damage=$2 want=$3 repair=$4 db=${PREFIX}_damage_$1 out before
    createdb -T "$OLD" "$db" >>"$LOG" 2>&1 || die "createdb $db from $OLD"
    CREATED_DBS+=("$db")
    v13_restart "$db"
    psql -X -q -d postgres -c "ALTER DATABASE $db SET extension_control_path = '$EXT_ROOT:\$system'" >>"$LOG" 2>&1 || die "extension_control_path on $db"
    out=$(printf '%s\n' "$damage" | sql "$db")
    printf '%s\n' "$out" | grep -q '^ERROR' && die "damage fixture $label: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    before=$(damage_state "$db") || die "damage fixture $label: prior-state capture failed: $before"
    out=$(q "$db" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
    check "$label: update refused with check_integrity's exact message" "ERROR:  $want" "$out"
    check "$label: refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$db" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    check "$label: refusal leaves extension objects, user schema, query functions and catalog rows unchanged" "$before" "$(damage_state "$db")"
    out=$(printf 'SET client_min_messages = warning;\n%s\n' "$repair" | sql "$db")
    check "$label: the repair the message names succeeds on $BASELINE_VERSION" "" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    out=$(q "$db" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
    check "$label: update succeeds after the repair" "" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    check "$label: repaired installation reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$db" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    assert_integrity "$db"
}
# Era with synchronized columns and no dependents, so drop_era/add_era is the plain repair.
DMG_ERA="SET client_min_messages = warning;
CREATE TABLE dmg (id int, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('dmg', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');"
damage_case sync_trigger \
    "$DMG_ERA
SET session_replication_role = replica;
SELECT format('DROP TRIGGER %I ON dmg', sync_temporal_trg_name) FROM sql_saga.era WHERE table_name = 'dmg' \\gexec
RESET session_replication_role;" \
    'sql_saga: integrity violation for era "valid" on table "public.dmg": named check or synchronization object is noncanonical; repair with drop_era and add_era' \
    "SELECT sql_saga.drop_era('dmg', 'valid');
SELECT sql_saga.add_era('dmg', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');"
if [ "$BASELINE_VERSION" != 1.0 ]; then
    damage_case volatile_as_of \
        "ALTER FUNCTION sv__as_of(timestamptz) VOLATILE;" \
        'sql_saga: integrity violation for system-versioned table "public.sv": generated query function role "as_of" definition is noncanonical; repair with rebuild_system_versioning_views' \
        "SELECT sql_saga.rebuild_system_versioning_views('sv');"
    damage_case missing_policy_copy \
        "SET session_replication_role = replica;
SELECT format('DROP POLICY %I ON rdoc_history', 'sql_saga_' || left(md5('tenant_a' || token), 16)) FROM sql_saga.installation \\gexec
RESET session_replication_role;" \
        'sql_saga: integrity violation for system-versioned table "public.rdoc": managed history policy set is inconsistent; repair with sync_history_policies' \
        "SELECT sql_saga.sync_history_policies('rdoc');"
fi

# ---------------------------------------------------------------------------------------------
section "custom privileges on add_system_versioning" "expected RED"
# ---------------------------------------------------------------------------------------------
# 1.2 adds a trailing parameter to add_system_versioning, so the update replaces the routine. Privileges
# changed on the 1.1 routine cannot be carried into an extension script without becoming extension
# initial privileges, which pg_dump omits. The update refuses instead, before any change, and its hint
# gives the exact statements: reset, update, re-apply on the new signature (as user ACL deltas).
ASV7="sql_saga.add_system_versioning(regclass, name, name, name, name, name, name)"
ASV8="sql_saga.add_system_versioning(regclass, name, name, name, name, name, name, boolean)"
ASV7_DUMP="sql_saga.add_system_versioning(table_oid regclass, history_table_name name, view_name name, function_as_of_name name, function_between_name name, function_between_symmetric_name name, function_from_to_name name)"
ASV8_DUMP="sql_saga.add_system_versioning(table_oid regclass, history_table_name name, view_name name, function_as_of_name name, function_between_name name, function_between_symmetric_name name, function_from_to_name name, history_table_must_exist boolean)"
ASV_OWNER=$(psql -X -At -d postgres -c 'SELECT current_user::regrole::text' 2>>"$LOG")
asv_acl() {  # asv_acl <db> <regprocedure>: effective EXECUTE grantees, sorted, grantor ignored
    q "$1" "SELECT coalesce(string_agg(g, ',' ORDER BY g COLLATE \"C\"), '') FROM (SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END || CASE WHEN a.is_grantable THEN '*' ELSE '' END AS g FROM pg_proc AS p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) AS a WHERE p.oid = '$2'::regprocedure AND a.privilege_type = 'EXECUTE') AS e"
}
asv_case() {  # asv_case <label> <setup sql> <expected error> <expected hint> <expected acl after> <expected dump lines> <refusals>
    local label=$1 setup=$2 want_err=$3 want_hint=$4 want_acl=$5 want_dump=$6 want_refusals=$7 db=${PREFIX}_acl_$1 out before err hint
    new_db "$db" "$EXT_ROOT"
    out=$(printf "SET client_min_messages = warning;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n%s\n" "$BASELINE_VERSION" "$setup" | sql "$db")
    printf '%s\n' "$out" | grep -q '^ERROR' && die "acl fixture $label: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    before="$(ext_snapshot "$db" | md5)$(dump_schema "$db" | md5)"
    out=$(printf "\\\\set VERBOSITY default\nALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$db" 2>&1 | sed -e 's/^psql:[^ ]*:[0-9]*: //')
    err=$(printf '%s\n' "$out" | grep -m1 '^ERROR:' | sed 's/^ERROR:  *//')
    hint=$(printf '%s\n' "$out" | grep -m1 '^HINT:' | sed 's/^HINT:  *//')
    check "$label: update refused with the exact error" "$want_err" "$err"
    check "$label: hint gives the exact way out" "$want_hint" "$hint"
    check "$label: refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$db" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    check "$label: refusal is atomic" "$before" "$(ext_snapshot "$db" | md5)$(dump_schema "$db" | md5)"
    # Follow the hints the update actually returns, literally. Each replaced routine has its own check (1.2:
    # add_system_versioning, 1.9: add_era, 1.14: add_unique_key and its guard generator), so a site whose default privileges changed is refused once per routine:
    # run each hint's statements before ALTER EXTENSION, retry, and once the update succeeds run the statements after.
    local pre post posts='' refusals=1 next_hint=$hint
    while :; do
        pre=$(printf '%s\n' "$next_hint" | sed -e 's/^.*Run: //' -e "s/ ALTER EXTENSION sql_saga UPDATE;.*\$//")
        post=$(printf '%s\n' "$next_hint" | sed -n -e "s/^.* ALTER EXTENSION sql_saga UPDATE; //p")
        posts="$posts $post"
        out=$(printf 'BEGIN;\n%s\nCOMMIT;\n' "$pre" | sql "$db")
        printf '%s\n' "$out" | grep -q '^ERROR' && break
        out=$(printf "\\\\set VERBOSITY default\nALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$db" 2>&1 | sed -e 's/^psql:[^ ]*:[0-9]*: //')
        printf '%s\n' "$out" | grep -q '^ERROR' || { out=$(printf 'BEGIN;\n%s\nCOMMIT;\n' "$posts" | sql "$db"); break; }
        refusals=$((refusals + 1))
        next_hint=$(printf '%s\n' "$out" | grep -m1 '^HINT:' | sed 's/^HINT:  *//')
        [ "$refusals" -le 6 ] || break
    done
    check "$label: following the hint succeeds" "" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    check "$label: refusals before the update, one per replaced routine with changed privileges" "$want_refusals" "$refusals"
    check "$label: following the hint reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$db" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    check "$label: the customisation is re-applied to the new signature" "$want_acl" "$(asv_acl "$db" "$ASV8")"
    check "$label: the re-applied customisation is a user delta, not an initial privilege" "0" \
        "$(q "$db" "SELECT count(*) FROM pg_init_privs WHERE objoid = '$ASV8'::regprocedure AND classoid = 'pg_proc'::regclass")"
    check "$label: pg_dump repeats the re-applied customisation" "$want_dump" \
        "$(dump_schema "$db" | grep -E "^(GRANT|REVOKE) .* ON FUNCTION sql_saga\.add_system_versioning\(" | paste -sd'|' -)"
}
if [ "$BASELINE_VERSION" = 1.1 ]; then
    new_role "${PREFIX}_asv"
    # The hint resets the whole set, not only the grantees that differ: a REVOKE ... CASCADE also removes
    # grants made through a grant option, so every non-owner grantee is revoked and the complete target set
    # granted again, before and after the update.
    ASV_ERR="sql_saga: the privileges on $ASV7 differ from those its 1.2 replacement gets; the update replaces this function, and cannot carry changed privileges over"
    ASV_HINT="Reset them, update, and apply them to the new signature after the update. Run:"
    asv_case revoke_public \
        "REVOKE EXECUTE ON FUNCTION $ASV7 FROM PUBLIC;" \
        "$ASV_ERR" \
        "$ASV_HINT GRANT EXECUTE ON FUNCTION $ASV7 TO PUBLIC; ALTER EXTENSION sql_saga UPDATE; REVOKE ALL ON FUNCTION $ASV8 FROM PUBLIC CASCADE;" \
        "$ASV_OWNER" \
        "REVOKE ALL ON FUNCTION $ASV8_DUMP FROM PUBLIC;" 1
    asv_case grant_option \
        "GRANT EXECUTE ON FUNCTION $ASV7 TO ${PREFIX}_asv WITH GRANT OPTION;" \
        "$ASV_ERR" \
        "$ASV_HINT REVOKE ALL ON FUNCTION $ASV7 FROM PUBLIC, ${PREFIX}_asv CASCADE; GRANT EXECUTE ON FUNCTION $ASV7 TO PUBLIC; ALTER EXTENSION sql_saga UPDATE; REVOKE ALL ON FUNCTION $ASV8 FROM PUBLIC CASCADE; GRANT EXECUTE ON FUNCTION $ASV8 TO PUBLIC; GRANT EXECUTE ON FUNCTION $ASV8 TO ${PREFIX}_asv WITH GRANT OPTION;" \
        "PUBLIC,$ASV_OWNER,${PREFIX}_asv*" \
        "GRANT ALL ON FUNCTION $ASV8_DUMP TO ${PREFIX}_asv WITH GRANT OPTION;" 1
    # Default privileges changed since 1.1: the replacement would gain ${PREFIX}_asv and lose nothing the
    # site removed. Refused as well, so the new routine never silently gets broader access. From 1.9 add_era, which
    # the update also replaces, would gain the same grants: a second refusal, with its own hint.
    # One refusal per replaced routine that keeps PUBLIC EXECUTE: 1.2 add_system_versioning, 1.9 add_era, 1.14
    # add_unique_key and its guard generator (their workers are private, so default privileges change nothing there).
    ASV_DEFAULT_REFUSALS=1
    version_lt "$NEW_VERSION" 1.9 || ASV_DEFAULT_REFUSALS=2
    version_lt "$NEW_VERSION" 1.14 || ASV_DEFAULT_REFUSALS=4
    asv_case new_default \
        "REVOKE EXECUTE ON FUNCTION $ASV7 FROM PUBLIC;
ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO ${PREFIX}_asv;" \
        "$ASV_ERR" \
        "$ASV_HINT GRANT EXECUTE ON FUNCTION $ASV7 TO PUBLIC; GRANT EXECUTE ON FUNCTION $ASV7 TO ${PREFIX}_asv; ALTER EXTENSION sql_saga UPDATE; REVOKE ALL ON FUNCTION $ASV8 FROM PUBLIC, ${PREFIX}_asv CASCADE;" \
        "$ASV_OWNER" \
        "REVOKE ALL ON FUNCTION $ASV8_DUMP FROM PUBLIC;" "$ASV_DEFAULT_REFUSALS"
    # Delegation plus changed defaults (G4 R2.1): A holds EXECUTE WITH GRANT OPTION and granted it to B;
    # default privileges now give A and B plain EXECUTE. Only A differs, but revoking A's grant option
    # cascades to B's delegated grant, so the hint must restore B as well. A's name needs quoting.
    ASV_A_RAW="${PREFIX}_dele gator's"
    ASV_A="\"${PREFIX}_dele gator's\""
    ASV_B=${PREFIX}_delegatee
    new_role "$ASV_A_RAW"
    new_role "$ASV_B"
    asv_case delegated \
        "GRANT EXECUTE ON FUNCTION $ASV7 TO $ASV_A WITH GRANT OPTION;
SET ROLE $ASV_A;
GRANT EXECUTE ON FUNCTION $ASV7 TO $ASV_B;
RESET ROLE;
ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO $ASV_A, $ASV_B;" \
        "$ASV_ERR" \
        "$ASV_HINT REVOKE ALL ON FUNCTION $ASV7 FROM PUBLIC, $ASV_A, $ASV_B CASCADE; GRANT EXECUTE ON FUNCTION $ASV7 TO PUBLIC; GRANT EXECUTE ON FUNCTION $ASV7 TO $ASV_A; GRANT EXECUTE ON FUNCTION $ASV7 TO $ASV_B; ALTER EXTENSION sql_saga UPDATE; REVOKE ALL ON FUNCTION $ASV8 FROM PUBLIC, $ASV_A, $ASV_B CASCADE; GRANT EXECUTE ON FUNCTION $ASV8 TO PUBLIC; GRANT EXECUTE ON FUNCTION $ASV8 TO $ASV_A WITH GRANT OPTION; GRANT EXECUTE ON FUNCTION $ASV8 TO $ASV_B;" \
        "$ASV_A*,PUBLIC,$ASV_OWNER,$ASV_B" \
        "GRANT ALL ON FUNCTION $ASV8_DUMP TO $ASV_A WITH GRANT OPTION;|GRANT ALL ON FUNCTION $ASV8_DUMP TO $ASV_B;" \
        "$ASV_DEFAULT_REFUSALS"
    # Unmodified hardened installation ({owner=X} from default privileges): no refusal, and the new
    # routine gets what a fresh 1.2 install gets there.
    HARD=${PREFIX}_acl_hardened
    new_db "$HARD" "$EXT_ROOT"
    out=$(printf "SET client_min_messages = warning;\nALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n" "$BASELINE_VERSION" | sql "$HARD")
    printf '%s\n' "$out" | grep -q '^ERROR' && die "hardened acl fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
    check "hardened: 1.1 routine is owner-only" "$ASV_OWNER" "$(asv_acl "$HARD" "$ASV7")"
    check "hardened: unmodified installation updates without refusal" "" "$(q "$HARD" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
    check "hardened: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$HARD" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    check "hardened: new routine is owner-only, as in a fresh $NEW_VERSION install" "$ASV_OWNER" "$(asv_acl "$HARD" "$ASV8")"
    check "hardened: no leftover probe routine" "0" \
        "$(q "$HARD" "SELECT count(*) FROM pg_proc WHERE pronamespace = 'sql_saga'::regnamespace AND proname LIKE '%acl_probe%'")"
fi

# ---------------------------------------------------------------------------------------------
if ! version_lt "$BASELINE_VERSION" 1.2; then
    echo; echo "== system time era NOTICE patch is fail-closed: not applicable (the $BASELINE_VERSION body is already patched; the 1.1 and 1.0 paths run it)"
else
section "system time era NOTICE patch is fail-closed" "expected RED"
# ---------------------------------------------------------------------------------------------
# The 1.1--1.2 script patches the released __internal_add_system_time_era body textually
# (DO $upgrade_add_system_time_era_notices$). It must apply only to the exact released shape: every old
# anchor exactly once and no new NOTICE text yet, and afterwards each new NOTICE exactly once. Each case
# runs inside a transaction on the released 1.1 state ($QUERY_ANCHOR, before any update) and rolls back.
ERA_NOTICE_BLOCK="$WORK/era_notice_block.sql"
awk '/^DO \$upgrade_add_system_time_era_notices\$/ { on = 1 } on { print } on && /^\$upgrade_add_system_time_era_notices\$;/ { exit }' \
    "$EXT/sql_saga--1.1--1.2.sql" >"$ERA_NOTICE_BLOCK"
check "1.1--1.2 script has one system time era NOTICE patch block" "1" \
    "$(grep -c '^DO \$upgrade_add_system_time_era_notices\$' "$EXT/sql_saga--1.1--1.2.sql")"
ERA_FN="'sql_saga.__internal_add_system_time_era(regclass,name,name,name,name,name,name[])'::regprocedure"
ERA_NOTICE_COUNTS="SELECT (SELECT count(*) FROM regexp_matches(prosrc, 'RAISE NOTICE ''sql_saga: Added column', 'g'))
    || '|' || (SELECT count(*) FROM regexp_matches(prosrc, 'RAISE NOTICE ''sql_saga: Created constraint', 'g'))
    || '|' || (SELECT count(*) FROM regexp_matches(prosrc, 'RAISE NOTICE ''sql_saga: Created trigger', 'g'))
    FROM pg_catalog.pg_proc WHERE oid = $ERA_FN;"
# era_notice_case <label> <mutation sql run before the block, or empty>: prints the block outcome
era_notice_case() {
    { echo "BEGIN;"; printf '%s\n' "$2"; cat "$ERA_NOTICE_BLOCK"; echo "$ERA_NOTICE_COUNTS"; echo "ROLLBACK;"; } \
        | sql "$QUERY_ANCHOR" >"$WORK/era_notice.$1.log"
    if grep -q '^ERROR' "$WORK/era_notice.$1.log"; then grep -m1 '^ERROR' "$WORK/era_notice.$1.log"; else tail -n 1 "$WORK/era_notice.$1.log"; fi
}
# era_mutation <old> <new>: replace text in the live body exactly once (fails if <old> is not there once)
era_mutation() {
    printf '%s\n' "DO \$m\$ DECLARE d text := pg_catalog.pg_get_functiondef($ERA_FN); BEGIN
    IF (length(d) - length(replace(d, \$o\$$1\$o\$, ''))) / length(\$o\$$1\$o\$) <> 1 THEN RAISE EXCEPTION 'mutation anchor not found once'; END IF;
    EXECUTE replace(d, \$o\$$1\$o\$, \$n\$$2\$n\$); END \$m\$;"
}
era_before="$(q "$QUERY_ANCHOR" "SELECT md5(pg_catalog.pg_get_functiondef($ERA_FN))")"
ERA_TRUNC_LINE="    EXECUTE format('CREATE TRIGGER %I AFTER TRUNCATE ON %s FOR EACH STATEMENT EXECUTE PROCEDURE sql_saga.truncate_system_versioning()', truncate_trigger /* %I */, table_oid /* %s */);"
ERA_GEN_LINE="    EXECUTE format('CREATE TRIGGER %I BEFORE INSERT OR UPDATE ON %s FOR EACH ROW EXECUTE PROCEDURE sql_saga.generated_always_as_row_start_end(%L)', generated_always_trigger, table_oid, range_column_name);"
check "pristine released body: the patch adds each new NOTICE exactly once" "1|1|3" "$(era_notice_case pristine "")"
out=$(era_notice_case rerun "$(cat "$ERA_NOTICE_BLOCK")")
case "$out" in
    ERROR*__internal_add_system_time_era*) ok "already patched body: the patch refuses to apply twice" ;;
    ERROR*) fail "already patched body: refused, but not by the NOTICE patch guard: $out" ;;
    *) fail "already patched body: the patch applied again (NOTICE counts added|constraint|trigger: $out)" ;;
esac
for c in "truncate:$ERA_TRUNC_LINE" "generated:$ERA_GEN_LINE"; do
    label=${c%%:*}; line=${c#*:}
    # A comment line between the copies keeps each copy a complete anchor (anchors include their newlines).
    out=$(era_notice_case "dup_$label" "$(era_mutation "$line" "$line
    -- duplicated anchor
$line")")
    case "$out" in
        ERROR*mutation*) fail "duplicate $label anchor: harness could not build the mutation: $out" ;;
        ERROR*__internal_add_system_time_era*) ok "duplicate $label trigger anchor: the patch refuses" ;;
        ERROR*) fail "duplicate $label trigger anchor: refused, but not by the NOTICE patch guard: $out" ;;
        *) fail "duplicate $label trigger anchor: the patch applied (NOTICE counts added|constraint|trigger: $out)" ;;
    esac
done
out=$(era_notice_case missing_truncate "$(era_mutation "$ERA_TRUNC_LINE" "    EXECUTE format('CREATE TRIGGER %I AFTER TRUNCATE ON %s FOR EACH STATEMENT EXECUTE PROCEDURE sql_saga.truncate_system_versioning()', truncate_trigger, table_oid);")")
case "$out" in
    ERROR*mutation*) fail "missing truncate anchor: harness could not build the mutation: $out" ;;
    ERROR*__internal_add_system_time_era*) ok "missing truncate trigger anchor: the patch refuses" ;;
    *) fail "missing truncate trigger anchor: the patch did not refuse: $out" ;;
esac
out=$(era_notice_case new_text_present "$(era_mutation "$ERA_GEN_LINE" "$ERA_GEN_LINE
    RAISE NOTICE 'sql_saga: Created trigger \"%\" on table', generated_always_trigger;")")
case "$out" in
    ERROR*mutation*) fail "body already carrying a creation NOTICE: harness could not build the mutation: $out" ;;
    ERROR*__internal_add_system_time_era*) ok "body already carrying a creation NOTICE: the patch refuses" ;;
    *) fail "body already carrying a creation NOTICE: the patch applied (NOTICE counts added|constraint|trigger: $out)" ;;
esac
check "NOTICE patch probes roll back: released body untouched" "$era_before" \
    "$(q "$QUERY_ANCHOR" "SELECT md5(pg_catalog.pg_get_functiondef($ERA_FN))")"
fi

# ---------------------------------------------------------------------------------------------
section "shared regular-FK helper (two regular FKs on one key)" "expected RED"
# ---------------------------------------------------------------------------------------------
# add_regular_foreign_key shares one helper function between all regular FKs referencing the same
# unique key. A healthy baseline database with two such FKs (single- and two-column keys) must update,
# keep the helper and both FKs enforcing, and pass the final integrity gate.
SHARED=${PREFIX}_shared_helper
new_db "$SHARED" "$EXT_ROOT" "$OLD_LIB"
out=$(sql "$SHARED" <<SQL
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE par (id int, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('par', 'valid_range', 'valid');
SELECT sql_saga.add_unique_key('par', ARRAY['id']::name[], 'valid', key_type => 'natural');
INSERT INTO par VALUES (1, '[2020-01-01,2030-01-01)'), (2, '[2020-01-01,2030-01-01)'), (3, '[2020-01-01,2030-01-01)');
CREATE TABLE c1 (id int PRIMARY KEY, par_id int);
CREATE TABLE c2 (id int PRIMARY KEY, owner_id int);
SELECT sql_saga.add_foreign_key('c1', ARRAY['par_id']::name[], 'par', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('c2', ARRAY['owner_id']::name[], 'par', ARRAY['id']::name[]);
CREATE TABLE par2 (a int, b text, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('par2', 'valid_range', 'valid');
SELECT sql_saga.add_unique_key('par2', ARRAY['a', 'b']::name[], 'valid', key_type => 'natural');
INSERT INTO par2 VALUES (1, 'x', '[2020-01-01,2030-01-01)'), (2, 'y', '[2020-01-01,2030-01-01)'), (3, 'z', '[2020-01-01,2030-01-01)');
CREATE TABLE d1 (id int PRIMARY KEY, a int, b text);
CREATE TABLE d2 (id int PRIMARY KEY, a int, b text);
SELECT sql_saga.add_foreign_key('d1', ARRAY['a', 'b']::name[], 'par2', ARRAY['a', 'b']::name[]);
SELECT sql_saga.add_foreign_key('d2', ARRAY['a', 'b']::name[], 'par2', ARRAY['a', 'b']::name[]);
-- Each child references its own parent key, so a surviving sibling FK cannot mask a broken one:
-- par 1 <- c1, par 2 <- c2, par2 (1,x) <- d1, par2 (2,y) <- d2; par 3 and par2 (3,z) stay unreferenced.
INSERT INTO c1 VALUES (1, 1);
INSERT INTO c2 VALUES (1, 2);
INSERT INTO d1 VALUES (1, 1, 'x');
INSERT INTO d2 VALUES (1, 2, 'y');
SQL
)
printf '%s\n' "$out" | grep -q '^ERROR' && die "shared helper fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
# From 1.3 regular FKs have no helper function (Design B), so a 1.3 fixture already reads 0|4.
if version_lt "$BASELINE_VERSION" 1.3; then SHARED_BEFORE="2|4"; else SHARED_BEFORE="0|4"; fi
check "shared helper fixture: $SHARED_BEFORE helpers serve four regular FKs" "$SHARED_BEFORE" \
    "$(q "$SHARED" "SELECT count(DISTINCT fk_helper_function) || '|' || count(*) FROM sql_saga.foreign_keys WHERE type = 'regular_to_temporal'")"
# The "restart": the update and every later session load the candidate binaries.
v13_restart "$SHARED"
check "shared helper: healthy $BASELINE_VERSION database updates without refusal" "" \
    "$(q "$SHARED" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
check "shared helper: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$SHARED" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "shared helper: check_integrity passes after the update" "" "$(q "$SHARED" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
# Adapted for 1.3 (Design B): the conversion drops every helper and clears fk_helper_function; up to 1.2
# the two shared helpers survive the update.
if [ "$NEW_VERSION" = 1.2 ]; then SHARED_AFTER="2|4"; else SHARED_AFTER="0|4"; fi
check "shared helper: after the update the expected helpers serve four regular FKs" "$SHARED_AFTER" \
    "$(q "$SHARED" "SELECT count(DISTINCT fk_helper_function) || '|' || count(*) FROM sql_saga.foreign_keys WHERE type = 'regular_to_temporal'")"
# Valid references are still accepted by every FK (rolled back).
check "shared helper: valid inserts into c1, c2, d1, d2 succeed after the update" "" \
    "$(q "$SHARED" "BEGIN; INSERT INTO c1 VALUES (2, 3); INSERT INTO c2 VALUES (2, 3); INSERT INTO d1 VALUES (2, 3, 'z'); INSERT INTO d2 VALUES (2, 3, 'z'); ROLLBACK" | grep '^ERROR')"
# Referencing side: one invalid insert per FK, each in its own session.
for probe in "c1|INSERT INTO c1 VALUES (9, 99)|c1_par_id_check" \
             "c2|INSERT INTO c2 VALUES (9, 99)|c2_owner_id_check" \
             "d1|INSERT INTO d1 VALUES (9, 9, 'q')|d1_a_b_check" \
             "d2|INSERT INTO d2 VALUES (9, 9, 'q')|d2_a_b_check"; do
    IFS='|' read -r child stmt con <<<"$probe"
    if [ "$NEW_VERSION" = 1.2 ]; then want="ERROR:  new row for relation \"$child\" violates check constraint \"$con\""
    else want="ERROR:  insert or update on table \"public.$child\" violates foreign key constraint \"${con%_check}_fkey\""; fi
    check "shared helper: $child rejects a missing parent after the update" \
        "$want" \
        "$(q "$SHARED" "BEGIN; $stmt; ROLLBACK")"
done
# Referenced side: delete the parent row referenced only by that FK, each in its own session.
for probe in "c1|par|DELETE FROM par WHERE id = 1|c1_par_id_fkey" \
             "c2|par|DELETE FROM par WHERE id = 2|c2_owner_id_fkey" \
             "d1|par2|DELETE FROM par2 WHERE a = 1 AND b = 'x'|d1_a_b_fkey" \
             "d2|par2|DELETE FROM par2 WHERE a = 2 AND b = 'y'|d2_a_b_fkey"; do
    IFS='|' read -r child parent stmt con <<<"$probe"
    check "shared helper: deleting the parent referenced only by $child is refused after the update" \
        "ERROR:  update or delete on table \"public.$parent\" violates foreign key constraint \"$con\" on table \"public.$child\"" \
        "$(q "$SHARED" "BEGIN; $stmt; ROLLBACK")"
done
check "shared helper: unreferenced parents can be deleted after the update" "" \
    "$(q "$SHARED" "BEGIN; DELETE FROM par WHERE id = 3; DELETE FROM par2 WHERE a = 3; ROLLBACK" | grep '^ERROR')"

if version_lt "$BASELINE_VERSION" 1.3; then  # StatBus shapes: 1.0-1.2 rename_following sorted XOR keys; not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "StatBus shapes: XOR keys sorted by unrelated DDL, regular FK child sorting before its parent" "expected RED"
# ---------------------------------------------------------------------------------------------
# doc/design/catalog-column-order.md (A1 and restore order). A healthy
# baseline database shaped like StatBus: XOR unique keys (add_unique_key with mutually_exclusive_columns)
# whose given column order is not alphabetical, then unrelated DDL, after which the baseline's
# rename_following has rewritten unique_keys.column_names sorted by name (the constraints are unchanged);
# and regular foreign keys whose child table sorts before its parent ("activity_note" before
# "legal_unit"), which the baseline enforces with a CHECK constraint reading the parent. The update must
# succeed, repair the catalog to the constraint order, pass check_integrity, keep every foreign key
# enforcing, and leave a database that serial and --single-transaction restores accept.
STATBUS=${PREFIX}_statbus_shapes
new_db "$STATBUS" "$EXT_ROOT" "$OLD_LIB"
out=$(sql "$STATBUS" <<SQL
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE legal_unit (id int NOT NULL, name text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('legal_unit', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('legal_unit', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'legal_unit_id_valid');
CREATE TABLE establishment (id int NOT NULL, name text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('establishment', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('establishment', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'establishment_id_valid');
-- XOR keys in the five StatBus shapes (column order as StatBus gives it).
CREATE TABLE activity (id int NOT NULL, type text NOT NULL, legal_unit_id int, establishment_id int,
                       valid_range daterange NOT NULL, valid_from date, valid_until date,
                       CONSTRAINT activity_one_unit CHECK (num_nonnulls(establishment_id, legal_unit_id) = 1));
SELECT sql_saga.add_era('activity', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('activity', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'activity_id_valid');
SELECT sql_saga.add_unique_key(table_oid => 'activity', key_type => 'natural', column_names => ARRAY['type', 'legal_unit_id', 'establishment_id'],
    mutually_exclusive_columns => ARRAY['legal_unit_id', 'establishment_id'], unique_key_name => 'activity_type_establishment_id_valid');
SELECT sql_saga.add_foreign_key('activity', ARRAY['establishment_id']::name[], 'establishment', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('activity', ARRAY['legal_unit_id']::name[], 'legal_unit', ARRAY['id']::name[]);
CREATE TABLE location (id int NOT NULL, type text NOT NULL, establishment_id int, legal_unit_id int,
                       valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('location', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key(table_oid => 'location', key_type => 'natural', column_names => ARRAY['type', 'establishment_id', 'legal_unit_id'],
    mutually_exclusive_columns => ARRAY['establishment_id', 'legal_unit_id'], unique_key_name => 'location_type_establishment_id_valid');
SELECT sql_saga.add_foreign_key('location', ARRAY['establishment_id']::name[], 'establishment', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('location', ARRAY['legal_unit_id']::name[], 'legal_unit', ARRAY['id']::name[]);
CREATE TABLE contact (id int NOT NULL, legal_unit_id int, establishment_id int, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('contact', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key(table_oid => 'contact', key_type => 'natural', column_names => ARRAY['legal_unit_id', 'establishment_id'],
    mutually_exclusive_columns => ARRAY['legal_unit_id', 'establishment_id'], unique_key_name => 'contact_natural_key_valid');
CREATE TABLE person_for_unit (id int NOT NULL, person_id int NOT NULL, person_role_id int, legal_unit_id int, establishment_id int,
                              valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('person_for_unit', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key(table_oid => 'person_for_unit', key_type => 'natural',
    column_names => ARRAY['person_id', 'person_role_id', 'legal_unit_id', 'establishment_id'],
    mutually_exclusive_columns => ARRAY['legal_unit_id', 'establishment_id'], unique_key_name => 'person_for_unit_natural_key_valid');
CREATE TABLE stat_for_unit (id int NOT NULL, stat_definition_id int NOT NULL, legal_unit_id int, establishment_id int,
                            valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('stat_for_unit', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key(table_oid => 'stat_for_unit', key_type => 'natural',
    column_names => ARRAY['stat_definition_id', 'legal_unit_id', 'establishment_id'],
    mutually_exclusive_columns => ARRAY['establishment_id', 'legal_unit_id'], unique_key_name => 'stat_for_unit_natural_key_valid');
-- Regular foreign keys: activity_note sorts before legal_unit, unit_note after it.
CREATE TABLE activity_note (id int PRIMARY KEY, legal_unit_id int);
CREATE TABLE unit_note (id int PRIMARY KEY, legal_unit_id int);
SELECT sql_saga.add_foreign_key('activity_note', ARRAY['legal_unit_id']::name[], 'legal_unit', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('unit_note', ARRAY['legal_unit_id']::name[], 'legal_unit', ARRAY['id']::name[]);
INSERT INTO legal_unit (id, name, valid_from, valid_until) SELECT g, 'LU ' || g, '2020-01-01', 'infinity' FROM generate_series(1, 20) AS g;
INSERT INTO establishment (id, name, valid_from, valid_until) SELECT g, 'EST ' || g, '2020-01-01', 'infinity' FROM generate_series(1, 20) AS g;
INSERT INTO activity (id, type, legal_unit_id, valid_from, valid_until) SELECT g, 'primary', g, '2021-01-01', 'infinity' FROM generate_series(1, 10) AS g;
INSERT INTO activity (id, type, establishment_id, valid_from, valid_until) SELECT g, 'primary', g, '2021-01-01', 'infinity' FROM generate_series(11, 20) AS g;
INSERT INTO location (id, type, legal_unit_id, valid_from, valid_until) SELECT g, 'physical', g, '2021-01-01', 'infinity' FROM generate_series(1, 10) AS g;
INSERT INTO person_for_unit (id, person_id, person_role_id, legal_unit_id, valid_from, valid_until) SELECT g, g, 1, g, '2021-01-01', 'infinity' FROM generate_series(1, 10) AS g;
INSERT INTO activity_note SELECT g, 1 + g % 20 FROM generate_series(1, 40) AS g;
INSERT INTO activity_note VALUES (41, NULL);
INSERT INTO unit_note SELECT g, 1 + g % 20 FROM generate_series(1, 40) AS g;
-- Unrelated DDL after setup, as StatBus migrations run it.
ALTER TABLE activity ADD COLUMN note text;
CREATE INDEX activity_lookup_idx ON activity (establishment_id, legal_unit_id, type);
COMMENT ON TABLE location IS 'where a unit is';
ALTER TABLE contact ADD CONSTRAINT contact_one_unit CHECK (num_nonnulls(legal_unit_id, establishment_id) = 1);
SQL
)
printf '%s\n' "$out" | grep -q '^ERROR' && die "StatBus shapes fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
# The catalog order of every XOR key against the order of its native constraint (range column excluded).
XOR_ORDER_SQL="SELECT string_agg(format('%s=%s', uk.unique_key_name, CASE WHEN uk.column_names = live.cols THEN 'constraint order' WHEN uk.column_names::text[] = (SELECT array_agg(c ORDER BY c COLLATE \"C\") FROM unnest(live.cols::text[]) AS c) THEN 'sorted' ELSE 'other' END), ' ' ORDER BY uk.unique_key_name)
FROM sql_saga.unique_keys AS uk
JOIN sql_saga.era AS e ON (e.table_schema, e.table_name, e.era_name) = (uk.table_schema, uk.table_name, uk.era_name)
JOIN pg_catalog.pg_constraint AS c ON c.conrelid = format('%I.%I', uk.table_schema, uk.table_name)::regclass AND c.conname = uk.unique_constraint
CROSS JOIN LATERAL (SELECT array_agg(a.attname ORDER BY u.ord) AS cols FROM unnest(c.conkey) WITH ORDINALITY AS u (attnum, ord)
                    JOIN pg_catalog.pg_attribute AS a ON (a.attrelid, a.attnum) = (c.conrelid, u.attnum) WHERE a.attname <> e.range_column_name) AS live
WHERE uk.mutually_exclusive_columns IS NOT NULL"
XOR_SORTED="activity_type_establishment_id_valid=sorted contact_natural_key_valid=sorted location_type_establishment_id_valid=sorted person_for_unit_natural_key_valid=sorted stat_for_unit_natural_key_valid=sorted"
XOR_CANONICAL="activity_type_establishment_id_valid=constraint order contact_natural_key_valid=constraint order location_type_establishment_id_valid=constraint order person_for_unit_natural_key_valid=constraint order stat_for_unit_natural_key_valid=constraint order"
# Child-side CHECK constraints of regular foreign keys that call a function reading the parent table.
CHILD_CHECKS_SQL="SELECT count(*) FROM sql_saga.foreign_keys AS fk
JOIN sql_saga.unique_keys AS uk ON uk.unique_key_name = fk.unique_key_name
JOIN pg_catalog.pg_constraint AS c ON c.conrelid = format('%I.%I', fk.table_schema, fk.table_name)::regclass AND c.contype = 'c'
JOIN pg_catalog.pg_depend AS d ON (d.classid, d.objid, d.refclassid) = ('pg_catalog.pg_constraint'::regclass, c.oid, 'pg_catalog.pg_proc'::regclass)
JOIN pg_catalog.pg_proc AS p ON p.oid = d.refobjid
WHERE fk.type = 'regular_to_temporal' AND p.pronamespace <> 'pg_catalog'::regnamespace AND p.prosrc ~ format('\\m%s\\M', uk.table_name)"
# The shape this section is about: the baseline sorted the XOR keys and enforces the regular FKs with
# CHECKs reading the parent. If not, the fixture does not model StatBus and the section proves nothing.
FAILURE_CLASS=prerequisite
check "StatBus shapes: the $BASELINE_VERSION baseline sorted every XOR key catalog after unrelated DDL" "$XOR_SORTED" "$(q "$STATBUS" "$XOR_ORDER_SQL")"
check "StatBus shapes: the $BASELINE_VERSION baseline enforces both regular FK children with a CHECK reading the parent" "2" "$(q "$STATBUS" "$CHILD_CHECKS_SQL")"
FAILURE_CLASS="expected RED"
v13_restart "$STATBUS"
STATBUS_UPDATE=$(q "$STATBUS" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'")
check "StatBus shapes: healthy $BASELINE_VERSION database updates without refusal" "" "$(printf '%s\n' "$STATBUS_UPDATE" | grep '^ERROR')"
check "StatBus shapes: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$STATBUS" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "StatBus shapes: check_integrity passes after the update" "" "$(q "$STATBUS" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "StatBus shapes: every XOR key catalog is in constraint order after the update" "$XOR_CANONICAL" "$(q "$STATBUS" "$XOR_ORDER_SQL")"
check "StatBus shapes: no regular FK child is a CHECK reading the parent after the update" "0" "$(q "$STATBUS" "$CHILD_CHECKS_SQL")"
check "StatBus shapes: unrelated DDL after the update keeps the XOR keys in constraint order" "$XOR_CANONICAL" \
    "$(q "$STATBUS" "ALTER TABLE person_for_unit ADD COLUMN note text" | grep '^ERROR'; q "$STATBUS" "$XOR_ORDER_SQL")"
check "StatBus shapes: check_integrity passes after unrelated DDL on the updated database" "" "$(q "$STATBUS" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
# Enforcement after the update (each probe rolled back, all constraints checked immediately).
statbus_probe() { if q "$STATBUS" "BEGIN; SET CONSTRAINTS ALL IMMEDIATE; $1; SET CONSTRAINTS ALL IMMEDIATE; ROLLBACK" | grep -q '^ERROR'; then echo refused; else echo accepted; fi; }
check "StatBus shapes: activity_note (sorts before parent) refuses a missing legal unit" "refused" "$(statbus_probe "INSERT INTO activity_note VALUES (99, 999)")"
check "StatBus shapes: activity_note accepts an existing legal unit and NULL" "accepted" "$(statbus_probe "INSERT INTO activity_note VALUES (99, 3); INSERT INTO activity_note VALUES (100, NULL)")"
check "StatBus shapes: unit_note (sorts after parent) refuses a missing legal unit" "refused" "$(statbus_probe "INSERT INTO unit_note VALUES (99, 999)")"
check "StatBus shapes: deleting a legal unit referenced by activity_note is refused" "refused" "$(statbus_probe "DELETE FROM legal_unit WHERE id = 2")"
check "StatBus shapes: activity refuses a missing legal unit (temporal FK)" "refused" \
    "$(statbus_probe "INSERT INTO activity (id, type, legal_unit_id, valid_from, valid_until) VALUES (99, 'primary', 999, '2021-01-01', 'infinity')")"
check "StatBus shapes: activity XOR key refuses a duplicate (type, legal unit)" "refused" \
    "$(statbus_probe "INSERT INTO activity (id, type, legal_unit_id, valid_from, valid_until) VALUES (99, 'primary', 1, '2022-01-01', 'infinity')")"
# The updated database survives serial and --single-transaction restores.
if pg_dump -Fc -d "$STATBUS" -f "$WORK/statbus.dump" 2>>"$LOG"; then
    for variant in serial single_txn; do
        dst=${STATBUS}_${variant}
        new_db "$dst" "$EXT_ROOT"
        opts="--exit-on-error"
        [ $variant = single_txn ] && opts="$opts --single-transaction"
        if pg_restore $opts -d "$dst" "$WORK/statbus.dump" >"$WORK/statbus.$variant.log" 2>&1; then
            ok "StatBus shapes: $variant restore of the updated database"
            check "StatBus shapes: $variant restore: check_integrity passes" "" "$(q "$dst" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
            check "StatBus shapes: $variant restore: XOR keys in constraint order" "$XOR_CANONICAL" "$(q "$dst" "$XOR_ORDER_SQL")"
            check "StatBus shapes: $variant restore: all rows present" "20|20|20|41|40" \
                "$(q "$dst" "SELECT (SELECT count(*) FROM legal_unit) || '|' || (SELECT count(*) FROM establishment) || '|' || (SELECT count(*) FROM activity) || '|' || (SELECT count(*) FROM activity_note) || '|' || (SELECT count(*) FROM unit_note)")"
        else
            fail "StatBus shapes: $variant restore of the updated database failed: $(grep -m1 -E 'ERROR|error:' "$WORK/statbus.$variant.log")"
        fi
    done
else
    fail "StatBus shapes: pg_dump of the updated database"
fi

fi
if version_lt "$BASELINE_VERSION" 1.3; then  # mispaired FKs against a sorted XOR key (1.0-1.2); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "foreign keys created against a sorted XOR key are mispaired: the update refuses with the exact repair" "expected RED"
# ---------------------------------------------------------------------------------------------
# doc/design/catalog-column-order.md, foreign key pairing. On the
# baseline, unrelated DDL sorts the catalog list of an XOR key (W1). add_foreign_key then finds the key only
# by that sorted list (C4), so the user passes it, and pairs the child columns, given in the user's order,
# with it: the child column a_person is paired with establishment_id, and so on. The regular FK's helper and
# referenced-side triggers and the native temporal FK (REFERENCES in sorted order) all carry that pairing,
# and they agree with the sorted catalog, so the baseline sees nothing wrong. Intent cannot be recovered,
# so the update must not silently re-pair: it refuses, atomically, naming each mispaired FK with the exact
# drop_foreign_key / add_foreign_key statements (pairing by position against the key's constraint order, a
# proposal the user must confirm) and an upgrade HINT: confirm the pairing, run the drop part on the current
# version, update, then run the add part on the new version; plus how affected rows are found (an orphan
# scan for a regular FK, whose CHECK validated nothing correctly; the native temporal FK re-validates on
# add). The child column names sort in the user's order, so the child CHECK is mispaired whatever plan the
# baseline's unordered string_agg (W11) got.
XORFK=${PREFIX}_xorfk
new_db "$XORFK" "$EXT_ROOT" "$OLD_LIB"
out=$(sql "$XORFK" <<SQL
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE person_for_unit (id int NOT NULL, person_id int NOT NULL, person_role_id int NOT NULL, legal_unit_id int, establishment_id int,
                              valid_range daterange NOT NULL);
SELECT sql_saga.add_era('person_for_unit', 'valid_range', 'valid');
SELECT sql_saga.add_unique_key(table_oid => 'person_for_unit', key_type => 'natural',
    column_names => ARRAY['person_id', 'person_role_id', 'legal_unit_id', 'establishment_id'],
    mutually_exclusive_columns => ARRAY['legal_unit_id', 'establishment_id'], unique_key_name => 'person_for_unit_natural_key_valid');
-- Unrelated DDL: the baseline sorts the catalog list of the XOR key.
ALTER TABLE person_for_unit ADD COLUMN note text;
-- 1 = (person 10, role 20, legal unit 30) for the regular child, 4 = (12, 22, 32) for the temporal child, 3 = (11, 21, 31)
-- unreferenced. An XOR key row gives one of its exclusive columns (the update adds the CHECK, hug bjd8v7), so every
-- child row has a NULL and a MATCH SIMPLE foreign key to the key never checks it: the pairing is shown by the
-- objects (catalog, native constraint), not by refused rows.
INSERT INTO person_for_unit (id, person_id, person_role_id, legal_unit_id, establishment_id, valid_range)
VALUES (1, 10, 20, 30, NULL, '[2020-01-01,infinity)'), (3, 11, 21, 31, NULL, '[2020-01-01,infinity)'), (4, 12, 22, 32, NULL, '[2020-01-01,infinity)');
CREATE TABLE person_ref (id int PRIMARY KEY, a_person int, b_role int, c_lu int, d_est int);
CREATE TABLE person_tref (id int, a_person int, b_role int, c_lu int, d_est int, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('person_tref', 'valid_range', 'valid');
-- The only pk_column_names the baseline accepts is the sorted list.
SELECT sql_saga.add_foreign_key('person_ref', ARRAY['a_person', 'b_role', 'c_lu', 'd_est']::name[], 'person_for_unit',
    ARRAY['establishment_id', 'legal_unit_id', 'person_id', 'person_role_id']::name[], foreign_key_name => 'person_ref_fkey');
SELECT sql_saga.add_foreign_key('person_tref', ARRAY['a_person', 'b_role', 'c_lu', 'd_est']::name[], 'person_for_unit',
    ARRAY['establishment_id', 'legal_unit_id', 'person_id', 'person_role_id']::name[], foreign_key_name => 'person_tref_fkey');
-- A child row of the crossed shape; it has a NULL, so it is unchecked before and after the repair.
INSERT INTO person_ref VALUES (9, NULL, 30, 10, 20);
INSERT INTO person_tref VALUES (9, NULL, 30, 10, 20, '[2021-01-01,2022-01-01)');
SQL
)
printf '%s\n' "$out" | grep -q '^ERROR' && die "mispaired FK fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
xorfk_probe() { if q "$XORFK" "BEGIN; SET CONSTRAINTS ALL IMMEDIATE; $1; SET CONSTRAINTS ALL IMMEDIATE; ROLLBACK" | grep -q '^ERROR'; then echo refused; else echo accepted; fi; }
XORFK_CATALOG_SQL="SELECT uk.column_names::text FROM sql_saga.unique_keys AS uk WHERE uk.unique_key_name = 'person_for_unit_natural_key_valid'"
XORFK_REF_DROP="SELECT sql_saga.drop_foreign_key_by_name('public.person_ref', 'person_ref_fkey')"
XORFK_REF_ADD="SELECT sql_saga.add_foreign_key('public.person_ref', ARRAY['a_person', 'b_role', 'c_lu', 'd_est'], 'public.person_for_unit', ARRAY['person_id', 'person_role_id', 'legal_unit_id', 'establishment_id'], foreign_key_name => 'person_ref_fkey')"
XORFK_REF_SCAN="SELECT fk.* FROM public.person_ref AS fk WHERE fk.a_person IS NOT NULL AND fk.b_role IS NOT NULL AND fk.c_lu IS NOT NULL AND fk.d_est IS NOT NULL AND NOT EXISTS (SELECT FROM public.person_for_unit AS uk WHERE uk.person_id = fk.a_person AND uk.person_role_id = fk.b_role AND uk.legal_unit_id = fk.c_lu AND uk.establishment_id = fk.d_est)"
XORFK_TREF_DROP="SELECT sql_saga.drop_foreign_key_by_name('public.person_tref', 'person_tref_fkey')"
XORFK_TREF_ADD="SELECT sql_saga.add_foreign_key('public.person_tref', ARRAY['a_person', 'b_role', 'c_lu', 'd_est'], 'public.person_for_unit', ARRAY['person_id', 'person_role_id', 'legal_unit_id', 'establishment_id'], fk_era_name => 'valid', foreign_key_name => 'person_tref_fkey')"
XORFK_REF_MESSAGE="sql_saga: integrity violation for foreign key person_ref_fkey: pairs child column a_person with referenced column establishment_id, but unique key person_for_unit_natural_key_valid pairs it with referenced column person_id; repair with $XORFK_REF_DROP; $XORFK_REF_ADD"
XORFK_TREF_MESSAGE="sql_saga: integrity violation for foreign key person_tref_fkey: pairs child column a_person with referenced column establishment_id, but unique key person_for_unit_natural_key_valid pairs it with referenced column person_id; repair with $XORFK_TREF_DROP; $XORFK_TREF_ADD"
# The update cannot run that repair for the user: its add part pairs by position, which only the user can
# confirm, and the old add_foreign_key cannot even find the key by its constraint order. So the refusal of
# the update carries an upgrade-specific HINT with the sequence (check_integrity on an updated database keeps
# the plain two-statement repair, see sql/128).
XORFK_UPGRADE_STEPS="The repair pairs the child columns with the unique key columns by position; confirm that this is the intended pairing first. Inspect and resolve affected rows before re-adding. To upgrade: on the current version run the drop_foreign_key_by_name statement, then ALTER EXTENSION sql_saga UPDATE, then run the add_foreign_key statement on the new version. Repeat the drop for every other mispaired foreign key the update reports."
XORFK_REF_HINT="$XORFK_UPGRADE_STEPS The foreign key may have accepted rows that reference a missing key, and add_foreign_key refuses while they exist; list them with $XORFK_REF_SCAN"
XORFK_TREF_HINT="$XORFK_UPGRADE_STEPS The foreign key may have accepted rows that reference a missing key; add_foreign_key creates and validates the replacement native foreign key and refuses while they exist."
# The shape this section is about. If the baseline did not mispair, the section proves nothing.
FAILURE_CLASS=prerequisite
check "mispaired FKs: the $BASELINE_VERSION baseline sorted the XOR key catalog" "{establishment_id,legal_unit_id,person_id,person_role_id}" "$(q "$XORFK" "$XORFK_CATALOG_SQL")"
check "mispaired FKs: the $BASELINE_VERSION regular FK leaves a reference to the XOR key unchecked" "accepted" "$(xorfk_probe "INSERT INTO person_ref VALUES (1, 10, 20, 30, NULL)")"
check "mispaired FKs: the $BASELINE_VERSION temporal FK leaves a reference to the XOR key unchecked" "accepted" "$(xorfk_probe "INSERT INTO person_tref VALUES (1, 10, 20, 30, NULL, '[2021-01-01,2022-01-01)')")"
check "mispaired FKs: the native temporal FK references the sorted list" \
    "FOREIGN KEY (a_person, b_role, c_lu, d_est, PERIOD valid_range) REFERENCES person_for_unit(establishment_id, legal_unit_id, person_id, person_role_id, PERIOD valid_range) DEFERRABLE" \
    "$(q "$XORFK" "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'person_tref'::regclass AND conname = 'person_tref_fkey'")"
FAILURE_CLASS="expected RED"
v13_restart "$XORFK"
# 1. Both FKs mispaired: the update names the regular one first (check_integrity's table order). This
# database has no system versioning, so there are no query functions to fingerprint.
xorfk_state() {
    local parts="" p rc=0
    p=$(fingerprint_part ext ext_snapshot "$1") || rc=1; parts="$p"
    p=$(fingerprint_part dump raw_dump_schema "$1") || rc=1; parts="$parts|$p"
    p=$(fingerprint_part catalog_rows raw_catalog_rows "$1") || rc=1; parts="$parts|$p"
    echo "$parts"
    return $rc
}
xorfk_before=$(xorfk_state "$XORFK") || die "mispaired FK fixture: prior-state capture failed: $xorfk_before"
out=$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$XORFK" 2>&1)
check "mispaired FKs: update refused naming the regular FK with its exact repair" "ERROR:  $XORFK_REF_MESSAGE" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
check "mispaired FKs: the refusal has the upgrade HINT: confirm the pairing, drop, update, add, and the orphan scan" "HINT:  $XORFK_REF_HINT" "$(printf '%s\n' "$out" | grep -m1 '^HINT')"
check "mispaired FKs: refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$XORFK" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "mispaired FKs: refusal leaves extension objects, user schema and catalog rows unchanged" "$xorfk_before" "$(xorfk_state "$XORFK")"
# 2. The hint's scan, run verbatim on the baseline, lists the orphan. The add part cannot run on the baseline
# (its add_foreign_key only finds the key by the sorted list), so it is not tried there. Then the drop part.
check "mispaired FKs: the hint's scan lists nothing (every child row has a NULL)" "" "$(q "$XORFK" "$XORFK_REF_SCAN")"
check "mispaired FKs: the drop part of the regular repair succeeds on $BASELINE_VERSION" "" \
    "$(printf 'SET client_min_messages = warning;\n%s;\n' "$XORFK_REF_DROP" | sql "$XORFK" | grep -m1 '^ERROR')"
xorfk_between=$(xorfk_state "$XORFK") || die "mispaired FK fixture: state capture failed: $xorfk_between"
out=$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$XORFK" 2>&1)
check "mispaired FKs: update then refused naming the temporal FK with its exact repair" "ERROR:  $XORFK_TREF_MESSAGE" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
check "mispaired FKs: the temporal refusal has the upgrade HINT (the replacement native FK is validated on add)" "HINT:  $XORFK_TREF_HINT" "$(printf '%s\n' "$out" | grep -m1 '^HINT')"
check "mispaired FKs: second refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$XORFK" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "mispaired FKs: second refusal leaves extension objects, user schema and catalog rows unchanged" "$xorfk_between" "$(xorfk_state "$XORFK")"
check "mispaired FKs: the drop part of the temporal repair succeeds on $BASELINE_VERSION" "" \
    "$(printf 'SET client_min_messages = warning;\n%s;\n' "$XORFK_TREF_DROP" | sql "$XORFK" | grep -m1 '^ERROR')"
# 3. No mispaired FK left: the update succeeds. The add parts are tried first with the orphans still there:
# each must be refused and leave nothing behind (no unvalidated constraint, no catalog row). Then the orphans
# are resolved and the add parts run verbatim on the new version.
check "mispaired FKs: update succeeds once both mispaired FKs are dropped" "" "$(q "$XORFK" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
check "mispaired FKs: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$XORFK" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "mispaired FKs: the XOR key catalog is in constraint order after the update" "{person_id,person_role_id,legal_unit_id,establishment_id}" "$(q "$XORFK" "$XORFK_CATALOG_SQL")"
XORFK_LEFTOVERS_SQL="SELECT (SELECT count(*) FROM sql_saga.foreign_keys WHERE table_name IN ('person_ref', 'person_tref')) || '|' || (SELECT count(*) FROM pg_constraint WHERE conrelid IN ('person_ref'::regclass, 'person_tref'::regclass) AND (contype = 'f' OR (contype = 'c' AND pg_get_constraintdef(oid) LIKE '%person_for_unit%'))) || '|' || (SELECT count(*) FROM pg_trigger WHERE tgrelid = 'person_for_unit'::regclass AND NOT tgisinternal AND tgname LIKE 'person_%ref_fkey%')"
check "mispaired FKs: no foreign key objects left after the drops" "0|0|0" "$(q "$XORFK" "$XORFK_LEFTOVERS_SQL")"
check "mispaired FKs: the add parts of both repairs succeed on $NEW_VERSION (no child row is checked, so none is an orphan)" "" \
    "$(printf 'SET client_min_messages = warning;\n%s;\n%s;\n' "$XORFK_REF_ADD" "$XORFK_TREF_ADD" | sql "$XORFK" | grep -m1 '^ERROR')"
check "mispaired FKs: check_integrity passes after the repair" "" "$(q "$XORFK" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "mispaired FKs: the repaired native temporal FK references the constraint order" \
    "FOREIGN KEY (a_person, b_role, c_lu, d_est, PERIOD valid_range) REFERENCES person_for_unit(person_id, person_role_id, legal_unit_id, establishment_id, PERIOD valid_range) DEFERRABLE" \
    "$(q "$XORFK" "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'person_tref'::regclass AND conname = 'person_tref_fkey'")"
check "mispaired FKs: repaired regular FK leaves a crossed reference unchecked (it has a NULL)" "accepted" "$(xorfk_probe "INSERT INTO person_ref VALUES (1, NULL, 30, 10, 20)")"
check "mispaired FKs: repaired temporal FK leaves a crossed reference unchecked (it has a NULL)" "accepted" "$(xorfk_probe "INSERT INTO person_tref VALUES (1, NULL, 30, 10, 20, '[2021-01-01,2022-01-01)')")"
# Parent side: one parent row per child type, the reference inserted (and checked) first, kept.
check "mispaired FKs: references from the repaired regular child (row 1) and temporal child (row 4) inserted" "" \
    "$(printf "INSERT INTO person_ref VALUES (1, 10, 20, 30, NULL);\nINSERT INTO person_tref VALUES (1, 12, 22, 32, NULL, '[2021-01-01,2022-01-01)');\n" | sql "$XORFK" | grep -m1 '^ERROR')"
check "mispaired FKs: deleting the key row of an (unchecked) regular reference is not refused" "accepted" "$(xorfk_probe "DELETE FROM person_for_unit WHERE id = 1")"
check "mispaired FKs: deleting the key row of an (unchecked) temporal reference is not refused" "accepted" "$(xorfk_probe "DELETE FROM person_for_unit WHERE id = 4")"
check "mispaired FKs: an unreferenced key row can be deleted" "accepted" "$(xorfk_probe "DELETE FROM person_for_unit WHERE id = 3")"
check "mispaired FKs: an unreferenced key can be updated" "accepted" "$(xorfk_probe "UPDATE person_for_unit SET person_role_id = 29 WHERE id = 3")"

fi
if version_lt "$BASELINE_VERSION" 1.3; then  # CHECK + helper conversion (1.0-1.2 form); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "regular FK child side: the update converts the CHECK into a constraint trigger" "expected RED"
# ---------------------------------------------------------------------------------------------
# doc/decision-log.md (constraint triggers for regular foreign keys), sql/129. Up to 1.2
# the referencing side of a regular foreign key is a CHECK constraint calling a helper that reads the
# parent, which pg_dump emits inline with the child table (restore order defect B). The update replaces
# each such CHECK with a constraint trigger on the child (DEFERRABLE INITIALLY IMMEDIATE, AFTER INSERT OR
# UPDATE OF the foreign key columns, FOR EACH ROW) under the same name, so foreign_keys.fk_check_constraint
# keeps naming the child-side object. Because the trigger never re-validates existing rows, the update
# scans each regular FK once and refuses, atomically, while a child row references a missing key (next
# section). Baselines: v1.0 and v1.1 (this harness). TODO: add the v1.2 baseline (tag v1.2) once the
# harness runs 1.2 as a released baseline towards 1.3; the section is version-agnostic.
RFK_CONVERT=${PREFIX}_rfk_convert
RFK_ORPHAN=${PREFIX}_rfk_orphan
# Parent legal_unit (primary key id, natural key (ident_type, ident)); regular children activity_note (sorts
# before the parent) and unit_note (after it) by id, contact_note by the natural key. Child column names
# sort in key order (a_type, b_code), so the baseline CHECK argument order (W11) cannot mispair.
rfk_fixture() {
    cat <<SQL
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE legal_unit (id int NOT NULL, ident_type text NOT NULL, ident text NOT NULL, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('legal_unit', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('legal_unit', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'legal_unit_id_valid');
SELECT sql_saga.add_unique_key('legal_unit', ARRAY['ident_type', 'ident']::name[], 'valid', key_type => 'natural', unique_key_name => 'legal_unit_ident_valid');
INSERT INTO legal_unit (id, ident_type, ident, valid_from, valid_until)
SELECT g, 'tax', (100 * g)::text, '2020-01-01', 'infinity' FROM generate_series(1, 6) AS g;
CREATE TABLE activity_note (id int PRIMARY KEY, legal_unit_id int);
CREATE TABLE unit_note (id int PRIMARY KEY, legal_unit_id int);
CREATE TABLE contact_note (id int PRIMARY KEY, a_type text, b_code text);
SELECT sql_saga.add_foreign_key('activity_note', ARRAY['legal_unit_id']::name[], 'legal_unit', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('unit_note', ARRAY['legal_unit_id']::name[], 'legal_unit', ARRAY['id']::name[]);
SELECT sql_saga.add_foreign_key('contact_note', ARRAY['a_type', 'b_code']::name[], 'legal_unit', ARRAY['ident_type', 'ident']::name[]);
-- legal unit 1 <- activity_note, 2 <- unit_note, (tax, 300) <- contact_note, 5 <- activity_note 10 and 11;
-- 4 and 6 unreferenced.
INSERT INTO activity_note VALUES (1, 1), (2, NULL), (10, 5), (11, 5);
INSERT INTO unit_note VALUES (1, 2);
INSERT INTO contact_note VALUES (1, 'tax', '300'), (2, NULL, NULL);
SQL
}
RFK_SCAN="SELECT fk.* FROM public.activity_note AS fk WHERE fk.legal_unit_id IS NOT NULL AND NOT EXISTS (SELECT FROM public.legal_unit AS uk WHERE uk.id = fk.legal_unit_id)"
# Per regular FK: the non-internal triggers on its child table and their user-visible shape.
RFK_CHILD_SIDE_SQL="SELECT string_agg(format('%s:%s=%s/%s/%s/%s/%s', fk.foreign_key_name, t.tgname,
    CASE WHEN t.tgname = fk.fk_check_constraint THEN 'catalogued' ELSE 'uncatalogued' END,
    CASE WHEN c.contype = 't' THEN 'constraint trigger' ELSE 'plain trigger' END,
    CASE WHEN c.condeferrable AND NOT c.condeferred THEN 'deferrable initially immediate' ELSE 'other deferral' END,
    CASE WHEN t.tgtype = 21 AND coalesce(cardinality(t.tgattr::int2[]), 0) = 0 THEN 'after insert or update'
         WHEN t.tgtype = 21 THEN 'after insert or update of ' || (SELECT string_agg(a.attname, ',' ORDER BY u.o) FROM unnest(t.tgattr::int2[]) WITH ORDINALITY AS u (n, o)
                                  JOIN pg_attribute AS a ON (a.attrelid, a.attnum) = (t.tgrelid, u.n)) ELSE 'tgtype ' || t.tgtype END,
    CASE t.tgenabled WHEN 'O' THEN 'enabled' ELSE 'not enabled' END), ' ' ORDER BY fk.foreign_key_name, t.tgname)
FROM sql_saga.foreign_keys AS fk
JOIN pg_trigger AS t ON t.tgrelid = format('%I.%I', fk.table_schema, fk.table_name)::regclass AND NOT t.tgisinternal
LEFT JOIN pg_constraint AS c ON c.oid = t.tgconstraint
WHERE fk.type = 'regular_to_temporal'"
RFK_CHILD_SIDE="activity_note_legal_unit_id_fkey:activity_note_legal_unit_id_check=catalogued/constraint trigger/deferrable initially immediate/after insert or update/enabled contact_note_a_type_b_code_fkey:contact_note_a_type_b_code_check=catalogued/constraint trigger/deferrable initially immediate/after insert or update/enabled unit_note_legal_unit_id_fkey:unit_note_legal_unit_id_check=catalogued/constraint trigger/deferrable initially immediate/after insert or update/enabled"
# CHECK constraints on the regular FK children that call a function outside pg_catalog.
RFK_HELPER_CHECKS_SQL="SELECT count(*) FROM pg_constraint AS c
JOIN pg_depend AS d ON (d.classid, d.objid, d.refclassid) = ('pg_constraint'::regclass, c.oid, 'pg_proc'::regclass)
JOIN pg_proc AS p ON p.oid = d.refobjid
WHERE c.conrelid IN ('activity_note'::regclass, 'unit_note'::regclass, 'contact_note'::regclass) AND c.contype = 'c' AND p.pronamespace <> 'pg_catalog'::regnamespace"
RFK_CATALOG_SQL="SELECT string_agg(foreign_key_name || '=' || fk_check_constraint, ' ' ORDER BY foreign_key_name) FROM sql_saga.foreign_keys WHERE type = 'regular_to_temporal'"
RFK_CATALOG="activity_note_legal_unit_id_fkey=activity_note_legal_unit_id_check contact_note_a_type_b_code_fkey=contact_note_a_type_b_code_check unit_note_legal_unit_id_fkey=unit_note_legal_unit_id_check"
rfk_probe() { if q "$1" "BEGIN; SET CONSTRAINTS ALL IMMEDIATE; $2; SET CONSTRAINTS ALL IMMEDIATE; ROLLBACK" | grep -q '^ERROR'; then echo refused; else echo accepted; fi; }
rfk_enforcement() {  # rfk_enforcement <db> <label>
    local db=$1 label=$2
    check "$label: activity_note (sorts before the parent) refuses a missing key" "refused" "$(rfk_probe "$db" "INSERT INTO activity_note VALUES (90, 99)")"
    check "$label: activity_note refuses an update to a missing key" "refused" "$(rfk_probe "$db" "UPDATE activity_note SET legal_unit_id = 99 WHERE id = 1")"
    check "$label: activity_note accepts an existing key and NULL" "accepted" "$(rfk_probe "$db" "INSERT INTO activity_note VALUES (90, 4); INSERT INTO activity_note VALUES (91, NULL)")"
    check "$label: unit_note (sorts after the parent) refuses a missing key" "refused" "$(rfk_probe "$db" "INSERT INTO unit_note VALUES (90, 99)")"
    check "$label: contact_note refuses a missing composite key" "refused" "$(rfk_probe "$db" "INSERT INTO contact_note VALUES (90, 'tax', '999')")"
    check "$label: contact_note accepts an existing composite key and a partly NULL key (MATCH SIMPLE)" "accepted" \
        "$(rfk_probe "$db" "INSERT INTO contact_note VALUES (90, 'tax', '400'); INSERT INTO contact_note VALUES (91, 'tax', NULL)")"
    check "$label: a child row loaded before its parent row is accepted once deferred" "accepted" \
        "$(rfk_probe "$db" "SET CONSTRAINTS ALL DEFERRED; INSERT INTO activity_note VALUES (92, 7); INSERT INTO legal_unit (id, ident_type, ident, valid_from, valid_until) VALUES (7, 'tax', '700', '2020-01-01', 'infinity')")"
    check "$label: deleting a legal unit referenced by activity_note is refused" "refused" "$(rfk_probe "$db" "DELETE FROM legal_unit WHERE id = 1")"
    check "$label: deleting a legal unit referenced by unit_note is refused" "refused" "$(rfk_probe "$db" "DELETE FROM legal_unit WHERE id = 2")"
    check "$label: changing the natural key referenced by contact_note is refused" "refused" "$(rfk_probe "$db" "UPDATE legal_unit SET ident = '301' WHERE id = 3")"
    check "$label: an unreferenced legal unit can be deleted" "accepted" "$(rfk_probe "$db" "DELETE FROM legal_unit WHERE id = 6")"
}
new_db "$RFK_CONVERT" "$EXT_ROOT" "$OLD_LIB"
out=$(rfk_fixture | sql "$RFK_CONVERT")
printf '%s\n' "$out" | grep -q '^ERROR' && die "regular FK conversion fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
FAILURE_CLASS=prerequisite
check "regular FK conversion: the $BASELINE_VERSION baseline enforces all three children with a CHECK calling a helper" "3" "$(q "$RFK_CONVERT" "$RFK_HELPER_CHECKS_SQL")"
check "regular FK conversion: the $BASELINE_VERSION catalog names the CHECKs" "$RFK_CATALOG" "$(q "$RFK_CONVERT" "$RFK_CATALOG_SQL")"
check "regular FK conversion: the $BASELINE_VERSION database has no orphan" "" "$(q "$RFK_CONVERT" "$RFK_SCAN")"
FAILURE_CLASS="expected RED"
v13_restart "$RFK_CONVERT"
check "regular FK conversion: healthy $BASELINE_VERSION database updates without refusal" "" "$(q "$RFK_CONVERT" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
check "regular FK conversion: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$RFK_CONVERT" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "regular FK conversion: no child CHECK calls a helper after the update" "0" "$(q "$RFK_CONVERT" "$RFK_HELPER_CHECKS_SQL")"
check "regular FK conversion: each child has one catalogued constraint trigger after the update" "$RFK_CHILD_SIDE" "$(q "$RFK_CONVERT" "$RFK_CHILD_SIDE_SQL")"
check "regular FK conversion: the catalog keeps the child-side names" "$RFK_CATALOG" "$(q "$RFK_CONVERT" "$RFK_CATALOG_SQL")"
check "regular FK conversion: check_integrity passes after the update" "" "$(q "$RFK_CONVERT" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "regular FK conversion: all child rows kept" "4|1|2" \
    "$(q "$RFK_CONVERT" "SELECT (SELECT count(*) FROM activity_note) || '|' || (SELECT count(*) FROM unit_note) || '|' || (SELECT count(*) FROM contact_note)")"
rfk_enforcement "$RFK_CONVERT" "regular FK conversion"

fi
if version_lt "$BASELINE_VERSION" 1.3; then  # orphan refusal of the CHECK conversion (1.0-1.2 form); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "regular FK child side: the update refuses while a child row references a missing key" "expected RED"
# ---------------------------------------------------------------------------------------------
# The same fixture, then legal unit 5 is deleted in a replica session, the narrowest real way past the
# baseline: session_replication_role = replica skips the referenced-side constraint triggers (the child
# CHECK only runs on child writes), as bulk loads and logical replication do. activity_note 10 and 11 are
# orphans. The CHECK accepted them when they were written, and the constraint trigger would never look at
# them again, so the update must refuse with the orphan count and the scan that lists them, change
# nothing, and succeed once they are resolved on the baseline.
RFK_ORPHAN_MESSAGE="sql_saga: cannot convert the referencing side of foreign key activity_note_legal_unit_id_fkey to a constraint trigger: 2 rows of public.activity_note reference a missing key of public.legal_unit; list them with $RFK_SCAN"
RFK_ORPHAN_HINT="Delete or correct those rows on the current version, then run ALTER EXTENSION sql_saga UPDATE again."
new_db "$RFK_ORPHAN" "$EXT_ROOT" "$OLD_LIB"
out=$( { rfk_fixture; printf '%s\n' "SET session_replication_role = replica;" "DELETE FROM legal_unit WHERE id = 5;" "RESET session_replication_role;"; } | sql "$RFK_ORPHAN")
printf '%s\n' "$out" | grep -q '^ERROR' && die "regular FK orphan fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
FAILURE_CLASS=prerequisite
check "regular FK orphan: the $BASELINE_VERSION baseline holds the two orphans" "10|5 11|5" "$(q "$RFK_ORPHAN" "SELECT string_agg(id || '|' || legal_unit_id, ' ' ORDER BY id) FROM ($RFK_SCAN) AS o")"
check "regular FK orphan: the $BASELINE_VERSION CHECK still refuses a new orphan (the shape is the CHECK form)" "refused" "$(rfk_probe "$RFK_ORPHAN" "INSERT INTO activity_note VALUES (90, 99)")"
FAILURE_CLASS="expected RED"
v13_restart "$RFK_ORPHAN"
# This database has no system versioning: fingerprint extension objects, user schema and catalog rows.
rfk_state() {
    local parts="" p rc=0
    p=$(fingerprint_part ext ext_snapshot "$1") || rc=1; parts="$p"
    p=$(fingerprint_part dump raw_dump_schema "$1") || rc=1; parts="$parts|$p"
    p=$(fingerprint_part catalog_rows raw_catalog_rows "$1") || rc=1; parts="$parts|$p"
    echo "$parts"
    return $rc
}
rfk_before=$(rfk_state "$RFK_ORPHAN") || die "regular FK orphan fixture: prior-state capture failed: $rfk_before"
out=$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$RFK_ORPHAN" 2>&1)
check "regular FK orphan: update refused with the orphan count and the scan" "ERROR:  $RFK_ORPHAN_MESSAGE" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
check "regular FK orphan: the refusal says how to proceed" "HINT:  $RFK_ORPHAN_HINT" "$(printf '%s\n' "$out" | grep -m1 '^HINT')"
check "regular FK orphan: refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$RFK_ORPHAN" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "regular FK orphan: refusal leaves extension objects, user schema and catalog rows unchanged" "$rfk_before" "$(rfk_state "$RFK_ORPHAN")"
check "regular FK orphan: the scan from the message, run verbatim, lists the orphans" "10|5 11|5" \
    "$(q "$RFK_ORPHAN" "SELECT string_agg(id || '|' || legal_unit_id, ' ' ORDER BY id) FROM ($(printf '%s\n' "$out" | grep -m1 '^ERROR' | sed 's/^.*; list them with //')) AS o")"
check "regular FK orphan: resolving the orphans on $BASELINE_VERSION succeeds" "" "$(q "$RFK_ORPHAN" "DELETE FROM activity_note WHERE id IN (10, 11)" | grep '^ERROR')"
check "regular FK orphan: update succeeds once the orphans are resolved" "" "$(q "$RFK_ORPHAN" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
check "regular FK orphan: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$RFK_ORPHAN" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "regular FK orphan: each child has one catalogued constraint trigger after the update" "$RFK_CHILD_SIDE" "$(q "$RFK_ORPHAN" "$RFK_CHILD_SIDE_SQL")"
check "regular FK orphan: no child CHECK calls a helper after the update" "0" "$(q "$RFK_ORPHAN" "$RFK_HELPER_CHECKS_SQL")"
check "regular FK orphan: check_integrity passes after the update" "" "$(q "$RFK_ORPHAN" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
rfk_enforcement "$RFK_ORPHAN" "regular FK orphan"

fi
if version_lt "$BASELINE_VERSION" 1.3; then  # quoted orphan refusal of the CHECK conversion (1.0-1.2 form); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "regular FK child side: the orphan refusal quotes names that need quoting" "expected RED"
# ---------------------------------------------------------------------------------------------
# The same refusal for a schema, tables, columns and a foreign key whose
# names contain a double quote, an apostrophe, a space and upper case. The message names relations and
# columns as quote_ident/regclass text would (identifier quoting), the FK name in quote_ident form, and the
# emitted scan must run verbatim and list exactly the orphan rows. The update must be atomic.
RFK_QUOTED=${PREFIX}_rfk_quoted
new_db "$RFK_QUOTED" "$EXT_ROOT" "$OLD_LIB"
out=$(sql "$RFK_QUOTED" <<SQL
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE SCHEMA "odd ""s'ch";
CREATE TABLE "odd ""s'ch"."Par'ent ""T""" ("Id ""k'" int NOT NULL, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('"odd ""s''ch"."Par''ent ""T"""', 'valid_range', 'valid');
SELECT sql_saga.add_unique_key('"odd ""s''ch"."Par''ent ""T"""', ARRAY['Id "k''']::name[], 'valid', key_type => 'primary', unique_key_name => 'par "odd" ''k''');
INSERT INTO "odd ""s'ch"."Par'ent ""T""" SELECT g, '[2020-01-01,infinity)' FROM generate_series(1, 5) AS g;
CREATE TABLE "odd ""s'ch"."Chi'ld ""R""" (id int PRIMARY KEY, "Par ""id'" int);
SELECT sql_saga.add_foreign_key('"odd ""s''ch"."Chi''ld ""R"""', ARRAY['Par "id''']::name[], '"odd ""s''ch"."Par''ent ""T"""', ARRAY['Id "k''']::name[],
    foreign_key_name => 'fk "odd" ''r''');
INSERT INTO "odd ""s'ch"."Chi'ld ""R""" VALUES (1, 1), (2, NULL), (7, 4), (8, 4), (9, 5);
-- Parent 4 deleted past the baseline: children 7 and 8 are orphans, 9 is not.
SET session_replication_role = replica;
DELETE FROM "odd ""s'ch"."Par'ent ""T""" WHERE "Id ""k'" = 4;
RESET session_replication_role;
SQL
)
printf '%s\n' "$out" | grep -q '^ERROR' && die "quoted regular FK orphan fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
RFK_QUOTED_CHILD="\"odd \"\"s'ch\".\"Chi'ld \"\"R\"\"\""
RFK_QUOTED_PARENT="\"odd \"\"s'ch\".\"Par'ent \"\"T\"\"\""
RFK_QUOTED_SCAN="SELECT fk.* FROM $RFK_QUOTED_CHILD AS fk WHERE fk.\"Par \"\"id'\" IS NOT NULL AND NOT EXISTS (SELECT FROM $RFK_QUOTED_PARENT AS uk WHERE uk.\"Id \"\"k'\" = fk.\"Par \"\"id'\")"
RFK_QUOTED_MESSAGE="sql_saga: cannot convert the referencing side of foreign key \"fk \"\"odd\"\" 'r'\" to a constraint trigger: 2 rows of $RFK_QUOTED_CHILD reference a missing key of $RFK_QUOTED_PARENT; list them with $RFK_QUOTED_SCAN"
# The orphan rows a scan lists, as "id|key" in id order (the scan is embedded as a subquery, never as a format).
rfk_quoted_rows() { q "$RFK_QUOTED" "SELECT string_agg(o.id || '|' || o.\"Par \"\"id'\", ' ' ORDER BY o.id) FROM ($1) AS o"; }
FAILURE_CLASS=prerequisite
check "quoted regular FK orphan: the $BASELINE_VERSION baseline holds exactly the two orphans" "7|4 8|4" \
    "$(rfk_quoted_rows "$RFK_QUOTED_SCAN")"
check "quoted regular FK orphan: the $BASELINE_VERSION baseline enforces the child with a CHECK calling a helper" "1" \
    "$(q "$RFK_QUOTED" "SELECT count(*) FROM pg_constraint AS c JOIN pg_depend AS d ON (d.classid, d.objid, d.refclassid) = ('pg_constraint'::regclass, c.oid, 'pg_proc'::regclass) JOIN pg_proc AS p ON p.oid = d.refobjid WHERE c.conrelid = '$(printf '%s' "$RFK_QUOTED_CHILD" | sed "s/'/''/g")'::regclass AND c.contype = 'c' AND p.pronamespace <> 'pg_catalog'::regnamespace")"
FAILURE_CLASS="expected RED"
v13_restart "$RFK_QUOTED"
rfk_quoted_before=$(rfk_state "$RFK_QUOTED") || die "quoted regular FK orphan fixture: prior-state capture failed: $rfk_quoted_before"
out=$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$RFK_QUOTED" 2>&1)
check "quoted regular FK orphan: update refused with quoted names, the orphan count and the scan" "ERROR:  $RFK_QUOTED_MESSAGE" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
check "quoted regular FK orphan: the refusal says how to proceed" "HINT:  $RFK_ORPHAN_HINT" "$(printf '%s\n' "$out" | grep -m1 '^HINT')"
check "quoted regular FK orphan: refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$RFK_QUOTED" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "quoted regular FK orphan: refusal leaves extension objects, user schema and catalog rows unchanged" "$rfk_quoted_before" "$(rfk_state "$RFK_QUOTED")"
rfk_quoted_emitted=$(printf '%s\n' "$out" | grep -m1 '^ERROR' | sed 's/^.*; list them with //')
check "quoted regular FK orphan: the scan from the message, run verbatim, lists exactly the orphans" "7|4 8|4" \
    "$(rfk_quoted_rows "$rfk_quoted_emitted")"
check "quoted regular FK orphan: resolving the orphans on $BASELINE_VERSION succeeds" "" \
    "$(q "$RFK_QUOTED" "DELETE FROM $RFK_QUOTED_CHILD WHERE id IN (7, 8)" | grep '^ERROR')"
check "quoted regular FK orphan: update succeeds once the orphans are resolved" "" "$(q "$RFK_QUOTED" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
check "quoted regular FK orphan: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$RFK_QUOTED" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "quoted regular FK orphan: the child has one catalogued constraint trigger after the update" \
    "fk \"odd\" 'r':Chi'ld \"R\"_Par \"id'_check=catalogued/constraint trigger/deferrable initially immediate/after insert or update/enabled" \
    "$(q "$RFK_QUOTED" "$RFK_CHILD_SIDE_SQL")"
check "quoted regular FK orphan: check_integrity passes after the update" "" "$(q "$RFK_QUOTED" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "quoted regular FK orphan: the child refuses a missing key after the update" "refused" "$(rfk_probe "$RFK_QUOTED" "INSERT INTO $RFK_QUOTED_CHILD VALUES (90, 99)")"
check "quoted regular FK orphan: the child accepts an existing key and NULL after the update" "accepted" \
    "$(rfk_probe "$RFK_QUOTED" "INSERT INTO $RFK_QUOTED_CHILD VALUES (90, 5); INSERT INTO $RFK_QUOTED_CHILD VALUES (91, NULL)")"
check "quoted regular FK orphan: deleting a referenced parent is refused after the update" "refused" \
    "$(rfk_probe "$RFK_QUOTED" "DELETE FROM $RFK_QUOTED_PARENT WHERE \"Id \"\"k'\" = 1")"

fi
if version_lt "$BASELINE_VERSION" 1.3; then  # view column drift (1.1 and 1.2 did not follow ADD COLUMN); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
# doc/design/catalog-column-order.md, A3. The updatable views are created as "AS TABLE t" / "SELECT * FROM t",
# so their column list is frozen; StatBus then ran ALTER TABLE ... ADD COLUMN on era tables that already had
# views (stat_for_unit.stat GENERATED ALWAYS ... STORED; location.region_version_id plain + FK + CHECK). On
# v1.0 the embedded 1.0 -> 1.1 migration recreates every view, so that path passes today and is kept as a
# guard; on v1.1 the views keep lagging their base and the final check_integrity gate refuses the update.
if [ "$BASELINE_VERSION" = 1.0 ]; then
    section "view column drift: views lag a later ADD COLUMN (guard: the 1.0 path rebuilds views)" "regression"
else
    section "view column drift: views lag a later ADD COLUMN" "expected RED"
fi
VIEW_CLASS=$FAILURE_CLASS
# ---------------------------------------------------------------------------------------------
DRIFT=${PREFIX}_view_drift
new_db "$DRIFT" "$EXT_ROOT" "$OLD_LIB"
out=$(sql "$DRIFT" <<SQL
SET client_min_messages = warning;
CREATE EXTENSION btree_gist;
CREATE EXTENSION sql_saga VERSION '$BASELINE_VERSION';
CREATE TABLE region (id int PRIMARY KEY);
INSERT INTO region VALUES (1), (2);
CREATE FUNCTION drift_today() RETURNS date LANGUAGE sql STABLE AS \$\$ SELECT '2024-06-01'::date \$\$;
CREATE TABLE stat_for_unit (id int NOT NULL, value_int int, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('stat_for_unit', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('stat_for_unit', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'stat_for_unit_id_valid');
SELECT sql_saga.add_for_portion_of_view('stat_for_unit');
CREATE TABLE location (id int NOT NULL, value_int int, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('location', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('location', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'location_id_valid');
SELECT sql_saga.add_for_portion_of_view('location');
SELECT sql_saga.add_current_view('location', current_func_name => 'drift_today()');
INSERT INTO stat_for_unit (id, value_int, valid_from, valid_until) VALUES (1, 1, '2024-01-01', 'infinity');
INSERT INTO location (id, value_int, valid_from, valid_until) VALUES (1, 1, '2024-01-01', 'infinity');
-- After the views exist: the two StatBus column additions (plain + FK + CHECK, and GENERATED STORED).
ALTER TABLE stat_for_unit ADD COLUMN stat int GENERATED ALWAYS AS (value_int * 2) STORED;
ALTER TABLE location ADD COLUMN region_id int REFERENCES region (id) CHECK (region_id > 0);
ALTER TABLE location ADD COLUMN note text;
SQL
)
printf '%s\n' "$out" | grep -q '^ERROR' && die "view drift fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
# Base columns missing from (or retyped in) each managed view, and generated_columns versus the base.
VIEW_DRIFT_SQL="SELECT string_agg(format('%s:%s', uv.view_name, COALESCE((SELECT string_agg(a.attname, ',' ORDER BY a.attnum)
    FROM pg_catalog.pg_attribute AS a
    WHERE a.attrelid = format('%I.%I', uv.table_schema, uv.table_name)::regclass AND a.attnum > 0 AND NOT a.attisdropped
      AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute AS va WHERE va.attrelid = format('%I.%I', uv.view_schema, uv.view_name)::regclass
                      AND va.attname = a.attname AND va.atttypid = a.atttypid AND va.attnum > 0 AND NOT va.attisdropped)), '-')), ' ' ORDER BY uv.view_name)
FROM sql_saga.updatable_view AS uv"
GENERATED_SQL="SELECT string_agg(format('%s:%s', uv.view_name, uv.generated_columns = (SELECT COALESCE(array_agg(a.attname ORDER BY a.attnum), '{}')
    FROM pg_catalog.pg_attribute AS a WHERE a.attrelid = format('%I.%I', uv.table_schema, uv.table_name)::regclass
      AND a.attnum > 0 AND NOT a.attisdropped AND (a.attgenerated <> '' OR a.attidentity = 'a'))), ' ' ORDER BY uv.view_name)
FROM sql_saga.updatable_view AS uv"
FAILURE_CLASS=prerequisite
check "view drift: the $BASELINE_VERSION views lag the columns added after them" \
    "location__current_valid:region_id,note location__for_portion_of_valid:region_id,note stat_for_unit__for_portion_of_valid:stat" \
    "$(q "$DRIFT" "$VIEW_DRIFT_SQL")"
FAILURE_CLASS=$VIEW_CLASS
v13_restart "$DRIFT"
check "view drift: healthy $BASELINE_VERSION database updates without refusal" "" \
    "$(q "$DRIFT" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
check "view drift: reaches $NEW_VERSION" "$NEW_VERSION" "$(q "$DRIFT" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
check "view drift: check_integrity passes after the update" "" "$(q "$DRIFT" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "view drift: every view exposes every base column after the update" \
    "location__current_valid:- location__for_portion_of_valid:- stat_for_unit__for_portion_of_valid:-" "$(q "$DRIFT" "$VIEW_DRIFT_SQL")"
check "view drift: generated_columns equals the base's generated columns after the update" \
    "location__current_valid:t location__for_portion_of_valid:t stat_for_unit__for_portion_of_valid:t" "$(q "$DRIFT" "$GENERATED_SQL")"
check "view drift: a portion update through the view sets the added column, the generated column is computed" \
    "2024-01-01|2024-03-01|1|2|||2024-03-01|2024-05-01|5|10|2|mid|2024-05-01|infinity|1|2||" \
    "$(q "$DRIFT" "BEGIN;
UPDATE stat_for_unit__for_portion_of_valid SET value_int = 5, valid_from = '2024-03-01', valid_until = '2024-05-01' WHERE id = 1;
UPDATE location__for_portion_of_valid SET region_id = 2, note = 'mid', valid_from = '2024-03-01', valid_until = '2024-05-01' WHERE id = 1;
SELECT string_agg(format('%s|%s|%s|%s|%s|%s', s.valid_from, s.valid_until, s.value_int, s.stat, l.region_id, l.note), '|' ORDER BY s.valid_from)
FROM stat_for_unit AS s JOIN location AS l USING (id, valid_from);
ROLLBACK" | grep -v '^BEGIN\|^ROLLBACK\|^UPDATE')"
check "view drift: an update through the current view sets the added column" "2024-06-01|infinity|1|now" \
    "$(q "$DRIFT" "BEGIN;
UPDATE location__current_valid SET region_id = 1, note = 'now' WHERE id = 1;
SELECT concat_ws('|', valid_from, valid_until, region_id, note) FROM location WHERE valid_from = '2024-06-01';
ROLLBACK" | grep -v '^BEGIN\|^ROLLBACK\|^UPDATE')"
# ADD COLUMN on the updated database: the candidate itself must keep the views in step (fresh-install
# A3, RED on both paths until rename_following rebuilds the views).
FAILURE_CLASS="expected RED"
check "view drift: ADD COLUMN after the update keeps check_integrity passing" "" \
    "$(q "$DRIFT" "ALTER TABLE location ADD COLUMN later text" | grep '^ERROR'; q "$DRIFT" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "view drift: ADD COLUMN after the update is exposed by every view of the table" \
    "location__current_valid:- location__for_portion_of_valid:- stat_for_unit__for_portion_of_valid:-" "$(q "$DRIFT" "$VIEW_DRIFT_SQL")"

# =============================================================================================
# 1.3 release-gate fixtures. Each builds its own database on the
# released baseline binaries, then "restarts" onto the candidate and runs the update.
# =============================================================================================

fi
if version_lt "$BASELINE_VERSION" 1.3; then  # paired FKs before the XOR sort (1.0-1.2); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "correctly paired FKs created before the XOR sort survive the sort and the update" "expected RED"
# ---------------------------------------------------------------------------------------------
# Plan sections 0.4/0.5 (a): FKs created while the catalog still held the constraint order are paired
# correctly; a later unrelated DDL (and, on 1.0, a GRANT: (b)) sorts the catalog. The update must not refuse
# them as mispaired, must not re-pair them, and must leave the intended pairs enforcing.
xor_presort_case() {  # xor_presort_case <label> <sorting statement>
    local label=$1 sorter=$2 db=${PREFIX}_xorpre_$1 got
    # Controlled construction: on every released baseline, add_era and add_foreign_key are themselves DDL that
    # the baseline's rename_following answers by sorting the XOR catalog, so the second FK of a pair can never be
    # registered against the constraint order (probed on every released baseline, 2026-10-20). The state a site
    # reaches by creating its FKs and only later running unrelated DDL is built by disabling ONLY
    # sql_saga_rename_following while both FKs are registered, re-enabling it (state O) right after, and then
    # running the tested sort explicitly ($sorter), with the prerequisites below proved in between.
    v13_db "$db" "CREATE TABLE role_tref (id int, r_kind text, r_lu int, r_est int, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('role_tref', 'valid_range', 'valid');
CREATE TABLE role_ref (id int PRIMARY KEY, r_kind text, r_lu int, r_est int);
CREATE TABLE unit_role (id int NOT NULL, kind text NOT NULL, legal_unit_id int, establishment_id int, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('unit_role', 'valid_range', 'valid');
SELECT sql_saga.add_unique_key(table_oid => 'unit_role', key_type => 'natural', column_names => ARRAY['kind', 'legal_unit_id', 'establishment_id'],
    mutually_exclusive_columns => ARRAY['legal_unit_id', 'establishment_id'], unique_key_name => 'unit_role_kind_valid');
INSERT INTO unit_role VALUES (1, 'a', 30, NULL, '[2020-01-01,infinity)'), (2, 'b', 31, NULL, '[2020-01-01,infinity)');
ALTER EVENT TRIGGER sql_saga_rename_following DISABLE;
SELECT sql_saga.add_foreign_key('role_ref', ARRAY['r_kind', 'r_lu', 'r_est']::name[], 'unit_role', ARRAY['kind', 'legal_unit_id', 'establishment_id']::name[], foreign_key_name => 'role_ref_fkey');
SELECT sql_saga.add_foreign_key('role_tref', ARRAY['r_kind', 'r_lu', 'r_est']::name[], 'unit_role', ARRAY['kind', 'legal_unit_id', 'establishment_id']::name[], foreign_key_name => 'role_tref_fkey');
ALTER EVENT TRIGGER sql_saga_rename_following ENABLE;
INSERT INTO role_ref VALUES (1, 'a', 30, NULL);
INSERT INTO role_tref VALUES (1, 'b', 31, NULL, '[2021-01-01,2022-01-01)');"
    FAILURE_CLASS=prerequisite
    local key_sql="SELECT column_names::text FROM sql_saga.unique_keys WHERE unique_key_name = 'unit_role_kind_valid'"
    check "$label: before the sort the catalog holds the constraint order" "{kind,legal_unit_id,establishment_id}" "$(q "$db" "$key_sql")"
    check "$label: before the sort sql_saga_rename_following is enabled (O)" "O" \
        "$(q "$db" "SELECT evtenabled FROM pg_event_trigger WHERE evtname = 'sql_saga_rename_following'")"
    check "$label: before the sort the native temporal FK pairs r_kind/r_lu/r_est with kind/legal_unit_id/establishment_id" \
        "r_kind=kind,r_lu=legal_unit_id,r_est=establishment_id" \
        "$(q "$db" "SELECT string_agg(fa.attname || '=' || pa.attname, ',' ORDER BY u.o) FROM pg_constraint AS c, unnest(c.conkey, c.confkey) WITH ORDINALITY AS u (fk, pk, o)
            JOIN pg_attribute AS fa ON (fa.attrelid, fa.attnum) = ('role_tref'::regclass, u.fk) JOIN pg_attribute AS pa ON (pa.attrelid, pa.attnum) = ('unit_role'::regclass, u.pk)
            WHERE c.conrelid = 'role_tref'::regclass AND c.conname = 'role_tref_fkey' AND fa.attname <> 'valid_range'")"
    check "$label: before the sort the regular FK CHECK passes r_kind, r_lu, r_est to a helper reading kind, legal_unit_id, establishment_id as \$1..\$3" "t|t" \
        "$(q "$db" "SELECT (SELECT pg_get_constraintdef(c.oid) LIKE '%(r_kind, r_lu, r_est))' FROM pg_constraint AS c WHERE c.conrelid = 'role_ref'::regclass AND c.conname = (SELECT fk_check_constraint FROM sql_saga.foreign_keys WHERE foreign_key_name = 'role_ref_fkey'))::text
            || '|' || (SELECT regexp_replace(p.prosrc, '\s+', ' ', 'g') ~ 'uk\.kind (OPERATOR\(pg_catalog\.=\)|=) \\\$1 AND uk\.legal_unit_id (OPERATOR\(pg_catalog\.=\)|=) \\\$2 AND uk\.establishment_id (OPERATOR\(pg_catalog\.=\)|=) \\\$3'
                FROM pg_proc AS p WHERE p.oid = (SELECT fk_helper_function::regprocedure FROM sql_saga.foreign_keys WHERE foreign_key_name = 'role_ref_fkey'))::text" | sed 's/true/t/g; s/false/f/g')"
    check "$label: before the sort the regular FK accepts the intended key" "accepted" "$(v13_probe "$db" "INSERT INTO role_ref VALUES (9, 'b', 31, NULL)")"
    check "$label: before the sort the regular FK leaves the crossed key unchecked (it has a NULL)" "accepted" "$(v13_probe "$db" "INSERT INTO role_ref VALUES (9, 'b', NULL, 31)")"
    check "$label: before the sort the temporal FK accepts the intended key" "accepted" "$(v13_probe "$db" "INSERT INTO role_tref VALUES (9, 'a', 30, NULL, '[2021-01-01,2022-01-01)')")"
    check "$label: before the sort the temporal FK leaves the crossed key unchecked (it has a NULL)" "accepted" "$(v13_probe "$db" "INSERT INTO role_tref VALUES (9, 'a', NULL, 30, '[2021-01-01,2022-01-01)')")"
    # The tested sort: the unrelated statement, run by the user with following enabled.
    check "$label: the sorting statement runs" "" "$(q "$db" "$sorter" | grep '^ERROR')"
    check "$label: the $BASELINE_VERSION baseline sorted the XOR key catalog" "{establishment_id,kind,legal_unit_id}" \
        "$(q "$db" "SELECT column_names::text FROM sql_saga.unique_keys WHERE unique_key_name = 'unit_role_kind_valid'")"
    check "$label: before the update the regular FK accepts the intended key" "accepted" "$(v13_probe "$db" "INSERT INTO role_ref VALUES (9, 'b', 31, NULL)")"
    check "$label: before the update the regular FK leaves the crossed key unchecked (it has a NULL)" "accepted" "$(v13_probe "$db" "INSERT INTO role_ref VALUES (9, 'b', NULL, 31)")"
    check "$label: before the update the temporal FK accepts the intended key" "accepted" "$(v13_probe "$db" "INSERT INTO role_tref VALUES (9, 'a', 30, NULL, '[2021-01-01,2022-01-01)')")"
    FAILURE_CLASS="expected RED"
    v13_restart "$db"
    got=$(q "$db" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')
    check "$label: the update succeeds (no mispairing refusal for correctly paired FKs)" "" "$got"
    check "$label: reaches $NEW_VERSION" "$NEW_VERSION" "$(v13_version "$db")"
    check "$label: the XOR key catalog is in constraint order after the update" "{kind,legal_unit_id,establishment_id}" \
        "$(q "$db" "SELECT column_names::text FROM sql_saga.unique_keys WHERE unique_key_name = 'unit_role_kind_valid'")"
    check "$label: the native temporal FK still references the constraint order" \
        "FOREIGN KEY (r_kind, r_lu, r_est, PERIOD valid_range) REFERENCES unit_role(kind, legal_unit_id, establishment_id, PERIOD valid_range) DEFERRABLE" \
        "$(q "$db" "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = 'role_tref'::regclass AND conname = 'role_tref_fkey'")"
    check "$label: check_integrity passes after the update" "" "$(q "$db" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
    check "$label: the regular FK accepts the intended key after the update" "accepted" "$(v13_probe "$db" "INSERT INTO role_ref VALUES (9, 'b', 31, NULL)")"
    check "$label: the regular FK leaves the crossed key unchecked (it has a NULL) after the update" "accepted" "$(v13_probe "$db" "INSERT INTO role_ref VALUES (9, 'b', NULL, 31)")"
    check "$label: the temporal FK accepts the intended key after the update" "accepted" "$(v13_probe "$db" "INSERT INTO role_tref VALUES (9, 'a', 30, NULL, '[2021-01-01,2022-01-01)')")"
    check "$label: the temporal FK leaves the crossed key unchecked (it has a NULL) after the update" "accepted" "$(v13_probe "$db" "INSERT INTO role_tref VALUES (9, 'a', NULL, 30, '[2021-01-01,2022-01-01)')")"
    check "$label: deleting the parent of an unchecked reference is not refused after the update" "accepted" "$(v13_probe "$db" "DELETE FROM unit_role WHERE id = 1")"
    check "$label: unrelated DDL after the update keeps the constraint order" "{kind,legal_unit_id,establishment_id}" \
        "$(q "$db" "ALTER TABLE unit_role ADD COLUMN later text" | grep '^ERROR'; q "$db" "SELECT column_names::text FROM sql_saga.unique_keys WHERE unique_key_name = 'unit_role_kind_valid'")"
}
xor_presort_case alter "ALTER TABLE unit_role ADD COLUMN note text;"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    # (b) 1.0's rename_following also fires (and sorts) on GRANT/REVOKE.
    new_role "${PREFIX}_xorgrant"
    xor_presort_case grant10 "GRANT SELECT ON unit_role TO ${PREFIX}_xorgrant;"
fi

fi
# ---------------------------------------------------------------------------------------------
section "base table grant made before both managed views exist: the update keeps every role's reads" "expected RED"
# ---------------------------------------------------------------------------------------------
# Observed before the fix (1.3 review): on 1.0 a SELECT grant on the base table made
# before add_for_portion_of_view/add_current_view leaves derived ACL entries on the managed views, and 1.0's
# health_checks refused the update's own REVOKE ("cannot revoke SELECT directly from ...__current_valid").
# The core fixture grants after its views, so it never reached this. Maintained regression for that fix. No user-dependent object and no direct view GRANT here. Grants
# to PUBLIC (as Owl's setup) and to a dedicated role.
new_role "${PREFIX}_pregrant"
PG_DB=${PREFIX}_pregrant
v13_db "$PG_DB" "CREATE TABLE pg_base (id int NOT NULL, name text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('pg_base', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('pg_base', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'pg_base_id_valid');
INSERT INTO pg_base (id, name, valid_from, valid_until) VALUES (1, 'one', '2020-01-01', 'infinity');
GRANT SELECT ON pg_base TO PUBLIC;
GRANT SELECT ON pg_base TO ${PREFIX}_pregrant;
SELECT sql_saga.add_for_portion_of_view('pg_base');
SELECT sql_saga.add_current_view('pg_base');"
PG_READS_SQL="SELECT (SELECT count(*) FROM pg_base) || '|' || (SELECT count(*) FROM pg_base__for_portion_of_valid) || '|' || (SELECT count(*) FROM pg_base__current_valid)"
PG_BASE_ACL_SQL="SELECT coalesce(relacl::text, '') FROM pg_class WHERE oid = 'pg_base'::regclass"
FAILURE_CLASS=prerequisite
check "base grant before views: the $BASELINE_VERSION baseline has both managed views" "2" \
    "$(q "$PG_DB" "SELECT count(*) FROM sql_saga.updatable_view WHERE table_name = 'pg_base'")"
# Observed on the released builds: 1.1 and 1.2 let the role
# read the base and both views; released 1.0 refuses the for_portion_of view. After the update: base ACL
# unchanged and the 1.3 derived view access (role reads base and both views).
if [ "$BASELINE_VERSION" = 1.0 ]; then PG_READS_BEFORE="denied: permission denied for view pg_base__for_portion_of_valid"; else PG_READS_BEFORE="1|1|1"; fi
check "base grant before views: on $BASELINE_VERSION the role's reads are the released behaviour" "$PG_READS_BEFORE" "$(as_role "$PG_DB" ${PREFIX}_pregrant "$PG_READS_SQL")"
pg_base_acl_before=$(q "$PG_DB" "$PG_BASE_ACL_SQL")
FAILURE_CLASS="expected RED"
v13_restart "$PG_DB"
check "base grant before views: the update succeeds" "" "$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$PG_DB" 2>&1 | grep -m1 '^ERROR')"
check "base grant before views: reaches $NEW_VERSION" "$NEW_VERSION" "$(v13_version "$PG_DB")"
check "base grant before views: check_integrity passes after the update" "" "$(q "$PG_DB" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
check "base grant before views: after the update the role still reads the base and both views" "1|1|1" "$(as_role "$PG_DB" ${PREFIX}_pregrant "$PG_READS_SQL")"
check "base grant before views: the base table ACL is unchanged" "$pg_base_acl_before" "$(q "$PG_DB" "$PG_BASE_ACL_SQL")"

if version_lt "$BASELINE_VERSION" 1.3; then  # own-script stale view repair (1.1 and 1.2); not reachable from 1.3
# ---------------------------------------------------------------------------------------------
section "own-script stale view repair keeps the managed view's OID, grants, comment and user dependents" "expected RED"
# ---------------------------------------------------------------------------------------------
# Plan section 4 (c). The managed for_portion_of view lags an ADD COLUMN (1.1 and 1.2 do not follow it) and a
# user view depends on it. The 1.3 update repairs it in place: same OID, user view untouched, grants and
# comment kept, not left an extension member, no pg_init_privs. On 1.0 the frozen reconciler rebuilds every
# view: a clear refusal naming the dependent view, atomically, is accepted there.
new_role "${PREFIX}_viewer"
SV=${PREFIX}_staleview
# Fixture construction: the viewer gets SELECT on the base before the managed view exists (the managed view
# runs as the caller, so the base grant is what lets the viewer read through it). A direct grant on the managed
# view is added only on 1.1/1.2; released 1.0 refuses direct grants on managed views by design.
if [ "$BASELINE_VERSION" = 1.0 ]; then SV_VIEW_GRANT=""; else SV_VIEW_GRANT="GRANT SELECT ON sv_base__for_portion_of_valid TO ${PREFIX}_viewer;"; fi
v13_db "$SV" "CREATE TABLE sv_base (id int NOT NULL, name text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('sv_base', 'valid_range', 'valid', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('sv_base', ARRAY['id']::name[], 'valid', key_type => 'primary', unique_key_name => 'sv_base_id_valid');
GRANT SELECT ON sv_base TO ${PREFIX}_viewer;
SELECT sql_saga.add_for_portion_of_view('sv_base');
INSERT INTO sv_base (id, name, valid_from, valid_until) VALUES (1, 'one', '2024-01-01', 'infinity');
$SV_VIEW_GRANT
COMMENT ON VIEW sv_base__for_portion_of_valid IS 'site comment';
CREATE VIEW user_names AS SELECT id, name FROM sv_base__for_portion_of_valid;
GRANT SELECT ON user_names TO ${PREFIX}_viewer;
ALTER TABLE sv_base ADD COLUMN note text;"
SV_VIEW_SQL="SELECT c.oid || '|' || coalesce(c.relacl::text, '') || '|' || coalesce(obj_description(c.oid, 'pg_class'), '') FROM pg_class AS c WHERE c.oid = 'sv_base__for_portion_of_valid'::regclass"
SV_USER_SQL="SELECT 'user_names'::regclass::oid || '|' || pg_get_viewdef('user_names'::regclass) || '|' || coalesce((SELECT relacl::text FROM pg_class WHERE oid = 'user_names'::regclass), '')"
SV_COLS_SQL="SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'sv_base__for_portion_of_valid'::regclass AND attnum > 0 AND NOT attisdropped"
SV_MEMBER_SQL="SELECT (SELECT count(*) FROM pg_depend WHERE deptype = 'e' AND ((classid = 'pg_class'::regclass AND objid IN ('sv_base__for_portion_of_valid'::regclass, 'user_names'::regclass)) OR (classid = 'pg_type'::regclass AND objid IN (SELECT reltype FROM pg_class WHERE oid IN ('sv_base__for_portion_of_valid'::regclass, 'user_names'::regclass))))) || '|' || (SELECT count(*) FROM pg_init_privs WHERE classoid = 'pg_class'::regclass AND objoid IN ('sv_base__for_portion_of_valid'::regclass, 'user_names'::regclass))"
FAILURE_CLASS=prerequisite
check "stale view: the $BASELINE_VERSION managed view lags the added column" "id,name,valid_range,valid_from,valid_until" "$(q "$SV" "$SV_COLS_SQL")"
sv_view_before=$(q "$SV" "$SV_VIEW_SQL"); sv_user_before=$(q "$SV" "$SV_USER_SQL")
sv_state_before="$(ext_snapshot "$SV" | md5)$(dump_schema "$SV" | md5)"
FAILURE_CLASS="expected RED"
v13_restart "$SV"
out=$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$SV" 2>&1)
sv_err=$(printf '%s\n' "$out" | grep -m1 '^ERROR')
if [ "$BASELINE_VERSION" = 1.0 ] && [ -n "$sv_err" ]; then
    case "$sv_err" in
        *user_names*) ok "stale view (1.0): the update refuses naming the dependent user view" ;;
        *) fail "stale view (1.0): the update refused, but not naming the dependent view user_names: $sv_err" ;;
    esac
    check "stale view (1.0): refusal leaves extversion 1.0" "1.0" "$(v13_version "$SV")"
    check "stale view (1.0): refusal is atomic" "$sv_state_before" "$(ext_snapshot "$SV" | md5)$(dump_schema "$SV" | md5)"
else
    check "stale view: the update succeeds" "" "$sv_err"
    check "stale view: reaches $NEW_VERSION" "$NEW_VERSION" "$(v13_version "$SV")"
    check "stale view: the managed view exposes the added column" "id,name,valid_range,valid_from,valid_until,note" "$(q "$SV" "$SV_COLS_SQL")"
    check "stale view: the managed view keeps its OID, grants and comment" "$sv_view_before" "$(q "$SV" "$SV_VIEW_SQL")"
    check "stale view: the user view keeps its OID, definition and grants" "$sv_user_before" "$(q "$SV" "$SV_USER_SQL")"
    check "stale view: neither view (nor its row type) is an extension member, no pg_init_privs rows" "0|0" "$(q "$SV" "$SV_MEMBER_SQL")"
    check "stale view: check_integrity passes after the update" "" "$(q "$SV" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
    check "stale view: no pending rebuild row is left" "0" \
        "$(q "$SV" "SELECT CASE WHEN to_regclass('sql_saga.__internal_updatable_view_pending') IS NULL THEN 'missing' ELSE (SELECT count(*)::text FROM sql_saga.__internal_updatable_view_pending) END")"
    check "stale view: pg_dump emits both views" "2" \
        "$(dump_schema "$SV" | grep -cE '^CREATE VIEW public\.(sv_base__for_portion_of_valid|user_names) ')"
    check "stale view: the viewer reads through the user view" "1" "$(as_role "$SV" ${PREFIX}_viewer "SELECT count(*) FROM user_names")"
fi

fi
# ---------------------------------------------------------------------------------------------
section "sql_saga_rename_following state: ALWAYS and REPLICA are kept, DISABLED is refused atomically" "expected RED"
# ---------------------------------------------------------------------------------------------
# Plan section 2 step 4 (e). The update disables rename_following for its own duration and must put back the
# recorded state exactly; a disabled trigger is never enabled behind the user's back: the final integrity gate
# refuses with check_integrity's repair, and nothing changes.
for state in ALWAYS REPLICA DISABLE; do
    case $state in ALWAYS) code=A ;; REPLICA) code=R ;; DISABLE) code=D ;; esac
    # Fixture construction: database names are lowercase (unquoted in new_db); the event mode stays A/R/D.
    db=${PREFIX}_evt_$(printf '%s' "$code" | tr 'ARD' 'ard')
    if [ $state = DISABLE ]; then stmt="ALTER EVENT TRIGGER sql_saga_rename_following DISABLE;"; else stmt="ALTER EVENT TRIGGER sql_saga_rename_following ENABLE $state;"; fi
    v13_db "$db" "CREATE TABLE evt_t (id int NOT NULL, valid_range daterange NOT NULL);
SELECT sql_saga.add_era('evt_t', 'valid_range', 'valid');
SELECT sql_saga.add_unique_key('evt_t', ARRAY['id']::name[], 'valid', key_type => 'primary');
$stmt"
    EVT_SQL="SELECT evtenabled FROM pg_event_trigger WHERE evtname = 'sql_saga_rename_following'"
    FAILURE_CLASS=prerequisite
    check "event trigger $state: the $BASELINE_VERSION fixture holds evtenabled $code" "$code" "$(q "$db" "$EVT_SQL")"
    FAILURE_CLASS="expected RED"
    v13_restart "$db"
    before="$(ext_snapshot "$db" | md5)$(dump_schema "$db" | md5)"
    out=$(printf "ALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | psql -X -q -d "$db" 2>&1)
    if [ $state = DISABLE ]; then
        check "event trigger DISABLED: the final gate refuses with check_integrity's repair" \
            'ERROR:  sql_saga: integrity violation for event trigger "sql_saga_rename_following": event trigger is disabled; repair with ALTER EVENT TRIGGER sql_saga_rename_following ENABLE' \
            "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
        check "event trigger DISABLED: refusal leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" "$(v13_version "$db")"
        check "event trigger DISABLED: still disabled (never silently enabled)" "D" "$(q "$db" "$EVT_SQL")"
        check "event trigger DISABLED: refusal is atomic" "$before" "$(ext_snapshot "$db" | md5)$(dump_schema "$db" | md5)"
        q "$db" "ALTER EVENT TRIGGER sql_saga_rename_following ENABLE" >/dev/null
        check "event trigger DISABLED: the update succeeds after the named repair" "" "$(q "$db" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
        check "event trigger DISABLED: repaired state is O after the update" "O" "$(q "$db" "$EVT_SQL")"
    else
        check "event trigger $state: the update succeeds" "" "$(printf '%s\n' "$out" | grep -m1 '^ERROR')"
        check "event trigger $state: reaches $NEW_VERSION" "$NEW_VERSION" "$(v13_version "$db")"
        check "event trigger $state: evtenabled $code is restored" "$code" "$(q "$db" "$EVT_SQL")"
        check "event trigger $state: check_integrity passes after the update" "" "$(q "$db" "SELECT sql_saga.check_integrity()" | grep '^ERROR')"
    fi
done

# ---------------------------------------------------------------------------------------------
section "custom ACL on an unchanged public routine survives; hardened private helpers equal a fresh install" "expected RED"
# ---------------------------------------------------------------------------------------------
# No global GRANT replay: a site that revoked PUBLIC from for_portion_of_trigger() (same signature in every
# release) and granted one role keeps exactly that. And on a hardened database (default privileges revoke
# PUBLIC) the upgraded routine ACL set, private helpers included, equals a fresh hardened install.
new_role "${PREFIX}_fpo"
FPO="sql_saga.for_portion_of_trigger()"
ROUTINE_ACL_SQL="SELECT string_agg(p.oid::regprocedure::text || '=' || coalesce((SELECT string_agg(CASE WHEN a.grantee = 0 THEN 'PUBLIC' WHEN a.grantee = p.proowner THEN 'owner' ELSE a.grantee::regrole::text END || CASE WHEN a.is_grantable THEN '*' ELSE '' END, ',' ORDER BY 1)
    FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) AS a WHERE a.privilege_type = 'EXECUTE'), ''), E'\n' ORDER BY p.oid::regprocedure::text COLLATE \"C\")
FROM pg_proc AS p JOIN pg_depend AS d ON (d.classid, d.objid, d.deptype) = ('pg_proc'::regclass, p.oid, 'e')
WHERE d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'sql_saga')"
ACL_DB=${PREFIX}_acl_fpo
v13_db "$ACL_DB" "REVOKE EXECUTE ON FUNCTION $FPO FROM PUBLIC;
GRANT EXECUTE ON FUNCTION $FPO TO ${PREFIX}_fpo;"
fpo_before=$(asv_acl "$ACL_DB" "$FPO")
v13_restart "$ACL_DB"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    # 1.0: refused; the owner normalizes the fixture's exact change, updates and replays it outside the extension,
    # in one transaction (explicit statements, no CASCADE).
    acl10_refusal "$ACL_DB" "custom routine ACL (1.0)" "$FPO"
    check "custom routine ACL: the update succeeds" "" "$(printf 'BEGIN;
REVOKE EXECUTE ON FUNCTION %s FROM %s;
GRANT EXECUTE ON FUNCTION %s TO PUBLIC;
ALTER EXTENSION sql_saga UPDATE TO '\''%s'\'';
REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC;
GRANT EXECUTE ON FUNCTION %s TO %s;
COMMIT;\n' "$FPO" "${PREFIX}_fpo" "$FPO" "$NEW_VERSION" "$FPO" "$FPO" "${PREFIX}_fpo" | sql "$ACL_DB" | grep -m1 '^ERROR')"
else
check "custom routine ACL: the update succeeds" "" "$(q "$ACL_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
fi
check "custom routine ACL: reaches $NEW_VERSION" "$NEW_VERSION" "$(v13_version "$ACL_DB")"
check "custom routine ACL: for_portion_of_trigger keeps exactly the site's grants (no PUBLIC replay)" "$fpo_before" "$(asv_acl "$ACL_DB" "$FPO")"
check "custom routine ACL: pg_dump still repeats the site's change" "1" \
    "$(dump_schema "$ACL_DB" | grep -c "^REVOKE ALL ON FUNCTION sql_saga.for_portion_of_trigger() FROM PUBLIC;")"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    # 1.0 site ACL with a grant-option holder and its leaf grantee: refused, then normalized leaf first (as the
    # grantor), updated and replayed in one transaction; the exact ACL survives a real dump and restore.
    new_role "${PREFIX}_fpo_leaf"
    ACL_X=${PREFIX}_acl_fpo_x
    v13_db "$ACL_X" "REVOKE EXECUTE ON FUNCTION $FPO FROM PUBLIC;
GRANT EXECUTE ON FUNCTION $FPO TO ${PREFIX}_fpo WITH GRANT OPTION;
SET ROLE ${PREFIX}_fpo;
GRANT EXECUTE ON FUNCTION $FPO TO ${PREFIX}_fpo_leaf;
RESET ROLE;"
    fpo_x_before=$(q "$ACL_X" "SELECT proacl::text FROM pg_proc WHERE oid = '$FPO'::regprocedure")
    v13_restart "$ACL_X"
    acl10_refusal "$ACL_X" "custom routine ACL with grant option (1.0)" "$FPO"
    check "custom routine ACL with grant option (1.0): normalize, update and replay in one transaction" "" "$(printf 'BEGIN;
SET ROLE %s;
REVOKE EXECUTE ON FUNCTION %s FROM %s;
RESET ROLE;
REVOKE EXECUTE ON FUNCTION %s FROM %s;
GRANT EXECUTE ON FUNCTION %s TO PUBLIC;
ALTER EXTENSION sql_saga UPDATE TO '\''%s'\'';
REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC;
GRANT EXECUTE ON FUNCTION %s TO %s WITH GRANT OPTION;
SET ROLE %s;
GRANT EXECUTE ON FUNCTION %s TO %s;
RESET ROLE;
COMMIT;\n' "${PREFIX}_fpo" "$FPO" "${PREFIX}_fpo_leaf" "$FPO" "${PREFIX}_fpo" "$FPO" "$NEW_VERSION" "$FPO" "$FPO" "${PREFIX}_fpo" "${PREFIX}_fpo" "$FPO" "${PREFIX}_fpo_leaf" | sql "$ACL_X" | grep -m1 '^ERROR')"
    check "custom routine ACL with grant option (1.0): reaches $NEW_VERSION" "$NEW_VERSION" "$(v13_version "$ACL_X")"
    check "custom routine ACL with grant option (1.0): the exact ACL (holder X*, leaf granted by it) is kept" "$fpo_x_before" \
        "$(q "$ACL_X" "SELECT proacl::text FROM pg_proc WHERE oid = '$FPO'::regprocedure")"
    check "custom routine ACL with grant option (1.0): the site ACL is a user delta, not an initial privilege" "0" \
        "$(q "$ACL_X" "SELECT count(*) FROM pg_init_privs AS i, aclexplode(i.initprivs) AS a WHERE i.objoid = '$FPO'::regprocedure AND i.classoid = 'pg_proc'::regclass AND a.grantee IN ('${PREFIX}_fpo'::regrole, '${PREFIX}_fpo_leaf'::regrole)")"
    if pg_dump -Fc -d "$ACL_X" -f "$WORK/acl_x.dump" 2>>"$LOG"; then
        ACL_XR=${PREFIX}_acl_fpo_x_rt
        new_db "$ACL_XR" "$EXT_ROOT"
        if pg_restore --exit-on-error -d "$ACL_XR" "$WORK/acl_x.dump" >"$WORK/acl_x.restore.log" 2>&1; then
            check "custom routine ACL with grant option (1.0): the restored database has the exact ACL" "$fpo_x_before" \
                "$(q "$ACL_XR" "SELECT proacl::text FROM pg_proc WHERE oid = '$FPO'::regprocedure")"
        else
            fail "custom routine ACL with grant option (1.0): restore failed: $(grep -m1 -E 'ERROR|error:' "$WORK/acl_x.restore.log")"
        fi
    else
        fail "custom routine ACL with grant option (1.0): pg_dump failed"
    fi
fi
HARDU=${PREFIX}_hard_up
new_db "$HARDU" "$EXT_ROOT" "$OLD_LIB"
out=$(printf "SET client_min_messages = warning;\nALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n" "$BASELINE_VERSION" | sql "$HARDU")
printf '%s\n' "$out" | grep -q '^ERROR' && die "hardened upgrade fixture: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
v13_restart "$HARDU"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    acl10_refusal "$HARDU" "hardened routines (1.0)" "sql_saga.for_portion_of_trigger()"
    check "hardened routines: the update succeeds" "" \
        "$(printf 'BEGIN;\n%s\nALTER EXTENSION sql_saga UPDATE TO '\''%s'\'';\nCOMMIT;\n' "$(canon10_grants)" "$NEW_VERSION" | sql "$HARDU" | grep -m1 '^ERROR')"
else
check "hardened routines: the update succeeds" "" "$(q "$HARDU" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^ERROR')"
fi
HARDF=${PREFIX}_hard_fresh
new_db "$HARDF" "$EXT_ROOT"
out=$(printf "SET client_min_messages = warning;\nALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n" "$NEW_VERSION" | sql "$HARDF")
if printf '%s\n' "$out" | grep -q '^ERROR'; then
    fail "hardened routines: fresh hardened $NEW_VERSION install failed: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
else
    # Full transport (q keeps only the first line of the aggregated inventory).
    printf '%s;\n' "$ROUTINE_ACL_SQL" | sql "$HARDF" >"$WORK/hard_fresh.acl"; printf '%s;\n' "$ROUTINE_ACL_SQL" | sql "$HARDU" >"$WORK/hard_up.acl"
    if diff -u "$WORK/hard_fresh.acl" "$WORK/hard_up.acl" >"$WORK/hard_acl.diff"; then ok "hardened routines: every sql_saga routine's EXECUTE set equals a fresh hardened install"
    else fail "hardened routines: EXECUTE sets differ from a fresh hardened install ($(grep -c '^[-+][^-+]' "$WORK/hard_acl.diff") lines, $WORK/hard_acl.diff)"; fi
    # Explicit deny, by name: every private __internal routine executable by PUBLIC after the update is
    # one a fresh hardened install also opens deliberately (none new), and every private routine new in
    # $NEW_VERSION (absent from the baseline) is closed to PUBLIC.
    grep '^sql_saga\.__internal' "$WORK/hard_fresh.acl" | grep -E '=([^=]*,)?PUBLIC\*?(,|$)' | sed 's/=.*//' | LC_ALL=C sort >"$WORK/hard_fresh.public"
    grep '^sql_saga\.__internal' "$WORK/hard_up.acl" | grep -E '=([^=]*,)?PUBLIC\*?(,|$)' | sed 's/=.*//' | LC_ALL=C sort >"$WORK/hard_up.public"
    check "hardened routines: PUBLIC-executable private helpers after the update are exactly a fresh install's (by name)" \
        "$(paste -sd' ' - <"$WORK/hard_fresh.public")" "$(paste -sd' ' - <"$WORK/hard_up.public")"
    HARDB=${PREFIX}_hard_base
    new_db "$HARDB" "$EXT_ROOT" "$OLD_LIB"
    printf "SET client_min_messages = warning;\nALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n" "$BASELINE_VERSION" | sql "$HARDB" >/dev/null
    printf '%s;\n' "$ROUTINE_ACL_SQL" | sql "$HARDB" | sed 's/=.*//' | LC_ALL=C sort >"$WORK/hard_base.names"
    # The listed new 1.3 private pairing helpers: they must exist and be closed to PUBLIC (grant option included).
    for helper in "sql_saga.__internal_foreign_key_mispairing(name)" "sql_saga.__internal_foreign_key_mispairing_report(name)"; do
        check "hardened routines: listed private helper $helper exists after the update and denies PUBLIC" "exists|denied" \
            "$(q "$HARDU" "SELECT CASE WHEN to_regprocedure('$helper') IS NULL THEN 'missing' ELSE 'exists|' || CASE WHEN EXISTS (SELECT FROM pg_proc AS p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) AS a WHERE p.oid = to_regprocedure('$helper') AND a.grantee = 0 AND a.privilege_type = 'EXECUTE') THEN 'public' ELSE 'denied' END END")"
    done
    # Fixed allowlist: private helpers new since the baseline that are PUBLIC by reviewed design (sql/117
    # integrity_v11_public_function: the two 1.3 current-view clock helpers, the 1.16 column defaults helper of both
    # temporal_merge planners (hug 4e3hxk), and on 1.0 the seven 1.1 history helpers). Any other new PUBLIC private
    # helper fails.
    NEW_PUBLIC_HELPERS="sql_saga.__internal_current_view_clock(oid)
sql_saga.__internal_current_view_now(oid,regtype)"
    if ! version_lt "$NEW_VERSION" 1.16 && version_lt "$BASELINE_VERSION" 1.16; then NEW_PUBLIC_HELPERS="$NEW_PUBLIC_HELPERS
sql_saga.__internal_column_defaults(oid,text[])"; fi
    if ! version_lt "$NEW_VERSION" 1.17 && version_lt "$BASELINE_VERSION" 1.17; then NEW_PUBLIC_HELPERS="$NEW_PUBLIC_HELPERS
sql_saga.__internal_column_default(oid,text,anyelement)"; fi
    [ "$BASELINE_VERSION" = 1.0 ] && NEW_PUBLIC_HELPERS="$NEW_PUBLIC_HELPERS
sql_saga.__internal_deny_history(oid)
sql_saga.__internal_history_copy_name(name)
sql_saga.__internal_history_policies_synchronized(oid,oid)
sql_saga.__internal_history_policy_copies(oid)
sql_saga.__internal_history_policy_drift(oid,oid)
sql_saga.__internal_installation_token()
sql_saga.__internal_is_managed_history_policy(name)"
    printf '%s\n' "$NEW_PUBLIC_HELPERS" | LC_ALL=C sort >"$WORK/new_public_helpers.allowed"
    check "hardened routines: no private helper new in $NEW_VERSION is executable by PUBLIC (beyond the fixed reviewed allowlist)" "" \
        "$(grep '^sql_saga\.__internal' "$WORK/hard_up.acl" | grep -E '=([^=]*,)?PUBLIC\*?(,|$)' | sed 's/=.*//' | LC_ALL=C sort | LC_ALL=C comm -23 - "$WORK/hard_base.names" | LC_ALL=C comm -23 - "$WORK/new_public_helpers.allowed" | paste -sd' ' -)"
fi

# ---------------------------------------------------------------------------------------------
# A released 1.4 view must adopt the new protocol without recreation or ACL replay.
if [ "$BASELINE_VERSION" = 1.4 ] && ! version_lt "$NEW_VERSION" 1.5; then
    section "existing 1.4 view adopts portion deletion" "expected RED"
    PORTION_DB=${PREFIX}_portion_delete
    v13_db "$PORTION_DB" "CREATE TABLE portion_upgrade (id integer, payload text, valid_range daterange, valid_from date, valid_until date);
SELECT sql_saga.add_era('portion_upgrade', 'valid_range');
SELECT sql_saga.add_unique_key('portion_upgrade', ARRAY['id']);
SELECT sql_saga.add_for_portion_of_view('portion_upgrade'::regclass);
INSERT INTO portion_upgrade VALUES (611, 'preserved', '[2024-01-01,infinity)', '2024-01-01', 'infinity');
REVOKE EXECUTE ON FUNCTION sql_saga.for_portion_of_trigger() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION sql_saga.for_portion_of_trigger() TO ${PREFIX}_fpo;"
    portion_identity_sql="SELECT p.oid::text || '|' || p.proacl::text || '|' || 'portion_upgrade__for_portion_of_valid'::regclass::oid FROM pg_proc AS p WHERE p.oid = 'sql_saga.for_portion_of_trigger()'::regprocedure"
    portion_before=$(q "$PORTION_DB" "$portion_identity_sql")
    portion_definition=$(q "$PORTION_DB" "SELECT md5(pg_get_functiondef('sql_saga.for_portion_of_trigger()'::regprocedure))")
    portion_rows_sql="SELECT string_agg(id || ':' || payload || ':' || valid_range::text, ',' ORDER BY valid_range) FROM portion_upgrade"
    portion_rows_before=$(q "$PORTION_DB" "$portion_rows_sql")
    v13_restart "$PORTION_DB"
    portion_delete_sql="UPDATE portion_upgrade__for_portion_of_valid SET id = NULL, valid_from = '2026-03-01', valid_until = '2026-06-01' WHERE id = 611;"
    portion_expected='611:preserved:[2024-01-01,2026-03-01),611:preserved:[2026-06-01,infinity)'
    check "existing view: rollback rehearsal upgrades, deletes exact slice and passes integrity" "$portion_expected" \
        "$(q "$PORTION_DB" "BEGIN; ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'; $portion_delete_sql SELECT sql_saga.check_integrity(); $portion_rows_sql; ROLLBACK;")"
    check "existing view: rehearsal restores released version" "1.4" "$(v13_version "$PORTION_DB")"
    check "existing view: rehearsal restores rows" "$portion_rows_before" "$(q "$PORTION_DB" "$portion_rows_sql")"
    check "existing view: rehearsal restores routine definition" "$portion_definition" "$(q "$PORTION_DB" "SELECT md5(pg_get_functiondef('sql_saga.for_portion_of_trigger()'::regprocedure))")"
    check "existing view: committed upgrade succeeds" "" "$(q "$PORTION_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "existing view: upgrade preserves trigger routine OID, site ACL and view OID" "$portion_before" "$(q "$PORTION_DB" "$portion_identity_sql")"
    check "existing view: upgrade does not rewrite data" "$portion_rows_before" "$(q "$PORTION_DB" "$portion_rows_sql")"
    check "existing view: NULL identity deletes slice with OLD identity and payload" "$portion_expected" "$(q "$PORTION_DB" "$portion_delete_sql $portion_rows_sql")"
    assert_integrity "$PORTION_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.6: every existing for_portion_of view gets its statement-level apply trigger in place (same view OID,
# grants, data and user triggers), and a multi-row statement through it is then applied as one batch.
if ! version_lt "$NEW_VERSION" 1.6 && ! version_lt "$BASELINE_VERSION" 1.3; then
    section "existing $BASELINE_VERSION view gets its 1.6 apply trigger" "expected RED"
    BATCH_DB=${PREFIX}_view_batch
    v13_db "$BATCH_DB" "CREATE TABLE batch_upgrade (id integer, payload text, valid_range daterange, valid_from date, valid_until date);
SELECT sql_saga.add_era('batch_upgrade', 'valid_range');
SELECT sql_saga.add_unique_key('batch_upgrade', ARRAY['id']);
SELECT sql_saga.add_for_portion_of_view('batch_upgrade'::regclass);
INSERT INTO batch_upgrade (id, payload, valid_from, valid_until) SELECT g, 'p' || g, '2024-01-01', 'infinity' FROM generate_series(1, 3) AS g;
GRANT SELECT, UPDATE ON batch_upgrade__for_portion_of_valid TO ${PREFIX}_fpo;
CREATE FUNCTION batch_upgrade_audit() RETURNS trigger LANGUAGE plpgsql AS \$f\$ BEGIN RETURN NULL; END \$f\$;
CREATE TRIGGER user_audit AFTER UPDATE ON batch_upgrade__for_portion_of_valid FOR EACH STATEMENT EXECUTE FUNCTION batch_upgrade_audit();"
    batch_identity_sql="SELECT c.oid::text || '|' || coalesce(c.relacl::text, '') || '|' || (SELECT string_agg(t.tgname || ':' || t.oid, ',' ORDER BY t.tgname) FROM pg_trigger AS t WHERE t.tgrelid = c.oid AND t.tgname <> 'for_portion_of_valid_apply') FROM pg_class AS c WHERE c.oid = 'batch_upgrade__for_portion_of_valid'::regclass"
    batch_before=$(q "$BATCH_DB" "$batch_identity_sql")
    batch_rows_sql="SELECT string_agg(id || ':' || payload || ':' || valid_range::text, ',' ORDER BY id, valid_range) FROM batch_upgrade"
    batch_rows_before=$(q "$BATCH_DB" "$batch_rows_sql")
    v13_restart "$BATCH_DB"
    check "existing view: committed upgrade succeeds" "" "$(q "$BATCH_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "existing view: apply trigger created as a fresh install creates it" "for_portion_of_valid_apply|16|sql_saga.for_portion_of_apply_trigger()" \
        "$(q "$BATCH_DB" "SELECT t.tgname || '|' || t.tgtype || '|' || t.tgfoid::regprocedure FROM pg_trigger AS t WHERE t.tgrelid = 'batch_upgrade__for_portion_of_valid'::regclass AND t.tgfoid = 'sql_saga.for_portion_of_apply_trigger()'::regprocedure")"
    check "existing view: view OID, grants and other triggers preserved" "$batch_before" "$(q "$BATCH_DB" "$batch_identity_sql")"
    check "existing view: upgrade does not rewrite data" "$batch_rows_before" "$(q "$BATCH_DB" "$batch_rows_sql")"
    check "existing view: one statement changes every matched row" \
        "1:p1:[2024-01-01,2026-03-01),1:new:[2026-03-01,2026-06-01),1:p1:[2026-06-01,infinity),2:p2:[2024-01-01,2026-03-01),2:new:[2026-03-01,2026-06-01),2:p2:[2026-06-01,infinity),3:p3:[2024-01-01,infinity)" \
        "$(q "$BATCH_DB" "UPDATE batch_upgrade__for_portion_of_valid SET payload = 'new', valid_from = '2026-03-01', valid_until = '2026-06-01' WHERE id IN (1, 2); $batch_rows_sql")"
    assert_integrity "$BATCH_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.7: every existing current view gets its statement-level apply trigger in place (same view OID, grants,
# data and user triggers), and a multi-row INSERT through it is then applied as one batch.
if ! version_lt "$NEW_VERSION" 1.7 && ! version_lt "$BASELINE_VERSION" 1.3; then
    section "existing $BASELINE_VERSION current view gets its 1.7 apply trigger" "expected RED"
    CV_BATCH_DB=${PREFIX}_cv_batch
    v13_db "$CV_BATCH_DB" "CREATE TABLE cv_batch_upgrade (id integer, payload text, valid_range daterange, valid_from date, valid_until date);
SELECT sql_saga.add_era('cv_batch_upgrade', 'valid_range');
SELECT sql_saga.add_unique_key('cv_batch_upgrade', ARRAY['id']);
SELECT sql_saga.add_current_view('cv_batch_upgrade'::regclass);
INSERT INTO cv_batch_upgrade (id, payload, valid_from, valid_until) SELECT g, 'p' || g, '2024-01-01', 'infinity' FROM generate_series(1, 2) AS g;
GRANT SELECT, INSERT ON cv_batch_upgrade__current_valid TO ${PREFIX}_fpo;
CREATE FUNCTION cv_batch_upgrade_audit() RETURNS trigger LANGUAGE plpgsql AS \$f\$ BEGIN RETURN NULL; END \$f\$;
CREATE TRIGGER user_audit AFTER INSERT ON cv_batch_upgrade__current_valid FOR EACH STATEMENT EXECUTE FUNCTION cv_batch_upgrade_audit();"
    cv_batch_identity_sql="SELECT c.oid::text || '|' || coalesce(c.relacl::text, '') || '|' || (SELECT string_agg(t.tgname || ':' || t.oid, ',' ORDER BY t.tgname) FROM pg_trigger AS t WHERE t.tgrelid = c.oid AND t.tgname <> 'current_valid_apply') FROM pg_class AS c WHERE c.oid = 'cv_batch_upgrade__current_valid'::regclass"
    cv_batch_before=$(q "$CV_BATCH_DB" "$cv_batch_identity_sql")
    cv_batch_rows_sql="SELECT string_agg(id || ':' || payload || ':' || valid_range::text, ',' ORDER BY id, valid_range) FROM cv_batch_upgrade"
    cv_batch_rows_before=$(q "$CV_BATCH_DB" "$cv_batch_rows_sql")
    v13_restart "$CV_BATCH_DB"
    check "existing current view: committed upgrade succeeds" "" "$(q "$CV_BATCH_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "existing current view: apply trigger created as a fresh install creates it" "current_valid_apply|4|sql_saga.current_view_apply_trigger()" \
        "$(q "$CV_BATCH_DB" "SELECT t.tgname || '|' || t.tgtype || '|' || t.tgfoid::regprocedure FROM pg_trigger AS t WHERE t.tgrelid = 'cv_batch_upgrade__current_valid'::regclass AND t.tgfoid = 'sql_saga.current_view_apply_trigger()'::regprocedure")"
    check "existing current view: view OID, grants and other triggers preserved" "$cv_batch_before" "$(q "$CV_BATCH_DB" "$cv_batch_identity_sql")"
    check "existing current view: upgrade does not rewrite data" "$cv_batch_rows_before" "$(q "$CV_BATCH_DB" "$cv_batch_rows_sql")"
    check "existing current view: one INSERT applies every row from today" \
        "1:p1:[2024-01-01,today),1:new:[today,infinity),2:p2:[2024-01-01,infinity),5:second:[today,infinity),6:n6:[today,infinity)" \
        "$(q "$CV_BATCH_DB" "INSERT INTO cv_batch_upgrade__current_valid (id, payload) VALUES (1, 'new'), (5, 'first'), (5, 'second'), (6, 'n6'); SELECT replace(string_agg(id || ':' || payload || ':' || valid_range::text, ',' ORDER BY id, valid_range), current_date::text, 'today') FROM cv_batch_upgrade")"
    assert_integrity "$CV_BATCH_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.8: sql_saga.era loses the never-written audit_schema_name and audit_table_name (catalog_format 1.8). The update
# refuses hand-written values in them and an unlogged history table, and changes nothing until both are fixed.
if ! version_lt "$NEW_VERSION" 1.8 && ! version_lt "$BASELINE_VERSION" 1.1 && version_lt "$BASELINE_VERSION" 1.8; then
    section "$BASELINE_VERSION era audit columns and history persistence on the way to $NEW_VERSION" "expected RED"
    AUDIT_DB=${PREFIX}_audit18
    v13_db "$AUDIT_DB" "CREATE TABLE au (id integer, valid_range daterange);
SELECT sql_saga.add_era('au', 'valid_range', 'valid');
CREATE TABLE ah (id integer, payload text);
SELECT sql_saga.add_system_versioning('ah');
INSERT INTO ah VALUES (1, 'a');
UPDATE ah SET payload = 'b';"
    v13_restart "$AUDIT_DB"
    audit_cols_sql="SELECT coalesce(string_agg(attname, ',' ORDER BY attname), '-') FROM pg_attribute WHERE attrelid = 'sql_saga.era'::regclass AND attname LIKE 'audit%' AND NOT attisdropped"
    check "$BASELINE_VERSION era has both audit columns" "audit_schema_name,audit_table_name" "$(q "$AUDIT_DB" "$audit_cols_sql")"
    q "$AUDIT_DB" "UPDATE sql_saga.era SET audit_table_name = 'by_hand' WHERE table_name = 'au'" >/dev/null
    check "hand-written audit value: update refused, names the column" \
        "ERROR:  sql_saga: 1 rows of sql_saga.era have audit_schema_name or audit_table_name set; sql_saga never writes them" \
        "$(q "$AUDIT_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "hand-written audit value: extension still $BASELINE_VERSION" "$BASELINE_VERSION|audit_schema_name,audit_table_name" \
        "$(q "$AUDIT_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")|$(q "$AUDIT_DB" "$audit_cols_sql")"
    q "$AUDIT_DB" "UPDATE sql_saga.era SET audit_table_name = NULL" >/dev/null
    # An unlogged history table can only arise with event triggers bypassed.
    q "$AUDIT_DB" "SET session_replication_role = replica; ALTER TABLE ah_history SET UNLOGGED" >/dev/null
    check "unlogged history table: update refused with the repair" \
        'ERROR:  sql_saga: integrity violation for system-versioned table "public.ah": history table "public.ah_history" is not persistent; repair with ALTER TABLE public.ah_history SET LOGGED' \
        "$(q "$AUDIT_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "unlogged history table: extension still $BASELINE_VERSION" "$BASELINE_VERSION" "$(q "$AUDIT_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    q "$AUDIT_DB" "ALTER TABLE ah_history SET LOGGED" >/dev/null
    check "after both repairs the update succeeds" "" "$(q "$AUDIT_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "audit columns dropped, every era row at catalog_format $NEW_CATALOG_FORMAT" "-|$NEW_CATALOG_FORMAT" \
        "$(q "$AUDIT_DB" "$audit_cols_sql")|$(q "$AUDIT_DB" "SELECT string_agg(DISTINCT catalog_format, ',') FROM sql_saga.era")"
    check "history data preserved" "a|b" "$(q "$AUDIT_DB" "SELECT string_agg(payload, '|' ORDER BY payload) FROM (SELECT payload FROM ah_history UNION ALL SELECT payload FROM ah) AS s")"
    check "after 1.8, SET UNLOGGED on a history table is refused" \
        'ERROR:  history table "public.ah_history" must remain persistent because it is used in SYSTEM VERSIONING for table "public.ah"' \
        "$(q "$AUDIT_DB" "ALTER TABLE ah_history SET UNLOGGED" | grep -m1 '^ERROR')"
    assert_integrity "$AUDIT_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.9: sql_saga.era gains provenance_columns (catalog_format 1.9) and add_era a trailing provenance_columns argument.
# The update replaces add_era's signature, so it refuses EXECUTE privileges it cannot carry over (a revoke from PUBLIC
# here), names the statements that carry them, and changes nothing; after it, provenance works on existing eras.
if ! version_lt "$NEW_VERSION" 1.9 && version_lt "$BASELINE_VERSION" 1.9; then
    section "$BASELINE_VERSION eras gain provenance columns on the way to $NEW_VERSION" "expected RED"
    PROV_DB=${PREFIX}_prov19
    ADD_ERA_13="sql_saga.add_era(regclass, name, name, boolean, name, name, name, boolean, boolean, boolean, regtype, name, name[])"
    ADD_ERA_14="sql_saga.add_era(regclass,name,name,boolean,name,name,name,boolean,boolean,boolean,regtype,name,name[],name[])"
    v13_db "$PROV_DB" "CREATE FUNCTION pv_who() RETURNS text LANGUAGE sql STABLE AS \$f\$ SELECT current_user::text \$f\$;
CREATE TABLE pv (id integer, payload text, edit_by text NOT NULL DEFAULT pv_who(), valid_range daterange, valid_from date, valid_until date);
SELECT sql_saga.add_era('pv', 'valid_range', 'valid', ephemeral_columns => ARRAY['edit_by']::name[]);
SELECT sql_saga.add_unique_key('pv', ARRAY['id']);
INSERT INTO pv (id, payload, edit_by, valid_from, valid_until) VALUES (1, 'old', 'before_upgrade', '2024-01-01', 'infinity');
REVOKE EXECUTE ON FUNCTION $ADD_ERA_13 FROM PUBLIC;"
    v13_restart "$PROV_DB"
    prov_cols_sql="SELECT count(*) FROM pg_attribute WHERE attrelid = 'sql_saga.era'::regclass AND attname = 'provenance_columns' AND NOT attisdropped"
    if [ -f "$PREFLIGHT" ]; then
        out=$(run_preflight "$PROV_DB")
        check "revoked add_era: preflight names the privilege the update cannot carry over" "1" \
            "$(printf '%s\n' "$out" | grep -c "^sql_saga.add_era(regclass,name,name,boolean,name,name,name,boolean,boolean,boolean,regtype,name,name\[\]): PUBLIC would gain EXECUTE$")"
    fi
    check "revoked add_era: update refused, names the function" \
        "ERROR:  sql_saga: the privileges on $ADD_ERA_13 differ from those its 1.9 replacement gets; the update replaces this function, and cannot carry changed privileges over" \
        "$(q "$PROV_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "revoked add_era: the hint carries the revoke to the new signature" "1" \
        "$(sql "$PROV_DB" -c "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep '^HINT:  ' | grep -cF "Run: GRANT EXECUTE ON FUNCTION $ADD_ERA_13 TO PUBLIC; ALTER EXTENSION sql_saga UPDATE; REVOKE ALL ON FUNCTION sql_saga.add_era(regclass, name, name, boolean, name, name, name, boolean, boolean, boolean, regtype, name, name[], name[]) FROM PUBLIC CASCADE;")"
    check "revoked add_era: extension still $BASELINE_VERSION, no provenance column, no probe left" "$BASELINE_VERSION|0|0" \
        "$(q "$PROV_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")|$(q "$PROV_DB" "$prov_cols_sql")|$(q "$PROV_DB" "SELECT count(*) FROM pg_proc WHERE proname LIKE '%acl_probe%'")"
    q "$PROV_DB" "GRANT EXECUTE ON FUNCTION $ADD_ERA_13 TO PUBLIC" >/dev/null
    check "after the grant the update succeeds" "" "$(q "$PROV_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    q "$PROV_DB" "REVOKE ALL ON FUNCTION $ADD_ERA_14 FROM PUBLIC" >/dev/null
    check "add_era has only the 14-argument signature; every era row at catalog_format $NEW_CATALOG_FORMAT with no provenance columns" \
        "$ADD_ERA_14|$NEW_CATALOG_FORMAT|" \
        "$(q "$PROV_DB" "SELECT string_agg(p.oid::regprocedure::text, ',') FROM pg_proc AS p WHERE p.proname = 'add_era'")|$(q "$PROV_DB" "SELECT string_agg(DISTINCT catalog_format, ',') || '|' || coalesce(string_agg(provenance_columns::text, ','), '') FROM sql_saga.era")"
    check "existing era gains provenance: set_era_provenance_columns creates the trigger" "pv|valid_provenance|{edit_by}" \
        "$(q "$PROV_DB" "SET client_min_messages = warning; SELECT sql_saga.set_era_provenance_columns('pv', 'valid', ARRAY['edit_by']::name[]); SELECT e.table_name || '|' || t.tgname || '|' || e.provenance_columns::text FROM sql_saga.era AS e JOIN pg_trigger AS t ON t.tgrelid = 'pv'::regclass AND t.tgname = 'valid_provenance'")"
    check "a changed piece gets the writer's DEFAULT, the untouched piece keeps its provenance" \
        "1:old:before_upgrade:[2024-01-01,2025-01-01),1:new:$(q "$PROV_DB" "SELECT current_user"):[2025-01-01,infinity)" \
        "$(q "$PROV_DB" "CREATE TEMP TABLE pv_src (row_id integer, id integer, payload text, edit_by text, valid_from date, valid_until date); INSERT INTO pv_src VALUES (1, 1, 'new', 'forged', '2025-01-01', 'infinity'); CALL sql_saga.temporal_merge(target_table => 'pv'::regclass, source_table => 'pv_src'::regclass, primary_identity_columns => ARRAY['id']); SELECT string_agg(id || ':' || payload || ':' || edit_by || ':' || valid_range::text, ',' ORDER BY valid_range) FROM pv")"
    assert_integrity "$PROV_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.10: the provenance trigger keeps each DEFAULT's type (1.9 stored a jsonb DEFAULT as a JSON string) and refuses a
# write when a provenance column lost its DEFAULT (1.9 stored NULL); check_integrity reports that column, and a
# generated column is refused at registration. Shown on a 1.9 era carried through the update.
if ! version_lt "$NEW_VERSION" 1.10 && [ "$BASELINE_VERSION" = 1.9 ]; then
    section "1.9 provenance trigger corrected on the way to $NEW_VERSION" "expected RED"
    PROV10_DB=${PREFIX}_prov110
    v13_db "$PROV10_DB" "CREATE TABLE pj (id integer, payload text, valid_range daterange, valid_from date, valid_until date,
    edit_info jsonb NOT NULL DEFAULT jsonb_build_object('by', 'writer'), edit_note text DEFAULT 'kept');
SELECT sql_saga.add_era('pj', 'valid_range', ephemeral_columns => ARRAY['edit_info', 'edit_note']::name[],
                        provenance_columns => ARRAY['edit_info', 'edit_note']::name[]);
INSERT INTO pj (id, payload, valid_from, valid_until) VALUES (1, 'before', '2024-01-01', 'infinity');"
    check "1.9 stores the jsonb provenance DEFAULT as a JSON string" "string" "$(q "$PROV10_DB" "SELECT jsonb_typeof(edit_info) FROM pj WHERE id = 1")"
    v13_restart "$PROV10_DB"
    check "update succeeds" "" "$(q "$PROV10_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "after the update a write stores the jsonb DEFAULT as an object" "object" \
        "$(q "$PROV10_DB" "INSERT INTO pj (id, payload, valid_from, valid_until) VALUES (2, 'after', '2024-01-01', 'infinity'); SELECT jsonb_typeof(edit_info) FROM pj WHERE id = 2")"
    # 1.10 to 1.13 left the strings 1.9 wrote in place; from 1.14 the update converts them (hug k5zndr, below).
    if version_lt "$NEW_VERSION" 1.14; then PROV10_KEPT=string; else PROV10_KEPT=object; fi
    check "existing rows after the update ($PROV10_KEPT: converted from 1.14)" "$PROV10_KEPT" "$(q "$PROV10_DB" "SELECT jsonb_typeof(edit_info) FROM pj WHERE id = 1")"
    q "$PROV10_DB" "ALTER TABLE pj ALTER COLUMN edit_note DROP DEFAULT" >/dev/null
    check "a provenance column that lost its DEFAULT refuses the write" \
        'ERROR:  sql_saga: provenance column "edit_note" of table "public.pj" has no DEFAULT' \
        "$(q "$PROV10_DB" "INSERT INTO pj (id, payload, valid_from, valid_until) VALUES (3, 'x', '2024-01-01', 'infinity')" | grep -m1 '^ERROR')"
    check "check_integrity names it" \
        'ERROR:  sql_saga: integrity violation for era "valid" on table "public.pj": provenance column edit_note has no DEFAULT; repair with ALTER TABLE public.pj ALTER COLUMN edit_note SET DEFAULT ..., or set_era_provenance_columns' \
        "$(q "$PROV10_DB" "SELECT sql_saga.check_integrity()" | grep -m1 '^ERROR')"
    q "$PROV10_DB" "ALTER TABLE pj ALTER COLUMN edit_note SET DEFAULT 'kept'" >/dev/null
    assert_integrity "$PROV10_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.11: temporal_merge decodes each data value with its column's type. Before, the PL/pgSQL planner failed on array
# columns and the native planner rounded numeric through a float. Shown from every baseline after the update.
if ! version_lt "$NEW_VERSION" 1.11; then
    section "$BASELINE_VERSION temporal_merge writes typed data exactly after the update to $NEW_VERSION" "expected RED"
    TYPED_DB=${PREFIX}_typed111
    v13_db "$TYPED_DB" "CREATE TABLE tp (id integer NOT NULL, tags text[], amount numeric, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('tp', 'valid_range');
SELECT sql_saga.add_unique_key('tp', ARRAY['id']);
INSERT INTO tp (id, tags, amount, valid_from, valid_until) VALUES (1, '{a}', 1, '2024-01-01', 'infinity');"
    v13_restart "$TYPED_DB"
    check "update succeeds" "" "$(q "$TYPED_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    typed_merge="CREATE TEMP TABLE tp_src (row_id integer, id integer, tags text[], amount numeric, valid_from date, valid_until date);
INSERT INTO tp_src VALUES (1, 1, '{b,\"c,d\"}', 12345678901234567890.123456789012345678900, '2025-01-01', 'infinity');
CALL sql_saga.temporal_merge(target_table => 'tp'::regclass, source_table => 'tp_src'::regclass, primary_identity_columns => ARRAY['id']);
SELECT string_agg(tags::text || ':' || amount::text, ',' ORDER BY valid_range) FROM tp;"
    want_typed='{a}:1,{b,"c,d"}:12345678901234567890.123456789012345678900'
    check "native planner: array and full-precision numeric" "$want_typed" "$(printf 'BEGIN;\n%s\nROLLBACK;\n' "$typed_merge" | sql "$TYPED_DB" | grep -m1 -E '^ERROR|^\{a\}')"
    check "PL/pgSQL planner: the same" "$want_typed" \
        "$(printf 'BEGIN;\nSET LOCAL sql_saga.temporal_merge.use_plpgsql_planner = on;\n%s\nROLLBACK;\n' "$typed_merge" | sql "$TYPED_DB" | grep -m1 -E '^ERROR|^\{a\}')"
    assert_integrity "$TYPED_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.12: the PL/pgSQL planner keeps nulls nested inside a jsonb value (jsonb_strip_nulls removed them under PATCH).
if ! version_lt "$NEW_VERSION" 1.12; then
    section "$BASELINE_VERSION nested jsonb nulls kept by the PL/pgSQL planner after the update to $NEW_VERSION" "expected RED"
    NULLS_DB=${PREFIX}_nulls112
    v13_db "$NULLS_DB" "CREATE TABLE jn (id integer NOT NULL, doc jsonb, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('jn', 'valid_range');
SELECT sql_saga.add_unique_key('jn', ARRAY['id']);"
    v13_restart "$NULLS_DB"
    check "update succeeds" "" "$(q "$NULLS_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "PATCH under the PL/pgSQL planner keeps [1, {\"k\": null}]" '[1, {"k": null}]' \
        "$(printf '%s\n' "SET sql_saga.temporal_merge.use_plpgsql_planner = on;
CREATE TEMP TABLE jn_src (row_id integer, id integer, doc jsonb, valid_from date, valid_until date);
INSERT INTO jn_src VALUES (1, 1, '[1, {\"k\": null}]', '2024-01-01', 'infinity');
CALL sql_saga.temporal_merge(target_table => 'jn'::regclass, source_table => 'jn_src'::regclass, primary_identity_columns => ARRAY['id'], mode => 'MERGE_ENTITY_PATCH');
SELECT doc::text FROM jn;" | sql "$NULLS_DB" | grep -m1 -E '^ERROR|^\[')"
    assert_integrity "$NULLS_DB"
fi

# ---------------------------------------------------------------------------------------------
# 1.13: drop protection refuses DDL that drops an era's bounds check, boundary check or synchronization trigger, or its
# range column. Before, each went through and left the era unenforced until check_integrity was run.
if ! version_lt "$NEW_VERSION" 1.13; then
    section "$BASELINE_VERSION era checks and synchronization trigger are drop-protected after the update to $NEW_VERSION" "expected RED"
    ERA_DP_DB=${PREFIX}_eradrop113
    v13_db "$ERA_DP_DB" "CREATE TABLE ed (id integer NOT NULL, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('ed', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');"
    v13_restart "$ERA_DP_DB"
    check "update succeeds" "" "$(q "$ERA_DP_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "DROP CONSTRAINT of the bounds check is refused" \
        'ERROR:  cannot drop constraint "ed_valid_check" on table "public.ed" because it keeps empty ranges out of period "valid"; use sql_saga.drop_era()' \
        "$(q "$ERA_DP_DB" "ALTER TABLE ed DROP CONSTRAINT ed_valid_check" | grep -m1 '^ERROR')"
    check "DROP CONSTRAINT of the boundary check is refused" \
        'ERROR:  cannot drop constraint "ed_check" on table "public.ed" because it keeps the start of period "valid" before its end; use sql_saga.drop_era()' \
        "$(q "$ERA_DP_DB" "ALTER TABLE ed DROP CONSTRAINT ed_check" | grep -m1 '^ERROR')"
    check "DROP TRIGGER of the synchronization trigger is refused" \
        'ERROR:  cannot drop trigger "ed_valid_sync_temporal_trg" on table "public.ed" because it synchronizes the columns of period "valid"; use sql_saga.drop_era()' \
        "$(q "$ERA_DP_DB" "DROP TRIGGER ed_valid_sync_temporal_trg ON ed" | grep -m1 '^ERROR')"
    check "DROP COLUMN of the range column with CASCADE is refused" \
        'ERROR:  cannot drop column "public.ed.valid_range" because it is part of the period "valid"' \
        "$(printf '%s\n' "ALTER TABLE ed DROP COLUMN valid_range CASCADE" | sql "$ERA_DP_DB" | grep -m1 '^ERROR')"  # q stops at the NOTICE
    check "drop_era still removes the era" "t" "$(q "$ERA_DP_DB" "BEGIN; SELECT sql_saga.drop_era('ed'); ROLLBACK;" | grep -m1 -E '^ERROR|^t$')"
    assert_integrity "$ERA_DP_DB"
fi

# 1.14: every natural key is bound to its primary key. Before, a natural key could be added unbound (opted out, or with
# a composite primary key), and one added before its primary key got its guard while its catalog entry still said
# pending. The update binds the first two and records the third; conflicting rows refuse it, unchanged. Not reachable
# from 1.14 (nothing left unbound; the opt-out parameter is gone).
if ! version_lt "$NEW_VERSION" 1.14 && version_lt "$BASELINE_VERSION" 1.14; then
    section "$BASELINE_VERSION natural keys are bound to their primary keys after the update to $NEW_VERSION" "expected RED"
    NK_DB=${PREFIX}_nkbind114
    NK_FIXTURE="CREATE TABLE nk_out (id integer NOT NULL, code text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('nk_out', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('nk_out', ARRAY['id']::name[], key_type => 'primary');
SELECT sql_saga.add_unique_key('nk_out', ARRAY['code']::name[], unique_key_name => 'nk_out_code', enforce_consistency_with_primary_key => false);
CREATE TABLE nk_comp (org integer NOT NULL, unit integer NOT NULL, code text, valid_range daterange NOT NULL, valid_from date, valid_until date,
    PRIMARY KEY (org, unit, valid_range WITHOUT OVERLAPS));
SELECT sql_saga.add_era('nk_comp', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('nk_comp', ARRAY['org', 'unit']::name[], key_type => 'primary', unique_constraint => 'nk_comp_pkey');
SELECT sql_saga.add_unique_key('nk_comp', ARRAY['code']::name[], unique_key_name => 'nk_comp_code');
CREATE TABLE nk_late (id integer NOT NULL, code text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('nk_late', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('nk_late', ARRAY['code']::name[], unique_key_name => 'nk_late_code');
SELECT sql_saga.add_unique_key('nk_late', ARRAY['id']::name[], key_type => 'primary');
INSERT INTO nk_out (id, code, valid_from, valid_until) VALUES (1, 'a', '2020-01-01', '2021-01-01'), (1, 'a', '2021-01-01', '2025-01-01');
INSERT INTO nk_comp (org, unit, code, valid_from, valid_until) VALUES (1, 1, 'a', '2020-01-01', '2025-01-01');
INSERT INTO nk_late (id, code, valid_from, valid_until) VALUES (1, 'a', '2020-01-01', 'infinity');"
    v13_db "$NK_DB" "$NK_FIXTURE"
    check "preflight accepts natural keys whose rows the update can bind" "" \
        "$(run_preflight "$NK_DB" | grep -m1 'natural key')"
    v13_restart "$NK_DB"
    NK_STATE="SELECT string_agg(uk.unique_key_name || '=' || coalesce(uk.pk_consistency_constraint_names::text, 'null'), ' ' ORDER BY uk.unique_key_name) FROM sql_saga.unique_keys AS uk WHERE uk.key_type = 'natural'"
    # From 1.15 each natural key also holds one value per entity (hug 40nwvn): the second guard follows the first.
    if version_lt "$NEW_VERSION" 1.15; then
        NK_EXPECT_114="nk_comp_code={nk_comp_code_org_pk_consistency_excl,nk_comp_code_unit_pk_consistency_excl} nk_late_code={nk_late_code_pk_consistency_excl} nk_out_code={nk_out_code_pk_consistency_excl}"
    else
        NK_EXPECT_114="nk_comp_code={nk_comp_code_org_pk_consistency_excl,nk_comp_code_unit_pk_consistency_excl,nk_comp_code_nk_consistency_excl} nk_late_code={nk_late_code_pk_consistency_excl,nk_late_code_nk_consistency_excl} nk_out_code={nk_out_code_pk_consistency_excl,nk_out_code_nk_consistency_excl}"
    fi
    check "update succeeds" "" "$(q "$NK_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "every natural key records its guards" \
        "$NK_EXPECT_114" \
        "$(q "$NK_DB" "$NK_STATE")"
    # The fixture rows end in 2025: a later row of another entity overlaps none, so only the guard can refuse it.
    check "an opted-out natural key now refuses a second entity" "refused" \
        "$(v13_probe "$NK_DB" "INSERT INTO nk_out (id, code, valid_from, valid_until) VALUES (2, 'a', '2030-01-01', '2031-01-01')")"
    check "a natural key over a composite primary key now refuses another unit" "refused" \
        "$(v13_probe "$NK_DB" "INSERT INTO nk_comp (org, unit, code, valid_from, valid_until) VALUES (1, 2, 'a', '2030-01-01', '2031-01-01')")"
    check "the same entity keeps its natural key" "accepted" \
        "$(v13_probe "$NK_DB" "INSERT INTO nk_comp (org, unit, code, valid_from, valid_until) VALUES (1, 1, 'a', '2030-01-01', 'infinity')")"
    assert_integrity "$NK_DB"

    NK_BAD_DB=${PREFIX}_nkbind114_conflict
    v13_db "$NK_BAD_DB" "$NK_FIXTURE
INSERT INTO nk_comp (org, unit, code, valid_from, valid_until) VALUES (1, 2, 'a', '2025-01-01', 'infinity');"
    check "preflight names the natural key value held by two primary key values" \
        "public.nk_comp natural key nk_comp_code: (a)" \
        "$(run_preflight "$NK_BAD_DB" | grep -m1 '^public.nk_comp natural key')"
    v13_restart "$NK_BAD_DB"
    NK_BEFORE=$(q "$NK_BAD_DB" "$NK_STATE")
    check "a natural key value under two primary key values refuses the update, by name" \
        "ERROR:  sql_saga: natural key nk_comp_code on table public.nk_comp is not bound to its primary key: a natural key value belongs to more than one primary key value" \
        "$(q "$NK_BAD_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "the refused update leaves version and catalog unchanged" "$BASELINE_VERSION|$NK_BEFORE" \
        "$(q "$NK_BAD_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")|$(q "$NK_BAD_DB" "$NK_STATE")"
    check "after correcting the rows the update succeeds" "" \
        "$(q "$NK_BAD_DB" "DELETE FROM nk_comp WHERE unit = 2; ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    assert_integrity "$NK_BAD_DB"
fi

# 1.15: a natural key holds one value per entity (hug 40nwvn). The update adds, beside the guards above, EXCLUDE (primary
# key WITH =, column WITH <>) for each natural key column outside the primary key; NULL periods stay allowed. An entity
# holding two values refuses the update, by name, unchanged; the preflight lists it.
if ! version_lt "$NEW_VERSION" 1.15; then
    section "$BASELINE_VERSION natural keys hold one value per entity after the update to $NEW_VERSION" "expected RED"
    NK1_DB=${PREFIX}_nkone115
    NK1_FIXTURE="CREATE TABLE nk_one (id integer NOT NULL, old_code text, new_code text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('nk_one', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('nk_one', ARRAY['id']::name[], key_type => 'primary');
SELECT sql_saga.add_unique_key('nk_one', ARRAY['old_code']::name[], unique_key_name => 'nk_one_old');
SELECT sql_saga.add_unique_key('nk_one', ARRAY['new_code']::name[], unique_key_name => 'nk_one_new');
INSERT INTO nk_one (id, old_code, new_code, valid_from, valid_until) VALUES
    (1, NULL, NULL, '2018-01-01', '2020-01-01'), (1, 'x', NULL, '2020-01-01', '2025-01-01'), (1, 'x', 'y', '2025-01-01', '2026-01-01'),
    (1, NULL, 'y', '2026-01-01', 'infinity');"
    v13_db "$NK1_DB" "$NK1_FIXTURE"
    check "preflight accepts an entity whose natural keys start and retire (NULL periods)" "" \
        "$(run_preflight "$NK1_DB" | grep -m1 'value of a natural key')"
    v13_restart "$NK1_DB"
    NK1_STATE="SELECT string_agg(uk.unique_key_name || '=' || coalesce(uk.pk_consistency_constraint_names::text, 'null'), ' ' ORDER BY uk.unique_key_name) FROM sql_saga.unique_keys AS uk WHERE uk.key_type = 'natural'"
    check "update succeeds" "" "$(q "$NK1_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "every natural key records both guards" \
        "nk_one_new={nk_one_new_pk_consistency_excl,nk_one_new_nk_consistency_excl} nk_one_old={nk_one_old_pk_consistency_excl,nk_one_old_nk_consistency_excl}" \
        "$(q "$NK1_DB" "$NK1_STATE")"
    check "an entity now refuses a second value of a natural key" "refused" \
        "$(v13_probe "$NK1_DB" "UPDATE nk_one SET old_code = 'q' WHERE id = 1 AND valid_from = '2020-01-01'")"
    check "a key that starts later is still accepted" "accepted" \
        "$(v13_probe "$NK1_DB" "UPDATE nk_one SET new_code = 'y' WHERE id = 1 AND valid_from = '2020-01-01'")"
    assert_integrity "$NK1_DB"

    # The conflicting state is reachable only before 1.15: from a baseline that holds the guard, its fixture is refused.
    if version_lt "$BASELINE_VERSION" 1.15; then
    NK1_BAD_DB=${PREFIX}_nkone115_conflict
    v13_db "$NK1_BAD_DB" "$NK1_FIXTURE
UPDATE nk_one SET old_code = 'q' WHERE id = 1 AND valid_from = '2025-01-01';"
    check "preflight names the entity holding two values" \
        "public.nk_one natural key nk_one_old column old_code: (1) holds q and x" \
        "$(run_preflight "$NK1_BAD_DB" | grep -m1 '^public.nk_one natural key')"
    v13_restart "$NK1_BAD_DB"
    NK1_BEFORE=$(q "$NK1_BAD_DB" "$NK1_STATE")
    check "an entity with two values of a natural key refuses the update, by name" \
        "ERROR:  sql_saga: natural key nk_one_old on table public.nk_one holds more than one value for an entity" \
        "$(q "$NK1_BAD_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "the refused update leaves version and catalog unchanged" "$BASELINE_VERSION|$NK1_BEFORE" \
        "$(q "$NK1_BAD_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")|$(q "$NK1_BAD_DB" "$NK1_STATE")"
    check "after correcting the rows the update succeeds" "" \
        "$(q "$NK1_BAD_DB" "UPDATE nk_one SET old_code = 'x' WHERE id = 1 AND old_code = 'q'; ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    assert_integrity "$NK1_BAD_DB"
    fi
fi

# 1.15: a natural key with mutually exclusive columns allows at most one of them per row (hug bjd8v7). Since 1.0 the
# CHECK saying so was not built, so a row could give two. The update adds CHECK (num_nonnulls(<columns>) <= 1) to every
# such key and records it in check_constraint; a row giving two refuses the update, by name, unchanged, with the
# query that finds it; the preflight lists it.
if ! version_lt "$NEW_VERSION" 1.15; then
    section "$BASELINE_VERSION mutually exclusive natural key columns are exclusive after the update to $NEW_VERSION" "expected RED"
    XC_DB=${PREFIX}_xorcheck
    XC_FIXTURE="CREATE TABLE xc (id integer NOT NULL, lu integer, es integer, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('xc', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('xc', ARRAY['id']::name[], key_type => 'primary');
SELECT sql_saga.add_unique_key('xc', ARRAY['lu', 'es']::name[], key_type => 'natural', mutually_exclusive_columns => ARRAY['lu', 'es']::name[], unique_key_name => 'xc_unit');
INSERT INTO xc (id, lu, es, valid_from, valid_until) VALUES
    (1, 10, NULL, '2020-01-01', 'infinity'), (2, NULL, 10, '2020-01-01', 'infinity'), (3, NULL, NULL, '2020-01-01', 'infinity');"
    v13_db "$XC_DB" "$XC_FIXTURE"
    check "preflight accepts rows giving one mutually exclusive column or none" "" \
        "$(run_preflight "$XC_DB" | grep -m1 'mutually exclusive column')"
    v13_restart "$XC_DB"
    XC_STATE="SELECT uk.unique_key_name || '=' || coalesce(uk.check_constraint, 'null') || ':' || coalesce((SELECT pg_get_constraintdef(c.oid) FROM pg_constraint AS c WHERE c.conrelid = 'xc'::regclass AND c.conname = uk.check_constraint), 'none') FROM sql_saga.unique_keys AS uk WHERE uk.unique_key_name = 'xc_unit'"
    check "update succeeds" "" "$(q "$XC_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "the key records its CHECK" "xc_unit=xc_unit_xor_check:CHECK ((num_nonnulls(lu, es) <= 1))" "$(q "$XC_DB" "$XC_STATE")"
    check "a row giving both columns is now refused" "refused" \
        "$(v13_probe "$XC_DB" "INSERT INTO xc (id, lu, es, valid_from, valid_until) VALUES (4, 20, 20, '2020-01-01', 'infinity')")"
    check "a row giving neither is still accepted" "accepted" \
        "$(v13_probe "$XC_DB" "INSERT INTO xc (id, lu, es, valid_from, valid_until) VALUES (4, NULL, NULL, '2010-01-01', '2011-01-01')")"
    assert_integrity "$XC_DB"

    # The conflicting state is reachable only before 1.15: from a baseline that holds the CHECK, its fixture is refused.
    if version_lt "$BASELINE_VERSION" 1.15; then
    XC_BAD_DB=${PREFIX}_xorcheck_conflict
    v13_db "$XC_BAD_DB" "$XC_FIXTURE
INSERT INTO xc (id, lu, es, valid_from, valid_until) VALUES (4, 20, 30, '2020-01-01', 'infinity');"
    check "preflight names the row giving both columns" \
        "public.xc natural key xc_unit columns lu, es: (20, 30)" \
        "$(run_preflight "$XC_BAD_DB" | grep -m1 '^public.xc natural key')"
    v13_restart "$XC_BAD_DB"
    XC_BEFORE=$(q "$XC_BAD_DB" "$XC_STATE")
    check "a row giving both columns refuses the update, by name" \
        "ERROR:  sql_saga: natural key xc_unit on table public.xc has rows giving more than one of its mutually exclusive columns lu, es" \
        "$(q "$XC_BAD_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "the refusal lists the rows in its DETAIL and gives the query that finds them" \
        "DETAIL:  Rows giving (lu, es): (20, 30).|HINT:  sql_saga 1.15 enforces at most one of them per row. Find the rows with SELECT * FROM public.xc WHERE num_nonnulls(lu, es) > 1; correct them so that each gives at most one, then retry." \
        "$(printf '%s\n' "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | sql "$XC_BAD_DB" | grep -E '^(DETAIL|HINT):' | paste -sd '|' -)"
    check "the refused update leaves version and catalog unchanged" "$BASELINE_VERSION|$XC_BEFORE" \
        "$(q "$XC_BAD_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")|$(q "$XC_BAD_DB" "$XC_STATE")"
    check "after correcting the row the update succeeds" "" \
        "$(q "$XC_BAD_DB" "UPDATE xc SET es = NULL WHERE id = 4; ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    assert_integrity "$XC_BAD_DB"
    fi
fi

# 1.16: a column the source does not have keeps the target's value in every mode, on both planners (hug y7hbe9). Before,
# the PL/pgSQL planner refused a source without a natural key column, and under REPLACE (and DELETE_MISSING_TIMELINE)
# cleared the target's values of columns the source does not have. The native planner is the reference.
if ! version_lt "$NEW_VERSION" 1.16; then
    section "$BASELINE_VERSION PL/pgSQL planner keeps columns the source does not have after the update to $NEW_VERSION" "expected RED"
    ABS_DB=${PREFIX}_absent116
    v13_db "$ABS_DB" "CREATE TABLE ab (id integer NOT NULL, name text, region text, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('ab', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('ab', ARRAY['id']::name[], key_type => 'primary');
INSERT INTO ab (id, name, region, valid_from, valid_until) VALUES (1, 'a', 'North', '2020-01-01', '2024-01-01'), (1, 'a', 'South', '2024-01-01', '2026-01-01');
CREATE TABLE ab_src (row_id integer, id integer, name text, valid_from date, valid_until date);
INSERT INTO ab_src VALUES (1, 1, 'b', '2023-01-01', '2026-01-01');"
    v13_restart "$ABS_DB"
    check "update succeeds" "" "$(q "$ABS_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    ABS_MERGE="SET sql_saga.temporal_merge.use_plpgsql_planner = true; BEGIN; CALL sql_saga.temporal_merge(target_table => 'ab', source_table => 'ab_src', mode => 'MERGE_ENTITY_REPLACE'); SELECT string_agg(name || '/' || coalesce(region, '-') || ' ' || valid_from || '..' || valid_until, ', ' ORDER BY valid_from) FROM ab; ROLLBACK"
    check "MERGE_ENTITY_REPLACE without a region column keeps North and South" \
        "a/North 2020-01-01..2023-01-01, b/North 2023-01-01..2024-01-01, b/South 2024-01-01..2026-01-01" \
        "$(q "$ABS_DB" "$ABS_MERGE" | grep -v '^\(SET\|BEGIN\|CALL\|ROLLBACK\)$' | tail -1)"
    assert_integrity "$ABS_DB"
fi

# 1.16: new time takes the column defaults its INSERT stores, so it coalesces with an equal stored neighbour, on both
# planners (hug 4e3hxk, StatBus dbmsxy). Before, a column the source does not give was compared as absent, so the
# added stretch never equalled its neighbour and the entity ended with two stretches holding the same values.
if ! version_lt "$NEW_VERSION" 1.16; then
    section "$BASELINE_VERSION new time takes column defaults and coalesces after the update to $NEW_VERSION" "expected RED"
    ND_DB=${PREFIX}_newdefault116
    v13_db "$ND_DB" "CREATE TABLE nd_status (id integer PRIMARY KEY, by_default boolean NOT NULL);
INSERT INTO nd_status VALUES (1, true), (2, false);
CREATE FUNCTION nd_default_status() RETURNS integer LANGUAGE sql STABLE AS \$\$ SELECT s.id FROM public.nd_status AS s WHERE s.by_default \$\$;
CREATE TABLE nd (id integer NOT NULL, name text NOT NULL, status_id integer NOT NULL DEFAULT nd_default_status(), valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('nd', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('nd', ARRAY['id']::name[], key_type => 'primary');
INSERT INTO nd (id, name, valid_from, valid_until) VALUES (1, 'a', '2023-01-01', '2023-07-01');
CREATE TABLE nd_src (row_id integer, id integer, name text, valid_from date, valid_until date);
INSERT INTO nd_src VALUES (1, 1, 'a', '2023-07-01', '2023-10-01');"
    v13_restart "$ND_DB"
    check "update succeeds" "" "$(q "$ND_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    for ND_PLANNER in false true; do
        ND_MERGE="SET sql_saga.temporal_merge.use_plpgsql_planner = $ND_PLANNER; BEGIN; CALL sql_saga.temporal_merge(target_table => 'nd', source_table => 'nd_src', mode => 'MERGE_ENTITY_PATCH'); SELECT string_agg(name || '/' || status_id || ' ' || valid_from || '..' || valid_until, ', ' ORDER BY valid_from) FROM nd; ROLLBACK"
        check "use_plpgsql_planner=$ND_PLANNER: the added stretch takes status 1 and joins its neighbour" \
            "a/1 2023-01-01..2023-10-01" \
            "$(q "$ND_DB" "$ND_MERGE" | grep -v '^\(SET\|BEGIN\|CALL\|ROLLBACK\)$' | tail -1)"
    done
    assert_integrity "$ND_DB"
fi

# 1.17: temporal_merge inserts new time with each column DEFAULT as PostgreSQL bound it (hug kgv6rm). Before, the
# executor spliced the default's text into its INSERT and re-parsed it under its own search_path, so a default naming a
# function by a name only the caller's path resolves failed; and a nullable column with a volatile default was stored NULL.
if ! version_lt "$NEW_VERSION" 1.17; then
    section "$BASELINE_VERSION temporal_merge INSERT uses the bound column defaults after the update to $NEW_VERSION" "expected RED"
    KD_DB=${PREFIX}_bounddefault117
    v13_db "$KD_DB" "CREATE SCHEMA kd_lib;
CREATE SEQUENCE kd_lib.ref_seq;
CREATE FUNCTION kd_lib.next_ref() RETURNS integer LANGUAGE sql VOLATILE AS \$\$ SELECT nextval('kd_lib.ref_seq')::integer \$\$;
SET search_path TO kd_lib, public;
CREATE TABLE public.kd (id integer NOT NULL, name text NOT NULL, ref integer NOT NULL DEFAULT next_ref(), token text DEFAULT md5(random()::text), valid_range daterange NOT NULL, valid_from date, valid_until date);
RESET search_path;
SELECT sql_saga.add_era('public.kd', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('public.kd', ARRAY['id']::name[], key_type => 'primary');
CREATE TABLE public.kd_src (row_id integer, id integer, name text, valid_from date, valid_until date);
INSERT INTO public.kd_src VALUES (1, 1, 'a', '2023-01-01', '2024-01-01'), (2, 2, 'b', '2023-01-01', '2024-01-01');"
    v13_restart "$KD_DB"
    check "update succeeds" "" "$(q "$KD_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    for KD_PLANNER in false true; do
        KD_MERGE="SET search_path = kd_lib, public; SET sql_saga.temporal_merge.use_plpgsql_planner = $KD_PLANNER; BEGIN; CALL sql_saga.temporal_merge(target_table => 'public.kd', source_table => 'public.kd_src'); SELECT count(DISTINCT ref) || ' refs, ' || count(DISTINCT token) || ' tokens' FROM public.kd; ROLLBACK"
        check "use_plpgsql_planner=$KD_PLANNER: two new entities draw their own ref and token" "2 refs, 2 tokens" \
            "$(q "$KD_DB" "$KD_MERGE" 2>&1 | grep -v '^\(SET\|BEGIN\|CALL\|ROLLBACK\)$' | grep -m1 -E 'refs|ERROR')"
    done
    assert_integrity "$KD_DB"
fi

# 1.14: a disabled era synchronization trigger (valid_from/valid_until stop following the range column) refuses the
# update by name, with its repair; the preflight lists it. Before, check_integrity said nothing.
if ! version_lt "$NEW_VERSION" 1.14; then
    section "$BASELINE_VERSION disabled synchronization trigger refuses the update to $NEW_VERSION" "expected RED"
    SYNC_DB=${PREFIX}_syncdis114
    v13_db "$SYNC_DB" "CREATE TABLE sd (id integer NOT NULL, valid_range daterange NOT NULL, valid_from date, valid_until date);
SELECT sql_saga.add_era('sd', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT format('ALTER TABLE sd DISABLE TRIGGER %I', sync_temporal_trg_name) FROM sql_saga.era WHERE table_name = 'sd' \\gexec"
    SYNC_TRG=$(q "$SYNC_DB" "SELECT sync_temporal_trg_name FROM sql_saga.era WHERE table_name = 'sd'")
    check "preflight lists the disabled synchronization trigger with its repair" "ALTER TABLE public.sd ENABLE TRIGGER $SYNC_TRG;" \
        "$(run_preflight "$SYNC_DB" | grep -m1 '^ALTER TABLE public.sd ENABLE TRIGGER')"
    v13_restart "$SYNC_DB"
    check "the update is refused by name, with the repair" \
        "ERROR:  sql_saga: integrity violation for era \"valid\" on table \"public.sd\": synchronization trigger $SYNC_TRG is disabled; repair with ALTER TABLE public.sd ENABLE TRIGGER $SYNC_TRG" \
        "$(q "$SYNC_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "the refused update leaves extversion $BASELINE_VERSION" "$BASELINE_VERSION" \
        "$(q "$SYNC_DB" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
    check "after the named repair the update succeeds" "" \
        "$(q "$SYNC_DB" "ALTER TABLE public.sd ENABLE TRIGGER $SYNC_TRG; ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    assert_integrity "$SYNC_DB"
fi

# 1.14: jsonb provenance values that 1.9 stored as JSON strings are converted to the objects they encode, in the base
# table and its history, without firing triggers (no new history row, provenance not rewritten) and keeping each
# trigger's firing mode; a string that does not encode an object is left as it is. Only a 1.9 database can hold them
# (1.10 fixed the trigger); from older sources the fixture writes them as 1.9 did.
# The repair is the 1.14 step; a 1.14 database has nothing left to convert.
if ! version_lt "$NEW_VERSION" 1.14 && ! version_lt "$BASELINE_VERSION" 1.9 && version_lt "$BASELINE_VERSION" 1.14; then
    section "$BASELINE_VERSION jsonb provenance strings become objects in the update to $NEW_VERSION" "expected RED"
    PROV_DB=${PREFIX}_provjson114
    v13_db "$PROV_DB" "CREATE TABLE pj (id integer NOT NULL, name text, valid_range daterange NOT NULL, valid_from date, valid_until date,
    edit jsonb DEFAULT jsonb_build_object('by', 'writer'), tag jsonb DEFAULT to_jsonb('hello'::text));
SELECT sql_saga.add_era('pj', 'valid_range', valid_from_column_name => 'valid_from', valid_until_column_name => 'valid_until');
SELECT sql_saga.add_unique_key('pj', ARRAY['id']::name[], key_type => 'primary');
SELECT sql_saga.set_era_ephemeral_columns('pj', 'valid', ARRAY['edit', 'tag']::name[]);
SELECT sql_saga.set_era_provenance_columns('pj', 'valid', ARRAY['edit', 'tag']::name[]);
SELECT sql_saga.add_system_versioning('pj');
INSERT INTO pj (id, name, valid_from, valid_until) VALUES (1, 'a', '2020-01-01', 'infinity'), (2, 'b', '2020-01-01', 'infinity');
UPDATE pj SET name = 'a2' WHERE id = 1;
CREATE FUNCTION pj_user_trigger() RETURNS trigger LANGUAGE plpgsql AS \$f\$ BEGIN RAISE EXCEPTION 'user trigger fired'; END \$f\$;
CREATE TRIGGER pj_user AFTER UPDATE ON pj FOR EACH ROW EXECUTE FUNCTION pj_user_trigger();
ALTER TABLE pj ENABLE REPLICA TRIGGER pj_user;
-- A table inheriting from it is not sql_saga's: its rows and triggers are left alone.
CREATE TABLE pj_child () INHERITS (pj);
INSERT INTO pj_child (id, name, valid_range, valid_from, valid_until, edit, tag) VALUES (9, 'child', '[2020-01-01,)', '2020-01-01', 'infinity', to_jsonb('{\"by\": \"child\"}'::text), '\"x\"');
CREATE TRIGGER pj_child_user BEFORE UPDATE ON pj_child FOR EACH ROW EXECUTE FUNCTION pj_user_trigger();
DO \$as_1_9\$ BEGIN
    IF (SELECT extversion FROM pg_extension WHERE extname = 'sql_saga') <> '1.9' THEN
        -- What 1.9 wrote (only 1.9 did): the DEFAULT evaluated as text, stored as a JSON string.
        ALTER TABLE pj DISABLE TRIGGER USER;
        UPDATE ONLY pj SET edit = to_jsonb(edit::text), tag = to_jsonb(tag::text);
        ALTER TABLE pj ENABLE TRIGGER USER;
        ALTER TABLE pj ENABLE REPLICA TRIGGER pj_user;
        UPDATE pj_history SET edit = to_jsonb(edit::text), tag = to_jsonb(tag::text);
    END IF;
END \$as_1_9\$;"
    PROV_STATE="SELECT (SELECT count(*) FROM pj_history) || '|' || (SELECT string_agg(id || ':' || edit::text || ':' || tag::text, ' ' ORDER BY id) FROM ONLY pj) || '|' || (SELECT string_agg(edit::text, ' ') FROM pj_history) || '|' || (SELECT string_agg(tgname::text || '=' || tgenabled::text, ',' ORDER BY tgname) FROM pg_trigger WHERE tgrelid = 'pj'::regclass AND tgname IN ('pj_user', 'valid_provenance'))"
    check "fixture holds the strings 1.9 wrote" \
        '1|1:"{\"by\": \"writer\"}":"\"hello\"" 2:"{\"by\": \"writer\"}":"\"hello\""|"{\"by\": \"writer\"}"|pj_user=R,valid_provenance=O' \
        "$(q "$PROV_DB" "$PROV_STATE")"
    v13_restart "$PROV_DB"
    check "update succeeds" "" "$(q "$PROV_DB" "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" | grep -m1 '^ERROR')"
    check "base and history hold objects; the plain string, history count and trigger modes are unchanged" \
        '1|1:{"by": "writer"}:"\"hello\"" 2:{"by": "writer"}:"\"hello\""|{"by": "writer"}|pj_user=R,valid_provenance=O' \
        "$(q "$PROV_DB" "$PROV_STATE")"
    check "an inheriting table's row is left as it is" '"{\"by\": \"child\"}"' "$(q "$PROV_DB" "SELECT edit::text FROM ONLY pj_child")"
    assert_integrity "$PROV_DB"
fi

section "ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION'" "expected RED"
# ---------------------------------------------------------------------------------------------
UPDATE_OUT=$(printf "SET client_min_messages = notice;\nALTER EXTENSION sql_saga UPDATE TO '%s';\n" "$NEW_VERSION" | sql "$OLD")
printf '%s\n' "$UPDATE_OUT" >"$WORK/update.out"
if printf '%s\n' "$UPDATE_OUT" | grep -q '^ERROR'; then
    UPDATE_ERROR=$(printf '%s\n' "$UPDATE_OUT" | grep -m1 '^ERROR' | sed 's/^ERROR:  *//')
    fail "update failed: $UPDATE_ERROR"
    UPGRADED=0
else
    ok "update ran"
    UPGRADED=1
fi
if [ "$UPDATE_ERROR" = "extension \"sql_saga\" has no update path from version \"$BASELINE_VERSION\" to version \"$NEW_VERSION\"" ]; then
    ok "RED gate: update path is the exact missing artifact"
elif [ -n "$UPDATE_ERROR" ]; then
    fail "RED gate failed: update error is not the missing update path"
fi
FAILURE_CLASS="not meaningful (dependent)"
check "extversion after update" "$NEW_VERSION" "$(q "$OLD" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"

# ---------------------------------------------------------------------------------------------
section "$NEW_VERSION structure after upgrade" "not meaningful (dependent)"
# The fresh reference uses exactly the core fixture's hardened default privileges (fixture_core, (8)).
FRESH_ACL_REF=${PREFIX}_fresh_aclref
new_db "$FRESH_ACL_REF" "$EXT_ROOT"
printf "SET client_min_messages = warning;\nALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;\nALTER DEFAULT PRIVILEGES FOR ROLE %s REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;\nCREATE EXTENSION btree_gist;\nCREATE EXTENSION sql_saga VERSION '%s';\n" "${PREFIX}_owner" "$NEW_VERSION" | sql "$FRESH_ACL_REF" >/dev/null
# ---------------------------------------------------------------------------------------------
[ $UPGRADED = 1 ] || echo "    (update did not run: these assertions describe the 1.0 shape that the update must change)"
assert_structure "$OLD"
assert_integrity "$OLD"
check "upgrade leaves no extension initial privileges on detached managed objects" "0" "$(nonmember_managed_initprivs "$OLD")"
check "history policy copies in sync after upgrade" "0" "$(policy_copy_faults "$OLD")"
if [ "$BASELINE_VERSION" = 1.0 ]; then
    if [ "$(acl_digest "$OLD")" != "$OLD_DIGEST" ]; then ok "v1.0 derived ACLs were normalized (ACL digest changed)"
    else fail "v1.0 ACL digest unchanged: mirrored and direct derived grants survive"; fi
else
    # Source handling: only the 1.0 path normalizes derived grants; 1.1 and 1.2 sources keep every ACL.
    if [ "$NEW_VERSION" = 1.2 ]; then
        check "pristine v$BASELINE_VERSION ACL digest is preserved by the $NEW_VERSION update" "$OLD_DIGEST" "$(acl_digest "$OLD")"
    else
        # Adapted for 1.3 (normalization approved during the 1.3 release):
        # the expected entry set is the baseline's, unchanged, plus exactly the documented changes:
        #   1.1 only: add_system_versioning's 7-argument signature replaced by the 8-argument one (1.2 contract);
        #   new PUBLIC EXECUTE routines, each only where the baseline lacks it, as a fresh 1.3 install grants them:
        #   regular_fk_check_c(), __internal_current_view_clock(oid), __internal_current_view_now(oid,regtype),
        #   sync_all_history_policies() (exact regprocedure identities, checked against a fresh 1.3 install). Every other added, lost or changed entry (named roles, grant options) fails.
        ASV7_ENTRY="fn sql_saga.add_system_versioning(regclass,name,name,name,name,name,name)|PUBLIC|EXECUTE"
        ASV8_ENTRY="fn sql_saga.add_system_versioning(regclass,name,name,name,name,name,name,boolean)|PUBLIC|EXECUTE"
        if [ "$BASELINE_VERSION" = 1.1 ]; then
            grep -vFx "$ASV7_ENTRY" "$WORK/acl_entries.before" >"$WORK/acl_entries.expected"
            grep -qFx "$ASV7_ENTRY" "$WORK/acl_entries.before" && echo "$ASV8_ENTRY" >>"$WORK/acl_entries.expected"
        else
            cp "$WORK/acl_entries.before" "$WORK/acl_entries.expected"
        fi
        # Exact per-baseline addition map of routines that release lacks (never inferred from a missing ACL row:
        # an existing routine with a site REVOKE must keep it).
        NEW_ROUTINES="sql_saga.regular_fk_check_c() sql_saga.__internal_current_view_clock(oid) sql_saga.__internal_current_view_now(oid,regtype)"
        if ! version_lt "$BASELINE_VERSION" 1.3; then NEW_ROUTINES=""; fi
        [ "$BASELINE_VERSION" = 1.1 ] && NEW_ROUTINES="$NEW_ROUTINES sql_saga.sync_all_history_policies()"
        # 1.4 adds the TRUNCATE check and two caller-recording public event entry points.
        if ! version_lt "$NEW_VERSION" 1.4 && version_lt "$BASELINE_VERSION" 1.4; then NEW_ROUTINES="$NEW_ROUTINES sql_saga.uk_truncate_check_c() sql_saga.record_alter_function_resolved() sql_saga.refuse_managed_relation_identity_change()"; fi
        # 1.6 adds the statement-level apply trigger of for_portion_of views, PUBLIC like the row trigger.
        if ! version_lt "$NEW_VERSION" 1.6 && version_lt "$BASELINE_VERSION" 1.6; then NEW_ROUTINES="$NEW_ROUTINES sql_saga.for_portion_of_apply_trigger()"; fi
        # 1.7 adds the statement-level apply trigger of current views, PUBLIC like the row trigger.
        if ! version_lt "$NEW_VERSION" 1.7 && version_lt "$BASELINE_VERSION" 1.7; then NEW_ROUTINES="$NEW_ROUTINES sql_saga.current_view_apply_trigger()"; fi
        # 1.9 adds the provenance row trigger (PUBLIC, it runs as the writer) and set_era_provenance_columns (PUBLIC
        # where the database's default privileges give it, as for every public management function).
        if ! version_lt "$NEW_VERSION" 1.9 && version_lt "$BASELINE_VERSION" 1.9; then NEW_ROUTINES="$NEW_ROUTINES sql_saga.provenance_trigger() sql_saga.set_era_provenance_columns(regclass,name,name[])"; fi
        # 1.16 adds the column defaults helper both temporal_merge planners call as the merging role (hug 4e3hxk).
        if ! version_lt "$NEW_VERSION" 1.16 && version_lt "$BASELINE_VERSION" 1.16; then NEW_ROUTINES="$NEW_ROUTINES sql_saga.__internal_column_defaults(oid,text[])"; fi
        # 1.17 adds the per-row column default the temporal_merge INSERT calls as the merging role (hug kgv6rm).
        if ! version_lt "$NEW_VERSION" 1.17 && version_lt "$BASELINE_VERSION" 1.17; then NEW_ROUTINES="$NEW_ROUTINES sql_saga.__internal_column_default(oid,text,anyelement)"; fi
        # 1.9 replaces add_era's 13-argument signature by the 14-argument one (provenance_columns); a pristine
        # baseline's entries move to the new signature unchanged (the update refuses any other privilege set).
        if ! version_lt "$NEW_VERSION" 1.9 && version_lt "$BASELINE_VERSION" 1.9; then
            ADD_ERA_OLD="sql_saga.add_era(regclass,name,name,boolean,name,name,name,boolean,boolean,boolean,regtype,name,name[])"
            ADD_ERA_NEW="sql_saga.add_era(regclass,name,name,boolean,name,name,name,boolean,boolean,boolean,regtype,name,name[],name[])"
            while IFS= read -r entry; do
                case "$entry" in "fn $ADD_ERA_OLD|"*) printf 'fn %s|%s\n' "$ADD_ERA_NEW" "${entry#"fn $ADD_ERA_OLD|"}" ;; *) printf '%s\n' "$entry" ;; esac
            done <"$WORK/acl_entries.expected" >"$WORK/acl_entries.expected.tmp"
            mv "$WORK/acl_entries.expected.tmp" "$WORK/acl_entries.expected"
        fi
        # 1.4 (review round 2, R1): four SECURITY DEFINER internals that acted for any caller lose PUBLIC EXECUTE, on
        # every path, as a fresh 1.4 install revokes them (src/3g_private_function_acl.sql).
        if ! version_lt "$NEW_VERSION" 1.4 && version_lt "$BASELINE_VERSION" 1.4; then
            for routine in "sql_saga.__internal_add_system_time_era(regclass,name,name,name,name,name,name[])" \
                           "sql_saga.__internal_ddl_command_affects_managed_object()" \
                           "sql_saga.__internal_reconcile_system_versioning_family(regclass,name[])" \
                           "sql_saga.__internal_sync_history_policies(oid,name[])"; do
                grep -vFx "fn $routine|PUBLIC|EXECUTE" "$WORK/acl_entries.expected" >"$WORK/acl_entries.expected.tmp"
                mv "$WORK/acl_entries.expected.tmp" "$WORK/acl_entries.expected"
            done
        fi
        for routine in $NEW_ROUTINES; do
            entry="fn $routine|PUBLIC|EXECUTE"
            if [ "$(q "$FRESH_ACL_REF" "SELECT count(*) FROM pg_proc AS p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) AS a WHERE p.oid = to_regprocedure('$routine') AND a.grantee = 0 AND a.privilege_type = 'EXECUTE'")" = 1 ]; then
                echo "$entry" >>"$WORK/acl_entries.expected"
            fi
        done
        while IFS= read -r entry; do
            [ -n "$entry" ] || continue
            grep -qFx "$entry" "$WORK/acl_entries.expected" || echo "$entry" >>"$WORK/acl_entries.expected"
        done <"$WORK/default_event_entries.before"
        # The 1.4 repair grants every existing generated synchronization function to PUBLIC, exactly as a fresh
        # install does. Enumerate those functions from the catalog; this is an explicit addition, not an inference
        # from an absent ACL row. Existing PUBLIC entries are kept only once.
        if ! version_lt "$NEW_VERSION" 1.4 && version_lt "$BASELINE_VERSION" 1.4; then
            printf '%s\n' "SELECT DISTINCT format('sql_saga.%I()', e.sync_temporal_trg_function_name) FROM sql_saga.era AS e WHERE e.sync_temporal_trg_function_name IS NOT NULL AND to_regprocedure(format('sql_saga.%I()', e.sync_temporal_trg_function_name)) IS NOT NULL ORDER BY 1;" \
                | sql "$OLD" >"$WORK/sync_functions.after"
            while IFS= read -r routine; do
                [ -n "$routine" ] || continue
                entry="fn $routine|PUBLIC|EXECUTE"
                grep -qFx "$entry" "$WORK/acl_entries.expected" || echo "$entry" >>"$WORK/acl_entries.expected"
            done <"$WORK/sync_functions.after"
        fi
        # Regular-FK helpers the Design B conversion actually dropped: only catalogued baseline helper signatures that
        # no longer exist leave the expected set. A helper that still exists (kept, e.g. with dependents) keeps its ACL.
        : >"$WORK/fk_helpers.dropped"
        while IFS= read -r helper; do
            [ -n "$helper" ] || continue
            if [ "$(q "$OLD" "SELECT to_regprocedure('$(printf '%s' "$helper" | sed "s/'/''/g")') IS NULL")" = t ]; then
                echo "$helper" >>"$WORK/fk_helpers.dropped"
                # Exact line prefix, not a substring anywhere in the line.
                while IFS= read -r entry; do
                    case "$entry" in "fn $helper|"*) ;; *) printf '%s\n' "$entry" ;; esac
                done <"$WORK/acl_entries.expected" >"$WORK/acl_entries.expected.tmp"
                mv "$WORK/acl_entries.expected.tmp" "$WORK/acl_entries.expected"
            fi
        done <"$WORK/fk_helpers.before"
        LC_ALL=C sort -o "$WORK/acl_entries.expected" "$WORK/acl_entries.expected"
        acl_entries "$OLD" >"$WORK/acl_entries.after"
        if diff -u "$WORK/acl_entries.expected" "$WORK/acl_entries.after" >"$WORK/acl_entries.diff"; then
            ok "pristine v$BASELINE_VERSION ACL entries are preserved by the $NEW_VERSION update (baseline plus exactly the documented 1.3 additions)"
        else
            fail "pristine v$BASELINE_VERSION ACL entries differ from baseline plus documented 1.3 additions: $(grep -c '^[-+][^-+]' "$WORK/acl_entries.diff") lines (see $WORK/acl_entries.diff)"
            grep '^[-+][^-+]' "$WORK/acl_entries.diff" | head -6 | sed 's/^/          /'
        fi
    fi
fi
check "direct derived grants to saga_up_none were removed" "f|f|f" \
    "$(q "$OLD" "SELECT EXISTS (SELECT FROM aclexplode(coalesce((SELECT relacl FROM pg_class WHERE oid = 'sv_with_history'::regclass), acldefault('r', (SELECT relowner FROM pg_class WHERE oid = 'sv_with_history'::regclass)))) AS a WHERE a.grantee = '${PREFIX}_none'::regrole AND a.privilege_type = 'SELECT') || '|' || EXISTS (SELECT FROM aclexplode(coalesce((SELECT relacl FROM pg_class WHERE oid = 'fp__for_portion_of_valid'::regclass), acldefault('r', (SELECT relowner FROM pg_class WHERE oid = 'fp__for_portion_of_valid'::regclass)))) AS a WHERE a.grantee = '${PREFIX}_none'::regrole AND a.privilege_type = 'SELECT') || '|' || EXISTS (SELECT FROM aclexplode(coalesce((SELECT proacl FROM pg_proc WHERE oid = 'sv__as_of(timestamptz)'::regprocedure), acldefault('f', (SELECT proowner FROM pg_proc WHERE oid = 'sv__as_of(timestamptz)'::regprocedure)))) AS a WHERE a.grantee = '${PREFIX}_none'::regrole AND a.privilege_type = 'EXECUTE')" | sed 's/true/t/g; s/false/f/g')"

query_function_snapshot "$OLD" >"$WORK/query_functions.after"
if diff -u "$WORK/query_functions.before" "$WORK/query_functions.after" >"$WORK/query_functions.diff"; then
    ok "all generated query function definitions, properties and plans match released 1.1"
else
    fail "generated query functions changed from released 1.1 ($(grep -c '^[-+][^-+]' "$WORK/query_functions.diff") differing lines)"
fi

# ---------------------------------------------------------------------------------------------
section "$NEW_VERSION behaviour after upgrade" "not meaningful (dependent)"
# ---------------------------------------------------------------------------------------------
behaviour "$OLD"

# ---------------------------------------------------------------------------------------------
section "fresh $NEW_VERSION versus upgraded equivalence" "not meaningful (dependent)"
# ---------------------------------------------------------------------------------------------
FRESH=${PREFIX}_fresh
new_db "$FRESH" "$EXT_ROOT"
fixture_core "$NEW_VERSION" | sql "$FRESH" >"$WORK/fresh.fixture.log"
if grep -q '^ERROR' "$WORK/fresh.fixture.log"; then
    fail "fresh install of $NEW_VERSION with the core fixtures failed: $(grep -m1 '^ERROR' "$WORK/fresh.fixture.log" | sed 's/^ERROR:  *//')"
    FRESH_OK=0
else
    ok "fresh $NEW_VERSION install with the core fixtures"
    FRESH_OK=1
fi
if [ $FRESH_OK = 1 ]; then
    assert_structure "$FRESH"
    assert_integrity "$FRESH"
    check "fresh install has no extension initial privileges on detached managed objects" "0" "$(nonmember_managed_initprivs "$FRESH")"
    behaviour "$FRESH"
fi
if [ $UPGRADED = 0 ] || [ $FRESH_OK = 0 ]; then
    fail "comparison not meaningful: needs a successful update and a fresh $NEW_VERSION install (both run above)"
else
SEMANTIC_OK=1
for db in "$OLD" "$FRESH"; do
    ext_snapshot "$db" >"$WORK/$db.ext"
    if out=$(semantic_capture "$db" "$WORK/$db.semantic"); then
        ok "semantic snapshot of $db ran cleanly and covers every section ($(wc -l <"$WORK/$db.semantic" | tr -d ' ') lines)"
    else
        fail "$out"
        SEMANTIC_OK=0
    fi
    token_sed "$db" >"$WORK/$db.sed" 2>/dev/null
    grep -q '^ERROR' "$WORK/$db.sed" && : >"$WORK/$db.sed"
    dump_schema "$db" | sed -f "$WORK/$db.sed" >"$WORK/$db.schema.unsorted"
    # pg_dump emits objects of equal sort rank (policies) in OID order, and each is preceded by a
    # "-- Name: ...; Type: ..." comment block: drop comment lines (no schema content) and compare the
    # CREATE POLICY statements as a sorted set.
    grep -v -E '^CREATE POLICY|^--' "$WORK/$db.schema.unsorted" >"$WORK/$db.schema.sql"
    grep -E '^CREATE POLICY' "$WORK/$db.schema.unsorted" | LC_ALL=C sort >>"$WORK/$db.schema.sql"
done
if diff -u "$WORK/$FRESH.ext" "$WORK/$OLD.ext" >"$WORK/ext.diff"; then ok "extension objects identical (routines, bodies, ACLs, relations, types, event triggers, members)"
else
    fail "extension objects differ between fresh and upgraded: $(grep -c '^[-+][^-+]' "$WORK/ext.diff") lines (see $WORK/ext.diff)"
    grep '^[-+][^-+]' "$WORK/ext.diff" | head -8 | sed 's/^/          /'
fi
if [ $SEMANTIC_OK = 0 ]; then fail "exhaustive semantic comparison not run: a snapshot failed or lacks coverage"
elif diff -u "$WORK/$FRESH.semantic" "$WORK/$OLD.semantic" >"$WORK/semantic.diff"; then ok "exhaustive normalized semantic catalogs identical, including aggregates and member initial privileges"
else fail "semantic catalogs differ between fresh and upgraded (see $WORK/semantic.diff)"; grep '^[-+][^-+]' "$WORK/semantic.diff" | head -8 | sed 's/^/          /'; fi
# Member initial privileges, compared on their own so a difference is named even when other sections
# also differ: every pg_init_privs row of a current sql_saga member, privtype and full ACL.
if [ $SEMANTIC_OK = 1 ]; then
    grep '^initpriv|' "$WORK/$FRESH.semantic" >"$WORK/$FRESH.initprivs"
    grep '^initpriv|' "$WORK/$OLD.semantic" >"$WORK/$OLD.initprivs"
    if diff -u "$WORK/$FRESH.initprivs" "$WORK/$OLD.initprivs" >"$WORK/initprivs.diff"; then
        ok "pg_init_privs of every sql_saga member identical fresh versus upgraded ($(wc -l <"$WORK/$OLD.initprivs" | tr -d ' ') rows)"
    else
        fail "pg_init_privs of sql_saga members differ fresh versus upgraded: $(grep -c '^[-+][^-+]' "$WORK/initprivs.diff") lines (see $WORK/initprivs.diff)"
        grep '^[-+][^-+]' "$WORK/initprivs.diff" | head -6 | sed 's/^/          /'
    fi
fi
if [ $FRESH_OK = 1 ]; then
    role_matrix "$OLD" >"$WORK/$OLD.roles"; role_matrix "$FRESH" >"$WORK/$FRESH.roles"
    if diff -u "$WORK/$FRESH.roles" "$WORK/$OLD.roles" >"$WORK/roles.diff"; then ok "per-role reads and DML rights identical on every relation"
    else fail "per-role behaviour differs between fresh and upgraded (see $WORK/roles.diff)"; grep '^[-+][^-+]' "$WORK/roles.diff" | head -6 | sed 's/^/          /'; fi
fi
if diff -u "$WORK/$FRESH.schema.sql" "$WORK/$OLD.schema.sql" >"$WORK/schema.diff"; then ok "normalized pg_dump -s identical"
else
    fail "normalized pg_dump -s differs between fresh and upgraded: $(grep -c '^[-+][^-+]' "$WORK/schema.diff") lines (see $WORK/schema.diff)"
    grep '^[-+][^-+]' "$WORK/schema.diff" | head -8 | sed 's/^/          /'
fi
fi

# ---------------------------------------------------------------------------------------------
section "idempotence" "not meaningful (dependent)"
# ---------------------------------------------------------------------------------------------
if [ $UPGRADED = 0 ]; then
    fail "not run: the first update failed, there is nothing to re-run"
else
snap() { echo "$(ext_snapshot "$1" | md5)|$(dump_schema "$1" | md5)|$(acl_digest "$1")"; }
S1=$(snap "$OLD"); X1=$(xmin_digest "$OLD")
out=$(printf "SET client_min_messages = notice;\nALTER EXTENSION sql_saga UPDATE TO '%s';\nALTER EXTENSION sql_saga UPDATE;\n" "$NEW_VERSION" | sql "$OLD")
if printf '%s\n' "$out" | grep -q '^ERROR'; then fail "re-running ALTER EXTENSION UPDATE fails: $(printf '%s\n' "$out" | grep -m1 '^ERROR')"
else ok "re-running ALTER EXTENSION UPDATE is accepted"; fi
check "re-running the update changes nothing" "$S1" "$(snap "$OLD")"
check "reconciler rerun leaves no extension initial privileges on detached managed objects" "0" "$(nonmember_managed_initprivs "$OLD")"
out=$(sql "$OLD" <<'SQL'
SET client_min_messages = notice;
SELECT format('SELECT sql_saga.__internal_reconcile_system_versioning_family(%L::regclass)', format('%I.%I', sv.table_schema, sv.table_name))
FROM sql_saga.system_versioning AS sv ORDER BY 1 \gexec
SELECT format('SELECT sql_saga.sync_history_policies(%L::regclass)', format('%I.%I', sv.table_schema, sv.table_name))
FROM sql_saga.system_versioning AS sv ORDER BY 1 \gexec
SQL
)
printf '%s\n' "$out" >"$WORK/reconcile.out"
if printf '%s\n' "$out" | grep -q '^ERROR'; then fail "reconciler re-run fails: $(printf '%s\n' "$out" | grep -m1 '^ERROR' | sed 's/^ERROR:  *//')"
else ok "reconciler re-run succeeds"; fi
if printf '%s\n' "$out" | grep -q 'NOTICE:  sql_saga:'; then fail "reconciler re-run reports changes: $(printf '%s\n' "$out" | grep -m1 'NOTICE:  sql_saga:')"
else ok "reconciler re-run emits no change NOTICEs"; fi
check "reconciler re-run changes no object definitions" "$S1" "$(snap "$OLD")"
check "reconciler re-run rewrites no catalog rows (xmin)" "$X1" "$(xmin_digest "$OLD")"
fi

# ---------------------------------------------------------------------------------------------
section "dump and restore after upgrade" "not meaningful (dependent)"
# ---------------------------------------------------------------------------------------------
if [ $UPGRADED = 0 ]; then
    fail "not run: no upgraded database to dump"
else
SRC_TOKEN=$(q "$OLD" "SELECT token FROM sql_saga.installation")
SRC_DIGEST=$(acl_digest "$OLD")
prev="$OLD"
for hop in 1 2; do
    serial_dst=${PREFIX}_old_rt${hop}_serial
    pg_dump -Fc -d "$prev" -f "$WORK/rt$hop.dump" 2>>"$LOG" || { fail "pg_dump of $prev"; break; }
    for variant in serial single_txn; do
        dst=${PREFIX}_old_rt${hop}_${variant}
        new_db "$dst" "$EXT_ROOT"
        opts="--exit-on-error"
        [ $variant = single_txn ] && opts="$opts --single-transaction"
        if ! pg_restore $opts -d "$dst" "$WORK/rt$hop.dump" >"$WORK/rt$hop.$variant.log" 2>&1; then
            fail "hop $hop $variant: pg_restore failed: $(grep -m1 -E 'ERROR|error:' "$WORK/rt$hop.$variant.log")"
            continue
        fi
        tok=$(q "$dst" "SELECT token FROM sql_saga.installation")
        if [ -n "$tok" ] && [ "$tok" != "$SRC_TOKEN" ] && ! printf '%s' "$tok" | grep -q ERROR; then ok "hop $hop $variant: installation token rotated"
        else fail "hop $hop $variant: installation token not rotated ('$tok')"; fi
        check "hop $hop $variant: version" "$NEW_VERSION" "$(q "$dst" "SELECT extversion FROM pg_extension WHERE extname = 'sql_saga'")"
        check "hop $hop $variant: native library version equals extversion" "t" "$(q "$dst" "SELECT sql_saga.native_library_version() = (SELECT extversion FROM pg_extension WHERE extname='sql_saga')")"
        check "hop $hop $variant: history policy copies in sync" "0" "$(policy_copy_faults "$dst")"
        check "hop $hop $variant: SYSTEM_TIME snapshots equal live columns" "0" "$(snapshot_faults "$dst")"
        check "hop $hop $variant: tenant isolation" "$ISOLATION_EXPECTED" "$(tenant_isolation "$dst")"
        check "hop $hop $variant: ACL digest equals the upgraded source" "$SRC_DIGEST" "$(acl_digest "$dst")"
        assert_integrity "$dst"
    done
    prev=$serial_dst
done
# pg_restore --clean over the upgraded database itself (teardown predicate must let the drops through)
CLN=${PREFIX}_old_clean
new_db "$CLN" "$EXT_ROOT"
if pg_restore --exit-on-error -d "$CLN" "$WORK/rt1.dump" >"$WORK/clean.seed.log" 2>&1 \
   && pg_restore --clean --if-exists --exit-on-error -d "$CLN" "$WORK/rt1.dump" >"$WORK/clean.log" 2>&1; then
    ok "pg_restore --clean into a database holding the upgraded families"
    check "--clean restore: history policy copies in sync" "0" "$(policy_copy_faults "$CLN")"
    check "--clean restore: SYSTEM_TIME snapshots equal live columns" "0" "$(snapshot_faults "$CLN")"
    check "--clean restore: tenant isolation" "$ISOLATION_EXPECTED" "$(tenant_isolation "$CLN")"
    assert_integrity "$CLN"
else
    fail "pg_restore --clean failed: $(cat "$WORK/clean.seed.log" "$WORK/clean.log" 2>/dev/null | grep -m1 -E 'ERROR|error:')"
fi
fi

# ---------------------------------------------------------------------------------------------
echo
if [ ${#FAILS[@]} -gt 0 ]; then
    echo "RED. First failure: $RED_REASON"
    if [ -n "$UPDATE_ERROR" ]; then
        echo "RED. ALTER EXTENSION sql_saga UPDATE TO '$NEW_VERSION' on the $BASELINE_TAG database: $UPDATE_ERROR"
    fi
    printf 'failure classes:\n'
    printf '    %s\n' "${FAILS[@]}" | sed 's/|/: /'
    [ "$KEEP" = 1 ] && echo "logs: $WORK" || echo "work directory will be removed (rerun with UPGRADE_KEEP=1 to retain it)"
    exit 1
fi
echo "GREEN"
exit 0

"""Regression tests for apps/run_locally.sh's orchestration/dispatch logic.

Context: three behaviour changes were made to run_locally.sh in earlier
INFRA-037 phases, and this file locks all three in end-to-end:

  A. A ``--continue-on-error`` hint, emitted once from ``main()`` after
     dispatch, gated on the ``PIPELINE_ABORTED`` fact recorded by the
     CONTINUE_ON_ERROR guard idiom itself at its abort site -- not on an
     inference from the target name. An earlier version of this gate used a
     hardcoded per-target ``IS_FAIL_FAST_TARGET`` list, which was wrong both
     ways: it excluded ``all``/``yearly`` even though a guarded step inside
     them can genuinely skip later work, and it included ``maintenance``
     even though a failure in its *last* guarded step skips nothing, making
     the old hint text ("the remaining modules did not run") false.
  B. Mode resolution/validation for the bare ``machine_learning``
     single-module target (``resolve_ml_bare_target_modes``), which has no
     outer mode loop to resolve SAPPHIRE_PREDICTION_MODE for it the way the
     daily/maintenance pipelines do. Validation must run under the mode(s)
     ML actually attempted, not the pre-loop original mode.
  C. ``sync_long_horizon_hydrograph.py``'s exit-code routing in
     ``run_maintenance_preprocessing_runoff`` (INFRA-037, refined by
     INFRA-044). Exit 4 (>=1 but not all attempted stations' SDK
     monthly-norm lookup raised -- a known, station-level upstream
     condition) never aborted ``preprocessing_runoff`` maintenance, and as
     of INFRA-044 it records **no result row at all**: an INFO line only,
     module ``rc`` stays 0. Exit 6 (every attempted station's SDK
     monthly-norm lookup raised -- consistent with, but not proof of, a
     service-wide iEH HF outage on this path) is the code that keeps
     today's FAIL-row-but-
     module-still-continues behaviour byte-for-byte: a separate FAIL row is
     recorded and the rest of the run continues, exactly as exit 4 used to
     behave before INFRA-044. For the remaining fatal exit codes (1, 3, 5,
     and 6's own FAIL row), CURRENT_MODULE_LOG must stay pointed at the
     long-horizon log when the module-level FAIL is recorded, so MODULE
     ERROR DETAILS shows the sub-step output that explains the failure
     rather than the maintenance log's unrelated successful primary-step
     output.

``apps/test_run_tests.sh`` is the local precedent for driving a bash script
from tests with synthetic fixtures (fake ``.venv/bin/<exe>`` stubs that exit
with a chosen code), but it is a standalone bash harness that is NOT wired
into ``run_tests.sh``'s MODULES list, so tests placed there never run in the
project's mandated gate. This file lives under ``apps/pipeline/tests/``
instead specifically so it does.

``run_locally.sh`` ends with a ``[[ "${BASH_SOURCE[0]}" == "${0}" ]]``
guard, so sourcing it defines functions/arrays without invoking ``main``.
Each test sources the real, unmodified script, overrides only *data*
globals (SCRIPT_DIR, LOG_DIR, LOG_FILE, and the
ML_MODELS/ML_SCRIPTS/ML_MAINTENANCE_SCRIPTS arrays, purely to keep runtime
down) and calls ``main`` with a real target. Every module's fake
``.venv/bin/python`` is a small bash stub that logs its invocation (module,
script, args, SAPPHIRE_PREDICTION_MODE) to a shared call log and exits with
a scripted code, so assertions are made only on process exit code and
stdout/stderr text -- never on run_locally.sh's internal shell variables.

NOTE on scope: since INFRA-044, the PARTIAL (exit 4) vs. TOTAL (exit 6)
distinction *is* observable at the shell level -- that is the whole point
of the split, and Group C below drives both codes through the real script
to prove run_locally.sh routes each one correctly. What this file still
does NOT test is *how many* stations failed within a PARTIAL (exit 4) run
-- "one of many" and "all but one of many" are both just exit 4 to the
shell, since sync_long_horizon_hydrograph.py exits a single process code
regardless of the exact count. That finer-grained count is covered at the
Python level by
apps/preprocessing_runoff/test/test_sync_long_horizon_hydrograph.py.
"""

from __future__ import annotations

import os
import subprocess
import textwrap
from pathlib import Path

import pytest
from conftest import _ISOLATE_ENV_VARS, APPS_DIR, RUN_LOCALLY_SH, SynthTree, run_main

REAL_LOG_DIR = APPS_DIR / "logs"


def _mode_of(call_line: str) -> str:
    """Extract the trailing `mode=<value>` field from a call-log line."""
    return call_line.rsplit("mode=", 1)[-1]


# The `NC` (no-color) ANSI reset code run_locally.sh's log() appends after
# every line it prints -- see run_locally.sh's NC='\033[0m'. The hint line
# is colorized (WARN -> YELLOW), so the raw captured text ends in this
# escape sequence; it must be stripped before the trailing token (the
# target) is usable as a real shell argument.
_ANSI_RESET_SUFFIX = "\x1b[0m"


def _extract_hint_command(out: str) -> str:
    """Pull the literal copy-pasteable command out of the emitted hint text.

    The hint line (see emit_continue_on_error_hint) reads:
        ... run: <assignments... >bash '<SCRIPT_DIR>/run_locally.sh' --continue-on-error '<target>'
    where every interpolated value (env file path, SAPPHIRE_PREDICTION_MODE
    if set, the script path, the target) is single-quoted by
    shell_quote. Returns everything after "run: ", with the trailing ANSI
    reset code (if any) and surrounding whitespace stripped.
    """
    marker = "stopping at the first, run: "
    for line in out.splitlines():
        if marker in line:
            command = line.split(marker, 1)[1]
            if command.endswith(_ANSI_RESET_SUFFIX):
                command = command[: -len(_ANSI_RESET_SUFFIX)]
            return command.strip()
    raise AssertionError(f"continue-on-error hint command not found in output:\n{out}")


def _extract_env_path_arg(command: str) -> str:
    """Pull the single-quoted value of ieasyhydroforecast_env_file_path=...

    out of an extracted hint `command` string. The env path is always the
    first token (see emit_continue_on_error_hint's prefix construction),
    and none of the paths built in the tests that use this helper contain a
    real single-quote character, so a plain substring search between the
    opening and the next closing quote is exact -- no need to reproduce
    shell_quote's `'\''`-escaping logic here.
    """
    prefix = "ieasyhydroforecast_env_file_path='"
    assert command.startswith(prefix), (
        f"hint command does not start with the env path assignment: {command!r}"
    )
    rest = command[len(prefix) :]
    end = rest.index("'")
    return rest[:end]


def _run_hint_command_verbatim(command: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    """Execute an extracted hint command line EXACTLY as printed.

    Round-5 review finding 1: the previous version of this test claimed to
    execute the printed command but actually parsed the string and
    reconstructed a `main <args>` function call after re-sourcing the
    script with its own overrides -- it never ran the literal text an
    operator would paste, which is exactly why the unquoted-interpolation
    defect survived review. This runs it for real, through a shell, from a
    directory that is NOT the repo root, and does not pre-seed any of the
    variables the command itself interpolates (ieasyhydroforecast_env_file_
    path, SAPPHIRE_PREDICTION_MODE) -- proving the command is both
    safe (no injected content can run) and self-sufficient (it supplies
    everything validate_env needs on its own).

    `command`'s script path is `${SCRIPT_DIR}/run_locally.sh` as captured
    at hint-emission time -- for every test in this file that is the
    synth_tree fixture's `script_dir/run_locally.sh` symlink (SCRIPT_DIR is
    always overridden to that path before dispatch), so running it reaches
    the same synthetic module stubs the first run used, with no sourcing or
    override needed here.
    """
    env = os.environ.copy()
    for var in _ISOLATE_ENV_VARS:
        env.pop(var, None)
    env.pop("ieasyhydroforecast_env_file_path", None)

    return subprocess.run(
        ["bash", "-c", command],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def _real_apps_logs_snapshot() -> dict[str, tuple[int, int]]:
    """Map each entry name in apps/logs/ to (size, mtime_ns).

    A directory-entry-name-only snapshot (the previous version of this
    fixture) misses a test that appends to an EXISTING file -- e.g. a
    module-level TimedRotatingFileHandler bound to the real apps/logs/log
    that a test writes into: the file was already there before the test,
    so its name alone doesn't change. (size, mtime_ns) per entry catches
    that without the cost of hashing file contents -- apps/logs/log can be
    multiple MB, and this fixture runs on every test in this file.
    """
    if not REAL_LOG_DIR.exists():
        return {}
    snapshot = {}
    for entry in REAL_LOG_DIR.iterdir():
        try:
            stat = entry.stat()
        except OSError:
            # Entry vanished between iterdir() and stat() -- treat as
            # "no stable info", which still can't spuriously match a
            # differently-sized/timestamped post-test entry.
            continue
        snapshot[entry.name] = (stat.st_size, stat.st_mtime_ns)
    return snapshot


@pytest.fixture(autouse=True)
def protect_real_apps_logs():
    """Fail loudly if a test writes into the live apps/logs/ directory.

    apps/logs/ is the operator's real log directory -- every test here must
    override LOG_DIR/LOG_FILE after sourcing, exactly as instructed. This
    fixture is the verification: it snapshots apps/logs/ before and after
    every single test and fails if anything changed -- including a test
    that only APPENDS to an existing file there, which a name-only
    directory-entry comparison would miss (see _real_apps_logs_snapshot).
    """
    before = _real_apps_logs_snapshot()
    yield
    after = _real_apps_logs_snapshot()
    assert after == before, (
        "A test wrote into the live apps/logs/ directory: "
        f"added/removed entries = {after.keys() ^ before.keys()}, "
        "changed entries (size, mtime_ns) = "
        f"{ {name: (before.get(name), after.get(name)) for name in after.keys() & before.keys() if after[name] != before[name]} }"
    )


# ---------------------------------------------------------------------------
# Group A -- the --continue-on-error hint
# ---------------------------------------------------------------------------


class TestContinueOnErrorHint:
    """The hint is emitted once from main(), after dispatch, before
    print_summary, gated on PIPELINE_ABORTED == true -- a fact recorded by
    the CONTINUE_ON_ERROR guard idiom itself at the abort site (not an
    inference from the target name). PIPELINE_ABORTED can only become true
    when CONTINUE_ON_ERROR is false, so the gate needs no extra condition.
    """

    HINT_TEXT = "stopped at its first failing module"

    def test_fail_fast_target_without_flag_emits_hint_once(self, synth_tree):
        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "daily")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert out.count(self.HINT_TEXT) == 1
        # Round-5 review finding 1b: the script path must be the absolute
        # SCRIPT_DIR-derived path (cwd-independent), not a literal
        # "apps/run_locally.sh" relative fragment -- and single-quoted
        # (finding 1a).
        assert f"bash '{synth_tree.script_dir}/run_locally.sh' --continue-on-error 'daily'" in out

    def test_continue_on_error_suppresses_hint_but_still_exits_nonzero(self, synth_tree):
        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "daily", continue_on_error=True)
        out = result.stdout + result.stderr

        assert self.HINT_TEXT not in out
        # An earlier draft of this issue wrongly claimed --continue-on-error
        # makes a failing run exit 0 -- it must not.
        assert result.returncode != 0
        # And it must be because later modules genuinely ran, not because
        # the run silently stopped without recording anything.
        assert any("module=machine_learning" in ln for ln in synth_tree.calls())

    def test_single_module_target_failure_emits_no_hint(self, synth_tree):
        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "preprocessing_runoff")

        assert result.returncode != 0
        # A single-module target's dispatch arm assigns exit_code directly
        # (`run_X || exit_code=$?`), never going through the
        # CONTINUE_ON_ERROR guard idiom, so PIPELINE_ABORTED stays false.
        assert self.HINT_TEXT not in (result.stdout + result.stderr)

    def test_all_target_short_term_failure_emits_hint(self, synth_tree):
        """Defect (a): `all` was excluded from the old hardcoded fail-fast
        list, but when preprocessing_runoff fails, run_short_term_pipeline's
        own guard idiom aborts it -- genuinely skipping gateway/forecasting/
        postprocessing/validation for the short-term phase -- before run_all
        goes on to run long-term regardless. PIPELINE_ABORTED is set at that
        abort site regardless of which top-level target called in, so the
        hint now fires even though `all` itself never touches the guard
        idiom directly.
        """
        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "all")

        assert result.returncode != 0
        assert self.HINT_TEXT in (result.stdout + result.stderr)
        # run_all always runs the long-term phase after short-term,
        # regardless of a short-term failure -- that part of the pipeline
        # was NOT skipped, even though the short-term phase genuinely was.
        assert any("module=long_term_forecasting" in ln for ln in synth_tree.calls())
        # But the short-term modules after preprocessing_runoff really were
        # skipped.
        assert not any("module=linear_regression" in ln for ln in synth_tree.calls())

    def test_yearly_snow_norms_failure_emits_hint_and_skips_skill_metrics(self, synth_tree):
        """Defect (b): `yearly` was excluded from the old hardcoded fail-fast
        list, but run_yearly_pipeline has two guarded steps -- if snow norms
        fails, skill metrics is genuinely skipped, and the operator got no
        hint under the old inference-based gate.
        """
        synth_tree.override(
            "preprocessing_gateway",
            'if [ "$script" = "recalculate_snow_norms.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "yearly")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert self.HINT_TEXT in out
        calls = synth_tree.calls()
        assert any("script=recalculate_snow_norms.py" in ln for ln in calls)
        assert not any("script=recalculate_skill_metrics.py" in ln for ln in calls), (
            "skill metrics ran despite snow norms aborting the yearly pipeline"
        )

    def test_yearly_last_step_failure_emits_hint_without_claiming_skipped_modules(self, synth_tree):
        """Defect (c): when the FINAL guarded step of a pipeline fails,
        nothing remains to skip, so the hint text must not assert that
        remaining modules did not run -- that would be knowingly false.
        """
        synth_tree.override(
            "postprocessing_forecasts",
            'if [ "$script" = "recalculate_skill_metrics.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "yearly")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        # Both yearly steps ran -- skill metrics (the last one) is what
        # failed, nothing was left to skip.
        calls = synth_tree.calls()
        assert any("script=recalculate_snow_norms.py" in ln for ln in calls)
        assert any("script=recalculate_skill_metrics.py" in ln for ln in calls)
        # The hint still fires (a real abort happened)...
        assert self.HINT_TEXT in out
        # ...but must not claim modules remained unrun. Neither hint line
        # may assert that anything "remained" or was left to run "anyway"
        # -- the offer to use --continue-on-error must stand on its own,
        # without implying there is necessarily unrun work waiting behind
        # the failure.
        assert "did not run" not in out
        assert "remaining modules" not in out
        assert "modules anyway" not in out

    def test_hint_command_is_actually_runnable_as_printed(self, synth_tree):
        """Round-4 review finding 3: 'The test merely matches the string and
        never executes the suggested command.' Round-5 finding 1 caught a
        REAL defect that finding-3's own fix let through: the previous
        version of this test extracted the printed command, then
        RECONSTRUCTED a `main <args>` call by re-sourcing the script with
        its own overrides -- it never executed the literal text an operator
        would paste, so unquoted interpolation (a space or `;` in the env
        path corrupting the command, or worse, executing) was invisible to
        it.

        This version extracts the literal command and runs it EXACTLY as
        printed through `bash -c` (via _run_hint_command_verbatim), from a
        working directory that is NOT the repo root (proving finding 1b:
        cwd-independence), without pre-seeding ieasyhydroforecast_env_file_
        path/SAPPHIRE_PREDICTION_MODE in the child environment --
        proving the command is self-sufficient: it supplies everything
        validate_env needs on its own, then genuinely proceeds past the
        module that failed on the first run.
        """
        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        first = run_main(synth_tree, "daily")
        out = first.stdout + first.stderr
        assert first.returncode != 0

        command = _extract_hint_command(out)
        assert command.startswith("ieasyhydroforecast_env_file_path="), (
            f"hint command does not interpolate the env file path: {command!r}"
        )
        assert f"'{synth_tree.env_file}'" in command, (
            "hint command's env file path does not match the path this run "
            f"actually used: {command!r} vs {synth_tree.env_file}"
        )
        assert f"'{synth_tree.script_dir}/run_locally.sh'" in command, (
            f"hint command's script path is not the expected absolute path: {command!r}"
        )
        assert command.endswith("--continue-on-error 'daily'")

        # Run a directory that is NOT the repo root -- the whole point of
        # finding 1b is that the printed command must not silently depend
        # on the operator's cwd.
        rerun = _run_hint_command_verbatim(command, cwd=synth_tree.script_dir.parent)
        rerun_out = rerun.stdout + rerun.stderr

        # It must NOT die in validate_env for a missing/unset env file --
        # that was the entire round-4 bug: the old hint printed a command
        # with no env var at all, so validate_env failed before
        # --continue-on-error ever had a chance to matter.
        assert "ieasyhydroforecast_env_file_path is not set" not in rerun_out, rerun_out
        assert "Env file not found" not in rerun_out, rerun_out
        assert "No such file or directory" not in rerun_out, rerun_out

        # And it must genuinely proceed past preprocessing_runoff (the
        # module that failed on the first run) into later Phase-3 modules
        # -- proving --continue-on-error took effect, not merely that
        # validation passed.
        calls = synth_tree.calls()
        assert any("module=machine_learning" in ln for ln in calls), (
            "re-running the hint's own printed command did not get past "
            f"the failing module. Output:\n{rerun_out}"
        )

    def test_hint_command_survives_space_and_metacharacter_in_env_path(self, synth_tree):
        """Round-5 review finding 1a: unquoted interpolation of
        ieasyhydroforecast_env_file_path is a real hazard, not a
        theoretical one -- a space breaks the printed command (exit 127),
        and `;`/backticks/$(...) in the path would EXECUTE that content
        when an operator pastes the printed line into a shell, since the
        hint is printed specifically to be pasted.

        Builds the synthetic env file at a path containing a space, a `;`,
        AND a `$(...)` substring all at once, then proves the printed
        command still executes correctly (reaches machine_learning) and
        that the injected `touch` never ran. The injected command uses a
        bare (path-free) filename -- a directory NAME cannot itself contain
        "/", and every rerun in this test uses the same cwd
        (synth_tree.script_dir.parent), so the marker's location is
        unambiguous regardless of where in the weird name it fires from.
        """
        weird_dir = synth_tree.script_dir.parent / "op env; $(touch INJECTED_BY_UNQUOTED_HINT)"
        weird_dir.mkdir()
        weird_env_file = weird_dir / "test.env"
        weird_env_file.write_text(synth_tree.env_file.read_text())
        marker = synth_tree.script_dir.parent / "INJECTED_BY_UNQUOTED_HINT"

        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        first = run_main(
            synth_tree,
            "daily",
            extra_env={"ieasyhydroforecast_env_file_path": str(weird_env_file)},
        )
        out = first.stdout + first.stderr
        assert first.returncode != 0
        assert not marker.exists(), (
            "the injected touch ran while emitting/logging the hint itself, "
            "before the command was ever re-executed"
        )

        command = _extract_hint_command(out)
        assert f"'{weird_env_file}'" in command, (
            f"env path with space/metacharacters not safely quoted in: {command!r}"
        )

        rerun = _run_hint_command_verbatim(command, cwd=synth_tree.script_dir.parent)
        rerun_out = rerun.stdout + rerun.stderr

        assert not marker.exists(), (
            "shell metacharacter/command-substitution in the env path "
            f"executed when the printed hint command was run verbatim. Output:\n{rerun_out}"
        )
        assert "Env file not found" not in rerun_out, rerun_out
        calls = synth_tree.calls()
        assert any("module=machine_learning" in ln for ln in calls), (
            "re-running the hint command with a space/metacharacter env "
            f"path did not get past the failing module. Output:\n{rerun_out}"
        )

    def test_hint_command_survives_backslash_x27_escape_in_env_path(self, synth_tree):
        """Round-6 review finding 1: shell_quote is correct in isolation, but
        emit_continue_on_error_hint emits its line via `log WARN`, and
        log() rendered with `echo -e`, which reinterprets backslash escape
        sequences IN THE MESSAGE -- undoing shell_quote's protection. If the
        env path's text contains the literal 4-character sequence `\\x27`,
        echo -e's hex-escape interpretation turns it into a real apostrophe
        BEFORE the line is even printed, closing shell_quote's single-quote
        wrapping early. Everything the attacker placed after that point in
        the path text then becomes live, unquoted shell text once pasted.

        Reproduced directly: pre-fix, pasting the printed line for this
        exact path runs `touch <marker>`. This test must FAIL against the
        pre-fix code (verified before applying the fix) and pass after.
        """
        marker_name = "INJECTED_BY_BACKSLASH_X27_ESCAPE"
        # Directory name literally contains `\x27` followed by a
        # semicolon/command/comment -- echo -e's hex-escape interpretation
        # of \x27 turns it into a real single quote, closing shell_quote's
        # quoting early and exposing the rest as live shell text (the `;`
        # separates commands, `touch <marker>` runs, `;#` comments out the
        # remainder of the line).
        weird_dir = synth_tree.script_dir.parent / ("op" + "\\x27;touch " + marker_name + ";#")
        weird_dir.mkdir()
        weird_env_file = weird_dir / "test.env"
        weird_env_file.write_text(synth_tree.env_file.read_text())
        marker = synth_tree.script_dir.parent / marker_name

        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        first = run_main(
            synth_tree,
            "daily",
            extra_env={"ieasyhydroforecast_env_file_path": str(weird_env_file)},
        )
        out = first.stdout + first.stderr
        assert first.returncode != 0
        assert not marker.exists(), (
            "the injected touch ran while emitting/logging the hint itself, "
            "before the command was ever re-executed"
        )

        command = _extract_hint_command(out)
        env_path_in_command = _extract_env_path_arg(command)
        assert env_path_in_command == str(weird_env_file), (
            "the \\x27 escape sequence in the env path was reinterpreted "
            f"while rendering the log line, corrupting the printed path: {command!r}"
        )
        assert command.endswith("--continue-on-error 'daily'"), (
            f"hint command was truncated or corrupted: {command!r}"
        )

        rerun = _run_hint_command_verbatim(command, cwd=synth_tree.script_dir.parent)
        rerun_out = rerun.stdout + rerun.stderr

        assert not marker.exists(), (
            "the \\x27 escape sequence in the env path closed shell_quote's "
            f"quoting early, executing injected content when the printed hint "
            f"command was run verbatim. Output:\n{rerun_out}"
        )
        assert "Env file not found" not in rerun_out, rerun_out
        calls = synth_tree.calls()
        assert any("module=machine_learning" in ln for ln in calls), (
            "re-running the hint command with a \\x27 escape sequence in the "
            f"env path did not get past the failing module. Output:\n{rerun_out}"
        )

    def test_hint_command_survives_backslash_c_escape_in_env_path(self, synth_tree):
        """Round-6 review finding 1 (companion case): `\\c` is echo -e's
        'stop output here, no trailing newline' escape. If the env path
        contains it, pre-fix log() truncates the ENTIRE hint line -- not
        just the path -- dropping the `--continue-on-error '<target>'` tail
        (and even the newline, so the next log() call's text gets glued
        onto the same line). The operator would paste a syntactically
        broken/incomplete command rather than something merely wrong.

        This test must FAIL against the pre-fix code (verified before
        applying the fix) and pass after.
        """
        weird_dir = synth_tree.script_dir.parent / "op\\ctruncation_test"
        weird_dir.mkdir()
        weird_env_file = weird_dir / "test.env"
        weird_env_file.write_text(synth_tree.env_file.read_text())

        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        first = run_main(
            synth_tree,
            "daily",
            extra_env={"ieasyhydroforecast_env_file_path": str(weird_env_file)},
        )
        out = first.stdout + first.stderr
        assert first.returncode != 0

        command = _extract_hint_command(out)
        env_path_in_command = _extract_env_path_arg(command)
        assert env_path_in_command == str(weird_env_file), (
            f"the \\c escape sequence in the env path corrupted the rendered log line: {command!r}"
        )
        assert command.endswith("--continue-on-error 'daily'"), (
            f"hint command was truncated by a \\c escape sequence: {command!r}"
        )

        rerun = _run_hint_command_verbatim(command, cwd=synth_tree.script_dir.parent)
        rerun_out = rerun.stdout + rerun.stderr
        assert "Env file not found" not in rerun_out, rerun_out
        calls = synth_tree.calls()
        assert any("module=machine_learning" in ln for ln in calls), (
            "re-running the hint command with a \\c escape sequence in the "
            f"env path did not get past the failing module. Output:\n{rerun_out}"
        )

    def test_hint_command_resolves_relative_env_path_to_absolute(self, synth_tree, tmp_path):
        """Round-6 review 'ALSO': validate_env accepts a RELATIVE
        ieasyhydroforecast_env_file_path (it only checks `-f`, which
        resolves fine against the run's own cwd) but the hint is printed
        specifically to be pasted into a shell session later -- possibly
        from a different cwd, the same class of defect already fixed for
        the script path via SCRIPT_DIR (round-5 finding 1b).
        emit_continue_on_error_hint must resolve a relative env path to
        absolute before interpolating it. This does not change what
        validate_env itself accepts.
        """
        operator_cwd = tmp_path / "operator_cwd"
        (operator_cwd / "envs").mkdir(parents=True)
        relative_env_file = operator_cwd / "envs" / "test.env"
        relative_env_file.write_text(synth_tree.env_file.read_text())
        relative_env_path = "envs/test.env"

        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        first = run_main(
            synth_tree,
            "daily",
            extra_env={"ieasyhydroforecast_env_file_path": relative_env_path},
            cwd=operator_cwd,
        )
        out = first.stdout + first.stderr
        assert first.returncode != 0
        assert "Env file not found" not in out, (
            f"validate_env rejected the relative env path from its own cwd: {out}"
        )

        command = _extract_hint_command(out)
        env_path_in_command = _extract_env_path_arg(command)
        assert env_path_in_command.startswith("/"), (
            "hint command still interpolates the RELATIVE env path verbatim "
            f"instead of resolving it to absolute: {command!r}"
        )
        assert env_path_in_command != relative_env_path

        # Run the printed command from a cwd that is NOT the one the
        # original run used -- proving the absolute path the hint printed
        # survives the cwd change, unlike the relative input that produced it.
        rerun = _run_hint_command_verbatim(command, cwd=synth_tree.script_dir.parent)
        rerun_out = rerun.stdout + rerun.stderr
        assert "ieasyhydroforecast_env_file_path is not set" not in rerun_out, rerun_out
        assert "Env file not found" not in rerun_out, rerun_out
        calls = synth_tree.calls()
        assert any("module=machine_learning" in ln for ln in calls), (
            "re-running the hint command (built from a relative env path) "
            f"from a different cwd did not get past the failing module. "
            f"Output:\n{rerun_out}"
        )


# ---------------------------------------------------------------------------
# Group B -- bare `machine_learning` target mode resolution
# ---------------------------------------------------------------------------


class TestMachineLearningBareTargetModes:
    """resolve_ml_bare_target_modes validates SAPPHIRE_PREDICTION_MODE for
    the bare `machine_learning` single-module target, which has no outer
    mode loop to resolve it the way the daily/maintenance pipelines do.

    Owner decision (2026-09-09, replacing the removed per-mode ML override
    variable): PENTAD/DECAD resolve to themselves, BOTH resolves to
    (PENTAD DECAD), and unset/empty is a hard error -- there is no
    silently-picked default horizon for this target any more.
    """

    def test_unset_mode_errors_names_variable_and_invokes_no_module(self, synth_tree):
        """Acceptance criterion 6: SAPPHIRE_PREDICTION_MODE unset must exit
        non-zero, name SAPPHIRE_PREDICTION_MODE and its valid values, and
        invoke no module at all -- reinstating a silent default (the
        removed override variable's old derived behaviour) must make this
        fail.
        """
        result = run_main(synth_tree, "machine_learning")
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "SAPPHIRE_PREDICTION_MODE" in out
        assert "PENTAD" in out
        assert "DECAD" in out
        assert "BOTH" in out
        assert not any("module=machine_learning" in ln for ln in synth_tree.calls())

    def test_explicit_pentad_runs_once_as_canonical_decad(self, synth_tree):
        """ML-020 P0: any valid requested mode runs ML exactly once as the
        canonical DECAD generation. PENTAD input must produce a single DECAD
        ML call, not a PENTAD call.
        """
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD"}
        )

        assert result.returncode == 0, result.stdout + result.stderr
        modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert modes == ["DECAD"]

    def test_explicit_decad_runs_once_for_decad(self, synth_tree):
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "DECAD"}
        )

        assert result.returncode == 0, result.stdout + result.stderr
        modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert modes == ["DECAD"]

    def test_both_mode_runs_canonical_decad_once(self, synth_tree):
        """ML-020 P0: BOTH input runs the canonical DECAD generation exactly
        once, not a PENTAD call followed by a DECAD call.
        """
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"}
        )

        assert result.returncode == 0, result.stdout + result.stderr
        modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert modes == ["DECAD"]

    def test_invalid_prediction_mode_errors_and_never_invokes(self, synth_tree):
        """resolve_ml_bare_target_modes keeps its pre-existing rejection of
        an out-of-domain SAPPHIRE_PREDICTION_MODE value (unchanged by the
        override-variable removal)."""
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "JUNK"}
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert "SAPPHIRE_PREDICTION_MODE" in out
        assert "JUNK" in out
        assert not any("module=machine_learning" in ln for ln in synth_tree.calls())

    def test_ml_failure_surfaces_as_nonzero_exit(self, synth_tree):
        """ML-020 P0: a DECAD ML failure on the bare `machine_learning`
        target surfaces as a nonzero exit (the failure is recorded, not
        swallowed), and exactly one ML call is made.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"}
        )

        assert result.returncode != 0
        modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert modes == ["DECAD"]

    @staticmethod
    def _validation_calls(tree: SynthTree) -> list[str]:
        """Calls to validate_pipeline.py (run via the postprocessing_forecasts
        stub, per run_module_validation's run_in_venv invocation).
        """
        return [
            ln
            for ln in tree.calls()
            if "module=postprocessing_forecasts" in ln and "validate_pipeline.py" in ln
        ]

    def test_validation_uses_the_mode_ml_actually_ran_under(self, synth_tree):
        """Regression for the bug where main()'s machine_learning) case
        restored SAPPHIRE_PREDICTION_MODE to original_mode BEFORE calling
        run_module_validation. Since the bare target now requires an
        explicit mode (unset is an error -- see
        test_unset_mode_errors_names_variable_and_invokes_no_module), this
        drives it with SAPPHIRE_PREDICTION_MODE=BOTH explicitly, so that
        original_mode (the raw, pre-resolution value captured at
        `local original_mode="${SAPPHIRE_PREDICTION_MODE:-}"`, i.e. the
        literal string "BOTH") DIFFERS from every mode ML actually ran
        under (PENTAD, then DECAD, per resolve_ml_bare_target_modes). A
        single-valued mode (e.g. PENTAD) would make original_mode and the
        mode ML ran under identical, so restoring original_mode before
        validation would produce the same observation as the fix -- this
        choice keeps the regression detectable: moving the restoration
        line (`export SAPPHIRE_PREDICTION_MODE="$original_mode"`) ahead of
        the validation loop would make every validation call report
        mode=BOTH instead of PENTAD/DECAD, which the assertions below would
        catch.
        """
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"}
        )

        assert result.returncode == 0, result.stdout + result.stderr
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        validation_modes = [_mode_of(ln) for ln in self._validation_calls(synth_tree)]

        assert ml_modes, "machine_learning stub was never invoked"
        assert validation_modes, "validate_pipeline.py was never invoked"
        # ML-020 P0: one canonical DECAD run regardless of BOTH input.
        assert ml_modes == ["DECAD"], ml_modes
        assert validation_modes == ml_modes

    def test_decad_run_validates_under_decad(self, synth_tree):
        """ML-020 P0: the single DECAD run is validated under DECAD. A failed
        ML run still triggers validation (at the mode ML actually ran under).
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"}
        )

        assert result.returncode != 0
        validation_modes = [_mode_of(ln) for ln in self._validation_calls(synth_tree)]
        assert validation_modes == ["DECAD"]

    def test_decad_validation_failure_is_reported_with_label(self, synth_tree):
        """ML-020 P0: the single DECAD validation failure surfaces with its
        own labelled row and error details.
        """
        synth_tree.override(
            "postprocessing_forecasts",
            textwrap.dedent(
                """\
                case "$script" in
                    */validate_pipeline.py)
                        if [ "$SAPPHIRE_PREDICTION_MODE" = "DECAD" ]; then
                            echo "DECAD_VALIDATION_FAILURE_MARKER"
                            exit 1
                        fi
                        ;;
                esac
                """
            ),
        )
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"}
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0
        # One DECAD validation ran.
        validation_modes = [_mode_of(ln) for ln in self._validation_calls(synth_tree)]
        assert validation_modes == ["DECAD"]

        assert "api_validation (machine_learning DECAD): FAIL" in out

        assert "VALIDATION ERROR DETAILS" in out
        details = out.split("VALIDATION ERROR DETAILS", 1)[1]
        assert "DECAD_VALIDATION_FAILURE_MARKER" in details

    def test_decad_failure_produces_labelled_module_row(self, synth_tree):
        """ML-020 P0: the single canonical DECAD run produces a suffixed
        PIPELINE SUMMARY row and a MODULE ERROR DETAILS heading on failure.
        Anti-vacuity: the old unsuffixed 'machine_learning' label must not appear.
        """
        synth_tree.override(
            "machine_learning",
            (
                'if [ "$SAPPHIRE_PREDICTION_MODE" = "DECAD" ]; then\n'
                "    echo DECAD_MODULE_FAILURE_MARKER_71ac\n"
                "    exit 1\n"
                "fi"
            ),
        )
        result = run_main(
            synth_tree, "machine_learning", extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"}
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]

        assert "machine_learning (DECAD): FAIL" in out, out
        # Anti-vacuity: the old collapsed, unsuffixed label must not appear.
        assert "machine_learning: FAIL" not in out, out

        assert "MODULE ERROR DETAILS" in out, out
        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "--- machine_learning (DECAD) ---" in details, details
        assert "DECAD_MODULE_FAILURE_MARKER_71ac" in details, details


class TestStaleMlModeEnvVarIsInert:
    """The per-mode ML override variable (formerly ML_MODE) was removed
    entirely from run_locally.sh's logic -- but nothing in this file
    previously set ML_MODE, so an implementation that kept the variable
    alive with a new default of BOTH would have passed every test that
    existed before these. That is exactly the shape of the risk an
    operator with a stale `export ML_MODE=DECAD` left in their shell
    profile poses: since ML_MODE was removed from conftest.py's
    _ISOLATE_ENV_VARS (it is no longer a variable run_locally.sh's own
    logic ever reads, so there is nothing left to isolate it FROM), an
    ambient value can reach the script -- these tests pin that it has no
    effect once it gets there, by setting it explicitly via `extra_env`
    (the same mechanism an ambient shell export would use) and proving the
    dispatched modes are governed by SAPPHIRE_PREDICTION_MODE alone.
    """

    def test_stale_ml_mode_decad_does_not_affect_canonical_decad(self, synth_tree):
        """ML_MODE=DECAD is inert. With SAPPHIRE_PREDICTION_MODE=BOTH on
        `short-term`, ML must run once as canonical DECAD (ML-020 P0) --
        ML_MODE has no effect. A reinstated ML_MODE filter would either drop
        the DECAD run or add a spurious PENTAD run; this test catches both.
        """
        result = run_main(
            synth_tree,
            "short-term",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH", "ML_MODE": "DECAD"},
        )

        assert result.returncode == 0, result.stdout + result.stderr
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"], ml_modes

    def test_stale_ml_mode_pentad_does_not_suppress_decad(self, synth_tree):
        """ML_MODE=PENTAD used to mean "only run ML for PENTAD". With
        SAPPHIRE_PREDICTION_MODE=DECAD, ML must still run for DECAD -- a
        reinstated filter comparing the current mode against ML_MODE would
        instead skip it, leaving no machine_learning calls at all.
        """
        result = run_main(
            synth_tree,
            "short-term",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "DECAD", "ML_MODE": "PENTAD"},
        )

        assert result.returncode == 0, result.stdout + result.stderr
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"], ml_modes

    def test_stale_ml_mode_junk_does_not_reject_or_skip_dispatch(self, synth_tree):
        """ML_MODE used to have its own domain check (INFRA-039 Block 2,
        removed alongside the variable). An out-of-domain value must not
        newly reject or skip a target that dispatches machine_learning --
        there is no validation left that even looks at this variable.
        """
        result = run_main(
            synth_tree,
            "short-term",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD", "ML_MODE": "JUNK"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "ML_MODE" not in out, out
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"], ml_modes


# ---------------------------------------------------------------------------
# Group B2 -- ML-021: exit 5 (DB save failed, CSV still written) must not
# stop the remaining models, and the PENTAD/DECAD horizon loops must not
# stop the next horizon. See "Owner decisions taken 2026-09-08" (decisions
# 3 and 4) and "Scope of decision 4 -- which loops" in
# doc/plans/issues/high_prio_gi_draft_ml_forecast_api_write_silent_success.md.
# ---------------------------------------------------------------------------


class TestMachineLearningExitFiveAndHorizonContinuation:
    """run_machine_learning's model x script loop (run_locally.sh) treats
    exit 5 as "recorded, keep going" and every other non-zero as fail-fast
    (unchanged) -- this is decision 3. Independently, every PENTAD/DECAD
    horizon dispatch loop must let DECAD run even if PENTAD's ML step
    failed -- this is decision 4. `ml_models` (a `run_main` addition made
    for these tests) gives ML_MODELS more than one entry so a stub's
    `$SAPPHIRE_MODEL_TO_USE` branch can fail exactly one model and prove
    the others still ran.
    """

    def test_exit_five_does_not_stop_remaining_models(self, synth_tree):
        """Pins run_locally.sh's run_machine_learning: a script exiting 5
        for one model (TFT) must not `break 2` out of the model loop --
        TIDE and TSMIXER must still be invoked, and the module result must
        still be reported as a failure (the DB save failure is recorded,
        not swallowed). Reverting the exit-5 special case in
        run_machine_learning (making it `break 2` like every other
        non-zero) makes this fail: only 1 call would be logged instead of
        3, even though the overall run would still be non-zero.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$SAPPHIRE_MODEL_TO_USE" = "TFT" ]; then exit 5; fi',
        )
        result = run_main(
            synth_tree,
            "machine_learning",
            ml_models=["TFT", "TIDE", "TSMIXER"],
            # The bare target requires an explicit mode now (unset is an
            # error -- see TestMachineLearningBareTargetModes); the choice
            # of PENTAD vs DECAD is irrelevant to what this test pins.
            extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD"},
        )

        # The DB save failure must still surface as an overall failure.
        assert result.returncode != 0, result.stdout + result.stderr
        # All three models were invoked -- TFT's exit 5 did not stop the
        # remaining two from computing and writing their CSV backups.
        calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(calls) == 3, synth_tree.calls()

    def test_other_nonzero_still_fails_fast_and_skips_remaining_models(self, synth_tree):
        """Companion to the exit-5 test above: a non-5, non-zero exit code
        (e.g. 1 -- a genuine computation failure) must keep today's break-2
        fail-fast behaviour. Only TFT (first in ML_MODELS) is invoked;
        TIDE and TSMIXER never run. This is the guard against a blanket
        "continue on any failure" -- if run_machine_learning's `elif
        [ $script_rc -ne 0 ]` branch were ever changed to also swallow
        e.g. exit 1, this test would fail because TIDE/TSMIXER would then
        also be invoked.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$SAPPHIRE_MODEL_TO_USE" = "TFT" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree,
            "machine_learning",
            ml_models=["TFT", "TIDE", "TSMIXER"],
            extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD"},
        )

        assert result.returncode != 0, result.stdout + result.stderr
        calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(calls) == 1, synth_tree.calls()

    def test_ml_decad_failure_blocks_lr_pp_for_all_modes_by_default(self, synth_tree):
        """ML-020 P0: run_short_term_pipeline's shared DECAD ML run fails,
        and with CONTINUE_ON_ERROR=false (the default), LR and postprocessing
        must not run for any horizon -- the ml_failed gate blocks both PENTAD
        and DECAD LR/PP steps. The overall run exits nonzero.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree,
            "short-term",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"},
        )

        assert result.returncode != 0, result.stdout + result.stderr
        # One DECAD ML call, zero LR or postprocessing operational calls.
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]
        assert not any("module=linear_regression" in ln for ln in synth_tree.calls()), (
            "LR must not run when shared ML DECAD fails (CONTINUE_ON_ERROR=false)"
        )
        # postprocessing_operational.py (not validate_pipeline.py) must not run.
        assert not any(
            "module=postprocessing_forecasts" in ln and "postprocessing_operational.py" in ln
            for ln in synth_tree.calls()
        ), "postprocessing_forecasts (operational) must not run when shared ML DECAD fails"

    def test_continue_on_error_still_runs_lr_and_postprocessing_after_ml_failure(self, synth_tree):
        """Regression pin for a defect found in review of decision 4's first
        implementation: the four pipeline-loop sites originally replaced

            run_machine_learning || { [ "$CONTINUE_ON_ERROR" = false ] && { PIPELINE_ABORTED=true; return 1; }; }

        with a bare

            run_machine_learning || { continue; }

        which dropped the CONTINUE_ON_ERROR test entirely. That is correct
        for the default (CONTINUE_ON_ERROR=false -- decision 4: skip the
        rest of this horizon, move to the next mode) but wrong for
        --continue-on-error (CONTINUE_ON_ERROR=true): before ML-021, an ML
        failure under that flag fell through and run_linear_regression /
        run_postprocessing_forecasts still ran for that horizon -- the
        flag's whole purpose is "keep going despite failures". The bare
        `continue` skipped them instead, which is a regression for LR and
        postprocessing (non-ML modules ML-021 was never supposed to
        change). The fix is `[ "$CONTINUE_ON_ERROR" = false ] && continue`
        -- continue only when the flag is NOT set; fall through (run LR
        and postprocessing) when it is.

        Uses a single mode (PENTAD only, no BOTH) so this is purely about
        whether THIS horizon's LR/postprocessing still run after ITS OWN
        ML failure -- the BOTH case (ensuring a second horizon also runs)
        is pinned by
        test_both_mode_short_term_continue_on_error_runs_lr_pp_for_both_horizons
        below.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree,
            "short-term",
            continue_on_error=True,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD"},
        )

        # --continue-on-error never makes a failing run look successful.
        assert result.returncode != 0, result.stdout + result.stderr
        # But LR and postprocessing must still have run for PENTAD despite
        # the ML failure -- that is what --continue-on-error is for.
        assert any("module=linear_regression" in ln for ln in synth_tree.calls()), (
            synth_tree.calls()
        )
        assert any("module=postprocessing_forecasts" in ln for ln in synth_tree.calls()), (
            synth_tree.calls()
        )

    def test_ml_decad_failure_log_shows_in_error_details(self, synth_tree):
        """ML-020 P0: with the shared DECAD ML run failing on `short-term`,
        MODULE ERROR DETAILS shows the DECAD failure output, the PIPELINE
        SUMMARY row label carries the (DECAD) suffix, and the unsuffixed
        'machine_learning' label does not appear.
        """
        synth_tree.override(
            "machine_learning",
            (
                'if [ "$SAPPHIRE_PREDICTION_MODE" = "DECAD" ]; then\n'
                "    echo DECAD_ML_FAILURE_MARKER_c9f3\n"
                "    exit 1\n"
                "fi"
            ),
        )
        result = run_main(
            synth_tree,
            "short-term",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]

        assert "MODULE ERROR DETAILS" in out, out
        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "DECAD_ML_FAILURE_MARKER_c9f3" in details, details

        assert "machine_learning (DECAD): FAIL" in out, out
        assert "--- machine_learning (DECAD) ---" in details, details
        # Anti-vacuity: the old collapsed, unsuffixed label must not appear.
        assert "machine_learning: FAIL" not in out, out

    def test_maintenance_ml_decad_failure_log_shows_in_error_details(self, synth_tree):
        """ML-020 P0: `maintenance:machine_learning` runs canonical DECAD
        once. A DECAD failure shows its output in MODULE ERROR DETAILS with
        the (DECAD) suffix label. The old unsuffixed label must not appear.
        """
        synth_tree.override(
            "machine_learning",
            (
                'if [ "$SAPPHIRE_PREDICTION_MODE" = "DECAD" ]; then\n'
                "    echo DECAD_ML_MAINTENANCE_FAILURE_MARKER_e214\n"
                "    exit 1\n"
                "fi"
            ),
        )
        result = run_main(
            synth_tree,
            "maintenance:machine_learning",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]

        assert "MODULE ERROR DETAILS" in out, out
        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "DECAD_ML_MAINTENANCE_FAILURE_MARKER_e214" in details, details

        assert "machine_learning (maintenance) (DECAD): FAIL" in out, out
        assert "--- machine_learning (maintenance) (DECAD) ---" in details, details
        # Anti-vacuity: the old collapsed, unsuffixed maintenance label must not appear.
        assert "machine_learning (maintenance): FAIL" not in out, out

    def test_aggregate_maintenance_target_runs_ml_maintenance_as_canonical_decad(self, synth_tree):
        """ML-020 P0: the aggregate `maintenance` target (run_locally.sh's
        `maintenance)` case -> run_maintenance_pipeline) must run ML
        maintenance exactly once as canonical DECAD, regardless of
        SAPPHIRE_PREDICTION_MODE. With it unset, the canonical DECAD still
        runs (no WARN-and-default-PENTAD needed since the mode is fixed).
        """
        result = run_main(synth_tree, "maintenance")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert calls, "the aggregate maintenance target ran no ML maintenance at all"
        assert [_mode_of(ln) for ln in calls] == ["DECAD"]
        assert "machine_learning (maintenance) (DECAD): PASS" in out, out

    def test_daily_produces_two_distinctly_labelled_ml_rows_in_order(self, synth_tree):
        """ML-020 P0: `daily` runs ML once per phase (Phase 3 operational,
        Phase 4 maintenance), both as canonical DECAD -- two calls total,
        not four. Each produces a (DECAD)-suffixed PIPELINE SUMMARY row;
        the old unsuffixed labels must not appear.
        """
        result = run_main(synth_tree, "daily")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        ml_calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(ml_calls) == 2, ml_calls
        assert [_mode_of(ln) for ln in ml_calls] == ["DECAD", "DECAD"]

        expected_rows = [
            "machine_learning (DECAD): PASS",
            "machine_learning (maintenance) (DECAD): PASS",
        ]
        positions = [out.index(row) for row in expected_rows]
        assert positions == sorted(positions), (expected_rows, out)
        # Anti-vacuity: the old collapsed, unsuffixed labels must not appear.
        assert "machine_learning: PASS" not in out, out
        assert "machine_learning (maintenance): PASS" not in out, out

    def test_both_mode_short_term_continue_on_error_runs_lr_pp_for_both_horizons(self, synth_tree):
        """BOTH mode + --continue-on-error on `short-term`: when the shared
        DECAD ML run fails, LR and postprocessing run for BOTH the PENTAD
        and DECAD horizons (the ml_failed gate only skips them when
        CONTINUE_ON_ERROR=false). One canonical DECAD ML call; overall run
        still exits nonzero.

        Companion to test_ml_decad_failure_blocks_lr_pp_for_all_modes_by_
        default (default/fail-fast) and to
        test_continue_on_error_still_runs_lr_and_postprocessing_after_ml_
        failure (PENTAD single-horizon case). This test pins that the second
        horizon (DECAD) is also reached under --continue-on-error.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree,
            "short-term",
            continue_on_error=True,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"},
        )

        assert result.returncode != 0, result.stdout + result.stderr
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]
        # Operational LR (no --hindcast, identified by empty args field) must
        # run for BOTH PENTAD and DECAD horizons.
        op_lr = [
            ln
            for ln in synth_tree.calls()
            if "module=linear_regression" in ln and "args= lt_forecast_mode=" in ln
        ]
        assert len(op_lr) == 2, (
            f"LR must run for both PENTAD and DECAD horizons under --continue-on-error, "
            f"got: {op_lr}"
        )
        assert any("mode=PENTAD" in ln for ln in op_lr)
        assert any("mode=DECAD" in ln for ln in op_lr)
        # Operational postprocessing (postprocessing_operational.py) must run for both.
        op_pp = [
            ln
            for ln in synth_tree.calls()
            if "module=postprocessing_forecasts" in ln
            and "script=postprocessing_operational.py" in ln
        ]
        assert len(op_pp) == 2, (
            f"postprocessing_forecasts (operational) must run for both horizons, got: {op_pp}"
        )
        assert any("mode=PENTAD" in ln for ln in op_pp)
        assert any("mode=DECAD" in ln for ln in op_pp)

    def test_both_mode_maintenance_ml_failure_blocks_lr_pp_for_all_horizons_by_default(
        self, synth_tree
    ):
        """BOTH mode + default (CONTINUE_ON_ERROR=false) on aggregate
        `maintenance`: ML maintenance fails for the shared DECAD run.
        LR and postprocessing maintenance must not run for EITHER the
        PENTAD or DECAD horizon (ml_maint_failed=true + CONTINUE_ON_ERROR=
        false causes both per-mode loop iterations to skip via `continue`).
        Overall run exits nonzero; one canonical DECAD ML call; label
        carries the (DECAD) suffix.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree,
            "maintenance",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]
        assert "machine_learning (maintenance) (DECAD): FAIL" in out, out
        # LR maintenance (args=--hindcast) must not run for either PENTAD or DECAD.
        assert not any(
            "module=linear_regression" in ln and "args=--hindcast" in ln
            for ln in synth_tree.calls()
        ), (
            "LR maintenance must not run when ML maintenance DECAD fails "
            f"(CONTINUE_ON_ERROR=false): {synth_tree.calls()}"
        )
        # PP maintenance (postprocessing_maintenance.py) must not run for either horizon.
        assert not any(
            "module=postprocessing_forecasts" in ln and "script=postprocessing_maintenance.py" in ln
            for ln in synth_tree.calls()
        ), (
            "postprocessing_forecasts (maintenance) must not run when ML maintenance "
            f"DECAD fails: {synth_tree.calls()}"
        )

    def test_both_mode_maintenance_continue_on_error_runs_lr_pp_for_both_horizons(self, synth_tree):
        """BOTH mode + --continue-on-error on aggregate `maintenance`: ML
        maintenance fails for the shared DECAD run. With the flag, the
        ml_maint_failed gate does NOT skip the per-mode loop iterations --
        LR and postprocessing maintenance run for BOTH PENTAD and DECAD.
        Overall run still exits nonzero; one canonical DECAD ML call.
        """
        synth_tree.override(
            "machine_learning",
            'if [ "$script" = "recalculate_nan_forecasts.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree,
            "maintenance",
            continue_on_error=True,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "BOTH"},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_modes = [_mode_of(ln) for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD"]
        # LR maintenance (args=--hindcast) must run for both PENTAD and DECAD.
        lr_maint = [
            ln
            for ln in synth_tree.calls()
            if "module=linear_regression" in ln and "args=--hindcast" in ln
        ]
        assert len(lr_maint) == 2, (
            f"LR maintenance must run for PENTAD and DECAD under --continue-on-error, "
            f"got: {lr_maint}"
        )
        assert any("mode=PENTAD" in ln for ln in lr_maint)
        assert any("mode=DECAD" in ln for ln in lr_maint)
        # PP maintenance (postprocessing_maintenance.py) must run for both horizons.
        pp_maint = [
            ln
            for ln in synth_tree.calls()
            if "module=postprocessing_forecasts" in ln
            and "script=postprocessing_maintenance.py" in ln
        ]
        assert len(pp_maint) == 2, (
            f"postprocessing_forecasts (maintenance) must run for both horizons, got: {pp_maint}"
        )
        assert any("mode=PENTAD" in ln for ln in pp_maint)
        assert any("mode=DECAD" in ln for ln in pp_maint)

    def test_daily_phase3_ml_failure_skips_operational_lr_pp_but_phase4_still_runs(
        self, synth_tree
    ):
        """daily: Phase 3 canonical DECAD ML fails (first ML call, count=1);
        Phase 4 ML maintenance (second ML call, count=2) succeeds.
        With CONTINUE_ON_ERROR=false, Phase 3's LR/PP are skipped for both
        PENTAD and DECAD (ml_phase3_failed=true causes both loop iterations
        to skip via `continue`). Phase 4 is independent: its own ML
        maintenance succeeds, and LR/PP maintenance run for both horizons.

        Discriminates Phase 3 from Phase 4 by script signature:
        Phase 3 LR has no --hindcast (args= lt_forecast_mode=...);
        Phase 3 PP uses postprocessing_operational.py.
        Phase 4 LR has args=--hindcast; Phase 4 PP uses
        postprocessing_maintenance.py.

        The Phase 3 failure is staged via a call-count check on the shared
        call log: the printf in the stub writes the current call to the log
        BEFORE the decision runs, so on the first ML call the count is 1
        (fail), and on the second call the count is 2 (succeed).
        """
        call_log = str(synth_tree.call_log)
        synth_tree.override(
            "machine_learning",
            textwrap.dedent(
                f"""\
                ml_calls=$(grep -c "module=machine_learning" "{call_log}" 2>/dev/null || echo 0)
                if [ "$ml_calls" -le 1 ] && [ "$script" = "recalculate_nan_forecasts.py" ]; then
                    exit 1
                fi
                """
            ),
        )
        result = run_main(synth_tree, "daily")
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(ml_calls) == 2, (
            f"expected Phase 3 (fail) + Phase 4 (pass) = 2 ML calls, got {ml_calls}"
        )
        assert "machine_learning (DECAD): FAIL" in out, out
        assert "machine_learning (maintenance) (DECAD): PASS" in out, out
        # Phase 3 operational LR (empty args, no --hindcast) must NOT have run.
        assert not any(
            "module=linear_regression" in ln and "args= lt_forecast_mode=" in ln
            for ln in synth_tree.calls()
        ), (
            "Phase 3 operational LR must not run when Phase 3 ML fails "
            f"(CONTINUE_ON_ERROR=false): {synth_tree.calls()}"
        )
        # Phase 3 operational PP (postprocessing_operational.py) must NOT have run.
        assert not any(
            "module=postprocessing_forecasts" in ln and "script=postprocessing_operational.py" in ln
            for ln in synth_tree.calls()
        ), f"Phase 3 operational PP must not run when Phase 3 ML fails: {synth_tree.calls()}"
        # Phase 4 LR maintenance (--hindcast) must have run for both horizons.
        lr_maint = [
            ln
            for ln in synth_tree.calls()
            if "module=linear_regression" in ln and "args=--hindcast" in ln
        ]
        assert len(lr_maint) == 2, (
            f"Phase 4 LR maintenance must run for PENTAD and DECAD, got {lr_maint}"
        )
        # Phase 4 PP maintenance must have run.
        assert any(
            "module=postprocessing_forecasts" in ln and "script=postprocessing_maintenance.py" in ln
            for ln in synth_tree.calls()
        ), "Phase 4 PP maintenance must still run after Phase 3 ML failure"

    def test_daily_phase4_ml_maintenance_failure_does_not_undo_phase3_results(self, synth_tree):
        """daily: Phase 3 canonical DECAD ML succeeds (first ML call,
        count=1); Phase 4 ML maintenance fails (second ML call, count=2).
        Phase 3 LR/PP already ran before Phase 4 started -- operational LR
        runs for both PENTAD and DECAD, operational PP runs for both
        horizons. With CONTINUE_ON_ERROR=false, Phase 4 LR/PP maintenance
        are skipped.

        Mirror of test_daily_phase3_ml_failure_skips_operational_lr_pp_
        but_phase4_still_runs: here Phase 4 is the failing phase and Phase 3
        is the one whose completed results are unaffected.
        """
        call_log = str(synth_tree.call_log)
        synth_tree.override(
            "machine_learning",
            textwrap.dedent(
                f"""\
                ml_calls=$(grep -c "module=machine_learning" "{call_log}" 2>/dev/null || echo 0)
                if [ "$ml_calls" -ge 2 ] && [ "$script" = "recalculate_nan_forecasts.py" ]; then
                    exit 1
                fi
                """
            ),
        )
        result = run_main(synth_tree, "daily")
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(ml_calls) == 2, (
            f"expected Phase 3 (pass) + Phase 4 (fail) = 2 ML calls, got {ml_calls}"
        )
        assert "machine_learning (DECAD): PASS" in out, out
        assert "machine_learning (maintenance) (DECAD): FAIL" in out, out
        # Phase 3 operational LR ran for BOTH PENTAD and DECAD.
        op_lr = [
            ln
            for ln in synth_tree.calls()
            if "module=linear_regression" in ln and "args= lt_forecast_mode=" in ln
        ]
        assert len(op_lr) == 2, f"Phase 3 LR must have run for both PENTAD and DECAD, got {op_lr}"
        assert any("mode=PENTAD" in ln for ln in op_lr)
        assert any("mode=DECAD" in ln for ln in op_lr)
        # Phase 3 operational PP ran for BOTH horizons.
        op_pp = [
            ln
            for ln in synth_tree.calls()
            if "module=postprocessing_forecasts" in ln
            and "script=postprocessing_operational.py" in ln
        ]
        assert len(op_pp) == 2, f"Phase 3 PP must have run for PENTAD and DECAD, got {op_pp}"
        # Phase 4 LR maintenance (--hindcast) must NOT have run.
        assert not any(
            "module=linear_regression" in ln and "args=--hindcast" in ln
            for ln in synth_tree.calls()
        ), (
            "Phase 4 LR maintenance must not run when Phase 4 ML fails "
            f"(CONTINUE_ON_ERROR=false): {synth_tree.calls()}"
        )
        # Phase 4 PP maintenance must NOT have run.
        assert not any(
            "module=postprocessing_forecasts" in ln and "script=postprocessing_maintenance.py" in ln
            for ln in synth_tree.calls()
        ), f"Phase 4 PP maintenance must not run when Phase 4 ML fails: {synth_tree.calls()}"

    def test_daily_phase3_ml_failure_continue_on_error_runs_phase3_operational_lr_pp(
        self, synth_tree
    ):
        """daily + --continue-on-error: Phase 3 ML fails (first call), but
        LR and postprocessing run for BOTH PENTAD and DECAD (the
        ml_phase3_failed gate does NOT skip when CONTINUE_ON_ERROR=true).
        Phase 4 ML maintenance also runs independently. Overall exit is
        nonzero.
        """
        call_log = str(synth_tree.call_log)
        synth_tree.override(
            "machine_learning",
            textwrap.dedent(
                f"""\
                ml_calls=$(grep -c "module=machine_learning" "{call_log}" 2>/dev/null || echo 0)
                if [ "$ml_calls" -le 1 ] && [ "$script" = "recalculate_nan_forecasts.py" ]; then
                    exit 1
                fi
                """
            ),
        )
        result = run_main(synth_tree, "daily", continue_on_error=True)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        ml_calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(ml_calls) == 2, (
            f"expected 2 ML calls (Phase 3 fail + Phase 4 pass), got {ml_calls}"
        )
        # Phase 3 operational LR runs for BOTH horizons despite ML failure.
        op_lr = [
            ln
            for ln in synth_tree.calls()
            if "module=linear_regression" in ln and "args= lt_forecast_mode=" in ln
        ]
        assert len(op_lr) == 2, (
            f"Phase 3 LR must run for PENTAD and DECAD under --continue-on-error, got {op_lr}"
        )
        assert any("mode=PENTAD" in ln for ln in op_lr)
        assert any("mode=DECAD" in ln for ln in op_lr)
        # Phase 4 LR maintenance also ran (Phase 4 ML succeeded).
        assert any(
            "module=linear_regression" in ln and "args=--hindcast" in ln
            for ln in synth_tree.calls()
        ), "Phase 4 LR maintenance must also run"

    def test_daily_phase4_ml_maintenance_failure_continue_on_error_runs_phase4_maintenance_lr_pp(
        self, synth_tree
    ):
        """daily + --continue-on-error: Phase 4 ML maintenance fails (second
        call), but LR and postprocessing maintenance run for BOTH PENTAD and
        DECAD (the ml_phase4_failed gate does NOT skip when
        CONTINUE_ON_ERROR=true). Phase 3 already completed successfully.
        Overall exit is nonzero.
        """
        call_log = str(synth_tree.call_log)
        synth_tree.override(
            "machine_learning",
            textwrap.dedent(
                f"""\
                ml_calls=$(grep -c "module=machine_learning" "{call_log}" 2>/dev/null || echo 0)
                if [ "$ml_calls" -ge 2 ] && [ "$script" = "recalculate_nan_forecasts.py" ]; then
                    exit 1
                fi
                """
            ),
        )
        result = run_main(synth_tree, "daily", continue_on_error=True)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "machine_learning (maintenance) (DECAD): FAIL" in out, out
        ml_calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert len(ml_calls) == 2, ml_calls
        # Phase 4 LR maintenance (--hindcast) must run for PENTAD and DECAD.
        lr_maint = [
            ln
            for ln in synth_tree.calls()
            if "module=linear_regression" in ln and "args=--hindcast" in ln
        ]
        assert len(lr_maint) == 2, (
            f"Phase 4 LR maintenance must run for PENTAD and DECAD, got {lr_maint}"
        )
        assert any("mode=PENTAD" in ln for ln in lr_maint)
        assert any("mode=DECAD" in ln for ln in lr_maint)
        # Phase 4 PP maintenance must run for both horizons.
        pp_maint = [
            ln
            for ln in synth_tree.calls()
            if "module=postprocessing_forecasts" in ln
            and "script=postprocessing_maintenance.py" in ln
        ]
        assert len(pp_maint) == 2, (
            f"Phase 4 PP maintenance must run for PENTAD and DECAD, got {pp_maint}"
        )
        assert any("mode=PENTAD" in ln for ln in pp_maint)
        assert any("mode=DECAD" in ln for ln in pp_maint)


# ---------------------------------------------------------------------------
# Group C -- the long-horizon sync exit-4 (informational)/exit-6 (fatal but
# non-aborting) routing (INFRA-037, refined by INFRA-044)
# ---------------------------------------------------------------------------

# The exact row name recorded for the long-horizon sub-step. Used both to
# assert a FAIL row is present (row + ": FAIL") and, for exit 4, to assert
# NO row at all -- checking only "row + ': FAIL' not in out" would also
# pass if some other status string (e.g. a future DEGRADED) were recorded
# for it, which is not what C4 decided. Asserting this bare prefix is
# absent from the whole output rules out any row for this sub-step,
# whatever status string it might carry.
_LONG_HORIZON_ROW = "preprocessing_runoff (long-horizon sync)"

# (lt_rc, expect_nonzero_exit, expect_maintenance_status, expect_long_horizon_row)
#
# expect_long_horizon_row: whether ANY row (not just a FAIL row) for
# "preprocessing_runoff (long-horizon sync)" should appear in the output.
# Only True for lt_rc=6 (INFRA-044 C4): lt_rc=4 is informational and
# records no row at all -- that is the decision this table locks.
_LT_RC_CASES = [
    (0, False, "PASS", False),
    (2, False, "PASS", False),
    (4, False, "PASS", False),
    (6, True, "PASS", True),
    (1, True, "FAIL", False),
    (3, True, "FAIL", False),
    (5, True, "FAIL", False),
]


def _override_sync_exit_code(tree: SynthTree, lt_rc: int) -> None:
    """Make preprocessing_runoff.py always pass and only
    sync_long_horizon_hydrograph.py exit with `lt_rc`.
    """
    tree.override(
        "preprocessing_runoff",
        textwrap.dedent(f"""\
            if [ "$script" = "preprocessing_runoff.py" ]; then
                exit 0
            fi
            if [ "$script" = "sync_long_horizon_hydrograph.py" ]; then
                exit {lt_rc}
            fi
            """),
    )


class TestLongHorizonSyncExitCodeHandling:
    """run_maintenance_preprocessing_runoff's handling of
    sync_long_horizon_hydrograph.py's exit code (run via
    `run_in_venv preprocessing_runoff ...`).
    """

    @pytest.mark.parametrize(
        ("lt_rc", "expect_nonzero_exit", "expect_maintenance_status", "expect_long_horizon_row"),
        _LT_RC_CASES,
        ids=[f"lt_rc={case[0]}" for case in _LT_RC_CASES],
    )
    def test_exit_code_table(
        self,
        synth_tree,
        lt_rc,
        expect_nonzero_exit,
        expect_maintenance_status,
        expect_long_horizon_row,
    ):
        _override_sync_exit_code(synth_tree, lt_rc)
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        if expect_nonzero_exit:
            assert result.returncode != 0
        else:
            assert result.returncode == 0, out

        assert f"preprocessing_runoff (maintenance): {expect_maintenance_status}" in out

        if expect_long_horizon_row:
            assert f"{_LONG_HORIZON_ROW}: FAIL" in out
        else:
            # Absence of the bare row prefix, not just "not FAIL" -- see
            # _LONG_HORIZON_ROW's comment.
            assert _LONG_HORIZON_ROW not in out

    def test_exit_four_logs_info_and_records_no_result_row(self, synth_tree):
        """INFRA-044 C4, the owner decision: a PARTIAL norm-lookup failure
        (lt_rc=4) is not our failure. It must log at INFO (not ERROR, not
        WARN), point at the LONG-HORIZON RUN SUMMARY counts, and record NO
        result row at all for the long-horizon sync -- module `rc` stays 0
        so "preprocessing_runoff (maintenance)" is PASS, and the whole
        script exits 0.

        Also pins the wording: exit 4 means the lookup RAISED (a bare
        `except Exception` catches an SDK ValueError identical for any
        non-200), which is "no norm was obtained" -- NOT "the station has
        no norm". The message must not assert absence.
        """
        _override_sync_exit_code(synth_tree, 4)
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "preprocessing_runoff (maintenance): PASS" in out
        assert _LONG_HORIZON_ROW not in out, (
            "no result row -- of any status -- should be recorded for the "
            "long-horizon sync on a partial (informational) failure"
        )
        assert "[INFO] Long-horizon hydrograph sync:" in out, (
            "the partial-failure condition must be logged at INFO"
        )
        assert "[ERROR] Long-horizon hydrograph sync" not in out
        assert "[WARN] Long-horizon hydrograph sync" not in out
        assert "LONG-HORIZON RUN SUMMARY" in out, (
            "the INFO line should point at the LONG-HORIZON RUN SUMMARY counts"
        )
        # Word it accurately: "did not return a norm" / "raised", not an
        # assertion that the station HAS no norm -- the code cannot tell
        # the difference (see docstring).
        assert "did not return a norm" in out
        assert "has no norm" not in out
        assert "station has no" not in out

    def test_daily_continues_past_exit_six_failure_and_runs_ml(self, synth_tree):
        """This is the central claim of the whole branch: a fatal-but-
        non-aborting (exit 6) sub-step failure must let Phase 3
        (run_daily_pipeline's "ML + linear regression + postprocessing"
        loop) actually execute, not just its first module. Assert on all
        three Phase-3 consumers -- a test that only checked machine_learning
        could pass while linear_regression and postprocessing_forecasts
        were silently skipped.

        Round-5 review finding 2: the module-name-only assertions below
        would ALSO pass if Phase 3 were skipped entirely and only Phase 4
        (maintenance, ~line 1507) ran -- run_daily_pipeline's Phase 4 calls
        the exact same module names (machine_learning, linear_regression,
        postprocessing_forecasts) via run_maintenance_machine_learning /
        run_maintenance_linear_regression / run_maintenance_postprocessing_
        forecasts, and this harness's stub logs only the module name, not
        which function invoked it. So the module-name assertions are kept
        (still true, still worth checking) but are no longer load-bearing
        on their own -- the two assertions below key on what actually
        differs between the phases:
          - postprocessing_forecasts: Phase 3 runs postprocessing_
            operational.py; Phase 4 runs postprocessing_maintenance.py.
            Different script name.
          - linear_regression: Phase 3 (run_linear_regression) invokes it
            with no extra args; Phase 4 (run_maintenance_linear_regression)
            passes `-- --hindcast`, which run_in_venv turns into a real
            `--hindcast` script argument. The stub logs args=<script args>,
            so Phase 3's call line has an empty args field and Phase 4's
            has "args=--hindcast" -- different, and observable.
        Neither module ever appears with these Phase-3 signatures unless
        Phase 3 itself actually ran.

        lt_rc=6 (not 4) exercises this: since INFRA-044, exit 4 is
        informational and no longer aborts anything worth calling a
        "downgraded failure" -- exit 6 is now the code that keeps a FAIL
        row while letting the surrounding module (and the rest of the
        pipeline) continue, i.e. today's byte-for-byte old exit-4 handling.
        """
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "daily")

        assert result.returncode != 0
        calls = synth_tree.calls()
        assert any(
            "module=preprocessing_gateway" in ln and "script=extend_era5_reanalysis.py" in ln
            for ln in calls
        ), "maintenance:preprocessing_gateway step never ran -- Phase 2 did not continue"
        assert any("module=machine_learning" in ln for ln in calls), (
            "machine_learning never ran after the exit-6 failure"
        )
        assert any("module=linear_regression" in ln for ln in calls), (
            "linear_regression never ran after the exit-6 failure -- Phase 3 did not fully continue"
        )
        assert any("module=postprocessing_forecasts" in ln for ln in calls), (
            "postprocessing_forecasts never ran after the exit-6 failure -- "
            "Phase 3 did not fully continue"
        )
        # Phase-3-specific discriminators (see docstring): these can only be
        # true if the OPERATIONAL calls actually ran, not just Phase 4's
        # maintenance calls under the same module names.
        assert any(
            "module=postprocessing_forecasts" in ln and "script=postprocessing_operational.py" in ln
            for ln in calls
        ), (
            "Phase 3's operational postprocessing (postprocessing_operational.py) never ran -- "
            "only maintenance's postprocessing_maintenance.py appeared, meaning Phase 3 "
            "was skipped and only Phase 4 executed"
        )
        # "args= lt_forecast_mode=" (empty args, immediately followed by the
        # next logged field) rather than "args= mode=" -- the stub template
        # now logs lt_forecast_mode between args= and the trailing mode=
        # field (LTF-010), so the old "args= mode=" adjacency no longer
        # holds for ANY call, operational or maintenance.
        assert any(
            "module=linear_regression" in ln and "args= lt_forecast_mode=" in ln for ln in calls
        ), (
            "Phase 3's operational linear_regression call (no --hindcast argument) never "
            "ran -- only the maintenance call (args=--hindcast) appeared, meaning Phase 3 "
            "was skipped and only Phase 4 executed"
        )
        # ML-020 P0: pin the exact sequence -- Phase 3 (operational) runs
        # DECAD once, Phase 4 (maintenance) runs DECAD once -- two total.
        ml_modes = [_mode_of(ln) for ln in calls if "module=machine_learning" in ln]
        assert ml_modes == ["DECAD", "DECAD"], (
            f"expected Phase 3 (DECAD) then Phase 4 (DECAD), got {ml_modes}"
        )

    def test_maintenance_continues_past_exit_six_failure(self, synth_tree):
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "maintenance")

        assert result.returncode != 0
        calls = synth_tree.calls()
        assert any(
            "module=preprocessing_gateway" in ln and "script=extend_era5_reanalysis.py" in ln
            for ln in calls
        ), "maintenance:preprocessing_gateway step never ran -- pipeline did not continue"

    def test_initialize_continues_past_exit_six_failure(self, synth_tree):
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "initialize")

        assert result.returncode != 0
        calls = synth_tree.calls()
        assert any("script=initial_api_sync.py" in ln for ln in calls), (
            "Step 2 (initial API sync) never ran -- Step 1 did not continue"
        )

    def test_bare_maintenance_target_continues_past_exit_six_failure(self, synth_tree):
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert "preprocessing_runoff (maintenance): PASS" in out
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out

    def test_all_stations_sdk_failure_exits_nonzero_end_to_end(self, synth_tree):
        """The most important test in this issue (test item 7): the
        regression guard for the PREPQ-015 property. Exit 4's downgrade to
        informational-with-no-row (C4) removed the graded shell-level
        signal for a partial norm-lookup failure -- but a simulated TOTAL
        SDK norm-lookup outage (every attempted station's lookup raised,
        i.e. sync_long_horizon_hydrograph.py's exit 6 per C1) must still
        make run_locally.sh exit non-zero end to end. This is what proves
        the outage blind spot PREPQ-014/015 were written to avoid was not
        reintroduced by making exit 4 informational.
        """
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode != 0, (
            "a simulated all-stations SDK norm-lookup outage (exit 6) must make "
            "run_locally.sh exit non-zero -- this is the outage blind-spot guard"
        )
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out
        assert "Long-horizon hydrograph sync had SDK norm lookup failure(s)" in out

    def test_partial_sdk_failure_exits_zero_end_to_end(self, synth_tree):
        """Test item 8: a partial SDK norm-lookup failure (lt_rc=4) and
        nothing else wrong returns process status 0 end to end, and prints
        no failure (or any other) row for the long-horizon sync.
        """
        _override_sync_exit_code(synth_tree, 4)
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "preprocessing_runoff (maintenance): PASS" in out
        assert _LONG_HORIZON_ROW not in out

    def test_fatal_code_five_still_aborts_daily_and_ml_never_runs(self, synth_tree):
        """Mirror image of test_daily_continues_past_exit_six_failure_and_
        runs_ml: a fatal (exit 5) sub-step failure aborts Phase 2 before
        Phase 3 is ever reached, so NONE of Phase 3's three consumers --
        machine_learning, linear_regression, postprocessing_forecasts --
        may run. A test that only checked machine_learning could pass while
        a regression let linear_regression or postprocessing_forecasts run
        anyway.
        """
        _override_sync_exit_code(synth_tree, 5)
        result = run_main(synth_tree, "daily")

        assert result.returncode != 0
        calls = synth_tree.calls()
        assert not any("module=machine_learning" in ln for ln in calls), (
            "machine_learning ran despite a fatal (exit 5) maintenance failure"
        )
        assert not any("module=linear_regression" in ln for ln in calls), (
            "linear_regression ran despite a fatal (exit 5) maintenance failure -- "
            "Phase 3 should never have been reached"
        )
        assert not any("module=postprocessing_forecasts" in ln for ln in calls), (
            "postprocessing_forecasts ran despite a fatal (exit 5) maintenance failure -- "
            "Phase 3 should never have been reached"
        )

    def test_fatal_failure_records_long_horizon_log_not_maintenance_log(self, synth_tree):
        """Regression: CURRENT_MODULE_LOG used to be restored to the
        maintenance log UNCONDITIONALLY after the lt_rc branches, including
        for fatal sub-step exits (1, 3, 5). record_result was then called
        with the log pointing at the maintenance log, which for this
        scenario holds only the SUCCESSFUL primary maintenance output --
        the sub-step's own output (the thing that actually explains the
        failure) was in the long-horizon log and got left out of MODULE
        ERROR DETAILS.

        For a fatal exit, CURRENT_MODULE_LOG must still be pointed at the
        long-horizon log when record_result runs, so the "MODULE ERROR
        DETAILS" tail shows the sub-step's own output, not the unrelated
        successful primary-step output. The stub's CALL-log line (used
        elsewhere in this file for `synth_tree.calls()`) is written direct
        to a file, not to stdout, so it never reaches CURRENT_MODULE_LOG --
        this test instead makes the sync sub-step echo a distinctive
        marker to its own stdout, which run_in_venv tees into whichever
        file CURRENT_MODULE_LOG points to at that moment.
        """
        synth_tree.override(
            "preprocessing_runoff",
            textwrap.dedent("""\
                if [ "$script" = "preprocessing_runoff.py" ]; then
                    exit 0
                fi
                if [ "$script" = "sync_long_horizon_hydrograph.py" ]; then
                    echo "SYNC_SUBSTEP_DISTINCTIVE_FAILURE_OUTPUT"
                    exit 5
                fi
                """),
        )
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert "preprocessing_runoff (maintenance): FAIL" in out
        assert "MODULE ERROR DETAILS" in out

        # Isolate the tailed error-detail block so this doesn't just match
        # the marker appearing earlier in stdout when run_in_venv streamed
        # the sub-step's live output to the console.
        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "SYNC_SUBSTEP_DISTINCTIVE_FAILURE_OUTPUT" in details, (
            "MODULE ERROR DETAILS should tail the long-horizon log (the "
            "sub-step that actually failed), not the maintenance log -- "
            "got '(no output captured)' or the wrong log's tail instead"
        )

    def test_exit_six_records_long_horizon_log_not_maintenance_log(self, synth_tree):
        """Same contract as test_fatal_failure_records_long_horizon_log_not_
        maintenance_log, but for exit 6 specifically: unlike exit 5, exit 6
        does NOT fail the surrounding "preprocessing_runoff (maintenance)"
        module (rc stays 0, so that row is PASS) -- only the separate
        "preprocessing_runoff (long-horizon sync)" row is FAIL. That row's
        own record_result call must still be made while CURRENT_MODULE_LOG
        points at the long-horizon log, so its MODULE ERROR DETAILS tail
        shows the sub-step's own output, not the maintenance log's
        unrelated successful primary-step output.
        """
        synth_tree.override(
            "preprocessing_runoff",
            textwrap.dedent("""\
                if [ "$script" = "preprocessing_runoff.py" ]; then
                    exit 0
                fi
                if [ "$script" = "sync_long_horizon_hydrograph.py" ]; then
                    echo "SYNC_SUBSTEP_EXIT_SIX_MARKER"
                    exit 6
                fi
                """),
        )
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert "preprocessing_runoff (maintenance): PASS" in out
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out
        assert "MODULE ERROR DETAILS" in out

        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "SYNC_SUBSTEP_EXIT_SIX_MARKER" in details, (
            "MODULE ERROR DETAILS should tail the long-horizon log for the "
            "long-horizon sync's own FAIL row, not the maintenance log or "
            "'(no output captured)'"
        )

    def test_exit_six_error_points_to_run_summary_and_its_log(self, synth_tree):
        """As of INFRA-044, exit 6 IS the code reserved for "every attempted
        station failed" (a total SDK norm-lookup outage) -- exit 4 no longer
        covers that case (it is now PARTIAL-only and informational). This
        test pins that run_locally.sh's ERROR line for exit 6 names the
        LONG-HORIZON RUN SUMMARY block and points at where it landed, so an
        operator reading only the top-level pipeline output can find the
        counts that explain the outage. The real counts live in the
        sub-step's own LONG-HORIZON RUN SUMMARY print (see
        sync_long_horizon_hydrograph.py, which always survives
        print_error_details' tail -- it prints last, right before the
        sub-step's own final `sys.exit(6)` logger.error line, and nothing
        the sub-step emits afterward can push it out of the tail window).
        This test does not (and cannot, at the shell level -- see the
        module docstring's NOTE on scope) fabricate that block itself,
        since the stub here is a bash exit-code substitute, not the real
        Python script.
        """
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "maintenance:preprocessing_runoff")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert "Long-horizon hydrograph sync had SDK norm lookup failure(s)" in out
        assert "LONG-HORIZON RUN SUMMARY" in out, (
            "the exit-6 ERROR line should name the LONG-HORIZON RUN SUMMARY "
            "block so the operator knows where the counts live"
        )
        assert "preprocessing_runoff_long_horizon.log" in out, (
            "the exit-6 ERROR line should point at the sub-step's own log "
            "file, not just repeat the generic message"
        )
        assert _LONG_HORIZON_ROW in out, (
            "the pointer should name the summary row the sub-step's own log is recorded on"
        )


# ---------------------------------------------------------------------------
# Group D -- run_module_validation's non-ML single-module call sites
# ---------------------------------------------------------------------------
#
# run_module_validation's `run_in_venv ... || rc=$?` fix (see its docstring)
# exists because every call site in main()'s dispatch invokes it as a bare
# statement under `set -euo pipefail`. Before the fix, a validate_pipeline.py
# failure at ANY of these call sites -- not just machine_learning's -- would
# have tripped `set -e` and killed run_locally.sh outright, before
# record_validation ever ran, defeating "don't abort pipeline mid-run;
# failures surface in summary". Call sites found in main()'s single-module
# case branches (apps/run_locally.sh):
#   preprocessing_runoff)       run_module_validation "preprocessing_runoff"
#   preprocessing_gateway)      run_module_validation "preprocessing_gateway"
#   linear_regression)          run_module_validation "linear_regression"
#   machine_learning)           run_module_validation "machine_learning" "$mode"  (already covered above)
#   postprocessing_forecasts)   run_module_validation "postprocessing_forecasts"
#   long_term_forecasting)      run_module_validation "long_term_forecasting"
# Two non-ML targets are covered below: preprocessing_runoff and
# linear_regression.


def _fail_validation_for_module(tree: SynthTree, module: str) -> None:
    """Make validate_pipeline.py (run via run_module_validation's
    postprocessing_forecasts stub, regardless of which module is being
    validated) exit 1 only when invoked with `--module <module>`, and
    succeed for every other invocation (e.g. the module's own script,
    or validation of a different module).
    """
    tree.override(
        "postprocessing_forecasts",
        textwrap.dedent(f"""\
            case "$script" in
                */validate_pipeline.py)
                    if [ "$2" = "{module}" ]; then
                        exit 1
                    fi
                    ;;
            esac
            """),
    )


class TestRunModuleValidationNonMLCallSites:
    """Pin the "don't abort mid-run" contract for run_module_validation's
    non-ML single-module call sites, mirroring the ML coverage in
    TestMachineLearningBareTargetModes above (its
    test_validation_uses_the_mode_ml_actually_ran_under and friends).
    """

    def test_preprocessing_runoff_validation_failure_does_not_abort(self, synth_tree):
        _fail_validation_for_module(synth_tree, "preprocessing_runoff")
        result = run_main(synth_tree, "preprocessing_runoff")
        out = result.stdout + result.stderr

        # (a) did not die before recording -- the module's own PASS row and
        # the full summary (including its validation section) both printed,
        # which could not happen if set -e had killed the script inside
        # run_module_validation before record_validation ran.
        assert "preprocessing_runoff: PASS" in out, (
            "the module's own run should have succeeded and been recorded "
            "-- its absence means the script died before reaching here"
        )
        assert "PIPELINE SUMMARY" in out
        assert "API VALIDATION SUMMARY" in out
        # (b) recorded a validation FAIL row.
        assert "api_validation (preprocessing_runoff): FAIL" in out
        # (c) printed the summary -- VALIDATION ERROR DETAILS is only
        # reached if print_summary ran to completion past record_validation.
        assert "VALIDATION ERROR DETAILS" in out
        # (d) exits non-zero.
        assert result.returncode != 0

    def test_linear_regression_validation_failure_does_not_abort(self, synth_tree):
        _fail_validation_for_module(synth_tree, "linear_regression")
        result = run_main(synth_tree, "linear_regression")
        out = result.stdout + result.stderr

        assert "linear_regression: PASS" in out, (
            "the module's own run should have succeeded and been recorded "
            "-- its absence means the script died before reaching here"
        )
        assert "PIPELINE SUMMARY" in out
        assert "API VALIDATION SUMMARY" in out
        assert "api_validation (linear_regression): FAIL" in out
        assert "VALIDATION ERROR DETAILS" in out
        assert result.returncode != 0


# ---------------------------------------------------------------------------
# Group E -- INFRA-039: unvalidated SAPPHIRE_PREDICTION_MODE
# ---------------------------------------------------------------------------
#
# validate_env used to log SAPPHIRE_PREDICTION_MODE but never check its
# domain. linear_regression.py accepts an out-of-domain value SILENTLY: it
# disables both horizons and exits 0 on a mode it doesn't recognise. A
# deliberately narrow case block in validate_env (Block 1) closes that for
# the targets where it is otherwise silent -- see
# doc/plans/issues/mid_prio_gi_draft_infra_run_locally_unvalidated_modes.md.
#
# INFRA-039 originally shipped a second block (Block 2) that domain-checked
# a per-mode ML override variable the same way, since should_skip_ml_for_mode
# did a plain string compare against it and an invalid value silently
# filtered every mode with only an INFO line. Block 2 and that override
# variable were removed together (there is no longer anything left for a
# bad value to silently misfire on), so
# only Block 1 remains below.
#
# Block 1 is additive: it uses validate_env's existing `errors` counter
# (never `exit` directly), so a run with other bad variables still reports
# them too, and it does not touch resolve_ml_bare_target_modes or any run_*
# pipeline function.


class TestPredictionModeDomainBlock1:
    """Block 1: SAPPHIRE_PREDICTION_MODE, domain PENTAD|DECAD|BOTH.

    Scoped to the targets that dispatch linear_regression or
    machine_learning -- the two consumers Failure A in the issue documents
    as silent on an out-of-domain value. `daily` is deliberately excluded
    (it overwrites the variable itself before dispatch); see
    TestModeDomainRegressionGuards for the targets that must NOT be
    touched by this block.
    """

    BLOCK_1_TARGETS = [
        "short-term",
        "all",
        "maintenance",
        "linear_regression",
        "maintenance:linear_regression",
        "maintenance:machine_learning",
    ]

    @pytest.mark.parametrize("target", BLOCK_1_TARGETS)
    @pytest.mark.parametrize("bad_mode", ["ALL", "PENTAAD"])
    def test_out_of_domain_mode_rejected_before_any_module_runs(self, synth_tree, target, bad_mode):
        """`ALL` is a real mode elsewhere (Failure A's dangerous case, not a
        typo) and `PENTAAD` is a plain typo -- both must be rejected the
        same way for every target that dispatches LR or ML.
        """
        result = run_main(synth_tree, target, extra_env={"SAPPHIRE_PREDICTION_MODE": bad_mode})
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "SAPPHIRE_PREDICTION_MODE" in out, out
        assert bad_mode in out, out
        assert not synth_tree.calls(), (
            f"target {target!r} invoked a module despite an out-of-domain "
            f"SAPPHIRE_PREDICTION_MODE={bad_mode!r}: {synth_tree.calls()}"
        )


class TestBlock1MaintenanceMlOrgGate:
    """F1 fix: out-of-loop review found `maintenance:machine_learning` was
    the one Block 1 target that dispatches ONLY machine_learning, not
    linear_regression -- so for demo/uzhm (which skip machine_learning
    entirely, DEMO_SKIP_MODULES/UZHM_SKIP_MODULES) that target already
    no-ops today, and an ungated Block 1 newly rejected a currently-working
    invocation. The fix gates only this one Block 1 arm on
    `! should_skip_module machine_learning`; every other Block 1 target
    stays ungated because it still dispatches linear_regression, which is
    not org-skippable.
    """

    @pytest.mark.parametrize("org", ["demo", "uzhm"])
    def test_out_of_domain_mode_on_maintenance_ml_still_succeeds_for_orgs_that_skip_ml(
        self, synth_tree, org
    ):
        """The F1 guard itself: before the fix, this exited 1 for demo and
        uzhm even though `maintenance:machine_learning` does nothing for
        those orgs regardless of SAPPHIRE_PREDICTION_MODE.
        """
        result = run_main(
            synth_tree,
            "maintenance:machine_learning",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "ALL", "ieasyhydroforecast_organization": org},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "is not valid" not in out, out
        assert not synth_tree.calls(), (
            f"org={org!r} should skip machine_learning entirely: {synth_tree.calls()}"
        )

    def test_out_of_domain_mode_on_maintenance_ml_still_rejected_for_a_normal_org(self, synth_tree):
        """Complement of the guard above: the gate must not have swallowed
        the whole Block 1 arm for `maintenance:machine_learning` -- an org
        that does NOT skip machine_learning (the default test org) must
        still be rejected. Without this test, a fix that gated the entire
        Block 1 case (not just this one target) on
        `! should_skip_module machine_learning` would also pass.
        """
        result = run_main(
            synth_tree,
            "maintenance:machine_learning",
            extra_env={"SAPPHIRE_PREDICTION_MODE": "ALL"},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "SAPPHIRE_PREDICTION_MODE" in out, out
        assert not synth_tree.calls()

    @pytest.mark.parametrize("org", ["demo", "uzhm"])
    @pytest.mark.parametrize(
        "target",
        [
            "short-term",
            "all",
            "maintenance",
            "linear_regression",
            "maintenance:linear_regression",
        ],
    )
    def test_out_of_domain_mode_on_lr_bearing_targets_still_rejected_for_ml_skipping_orgs(
        self, synth_tree, target, org
    ):
        """The other half of the complement: all five LR-bearing Block 1
        targets must stay REJECTED for demo/uzhm too, since they all still
        dispatch linear_regression regardless of the org's ML-skip list.
        This is what rules out the wrong fix of gating the whole Block 1
        case on `! should_skip_module machine_learning` -- that would have
        made demo/uzhm silently pass here as well. Covers all five targets
        in Block 1's ungated arm (run_locally.sh's
        `short-term|all|maintenance|linear_regression|maintenance:linear_regression`
        case), not just three of them -- otherwise a later change that
        gated `all` or `maintenance` on the ML org skip would make demo/uzhm
        silently accept SAPPHIRE_PREDICTION_MODE=ALL there too, and every
        test would still pass.
        """
        result = run_main(
            synth_tree,
            target,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "ALL", "ieasyhydroforecast_organization": org},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "SAPPHIRE_PREDICTION_MODE" in out, out
        assert not synth_tree.calls()


class TestModeDomainValidationUnderDryRun:
    """Acceptance criterion 4: Block 1 fires under --dry-run, since
    validate_env runs before the dry-run exit (main():~2139-2143). Tested
    directly rather than only asserted in prose -- a regression that moved
    validate_env after the dry-run check would pass every other test in
    this file (none of them use --dry-run) while silently making --dry-run
    useless for catching this defect.
    """

    def test_block_1_fires_under_dry_run(self, synth_tree):
        result = run_main(
            synth_tree,
            "short-term",
            dry_run=True,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "ALL"},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "SAPPHIRE_PREDICTION_MODE" in out, out
        assert "ALL" in out, out
        assert not synth_tree.calls()

    def test_dry_run_still_passes_for_a_valid_mode(self, synth_tree):
        """Sanity baseline for the failing-dry-run test above: a
        --dry-run with an in-domain value reaches the "Dry run complete"
        message and exits 0, so the failure asserted above is actually
        caused by the bad value, not by --dry-run itself always failing.
        """
        result = run_main(
            synth_tree,
            "short-term",
            dry_run=True,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "Dry run complete" in out
        assert not synth_tree.calls()

    def test_bare_ml_target_unset_mode_fails_under_dry_run(self, synth_tree):
        """The bare `machine_learning` target's own mode requirement
        (resolve_ml_bare_target_modes, only reached from dispatch on a real
        run) must also fire under --dry-run, via validate_env's mirrored
        `machine_learning)` arm -- otherwise `--dry-run machine_learning`
        with SAPPHIRE_PREDICTION_MODE unset reports "Environment is valid"
        while the real invocation is guaranteed to exit 1 in dispatch. Same
        failure, same variable named, whether or not --dry-run is passed.
        """
        result = run_main(synth_tree, "machine_learning", dry_run=True)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "SAPPHIRE_PREDICTION_MODE" in out, out
        assert not synth_tree.calls()

    def test_bare_ml_target_explicit_mode_passes_under_dry_run(self, synth_tree):
        """Sanity baseline for the test above: an explicit, in-domain mode
        reaches "Dry run complete" and exits 0, so the failure asserted
        above is caused by the unset mode, not by --dry-run itself always
        rejecting the bare machine_learning target.
        """
        result = run_main(
            synth_tree,
            "machine_learning",
            dry_run=True,
            extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAD"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "Dry run complete" in out
        assert not synth_tree.calls()

    def test_bare_ml_target_unset_mode_still_passes_for_an_org_that_skips_ml(self, synth_tree):
        """The new check must run AFTER the organisation-level skip check
        (`! should_skip_module machine_learning`), mirroring
        maintenance:machine_learning's existing gate -- an org that skips
        machine_learning entirely (demo/uzhm) must NOT start erroring under
        --dry-run just because SAPPHIRE_PREDICTION_MODE happens to be
        unset. Without this gate, `--dry-run machine_learning` would newly
        reject a currently-harmless invocation for these orgs.
        """
        result = run_main(
            synth_tree,
            "machine_learning",
            dry_run=True,
            extra_env={"ieasyhydroforecast_organization": "demo"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "Dry run complete" in out
        assert not synth_tree.calls()


class TestModeDomainRegressionGuards:
    """Acceptance criterion 3 -- the load-bearing half of this change.

    Each test here maps to a live usage or a stated exclusion in the issue
    and must keep succeeding after Block 1 / Block 2 are added. A first
    draft of this plan used a single global whitelist for
    SAPPHIRE_PREDICTION_MODE and would have failed the recalculate_skill_
    metrics tests below (VALID_MODES there includes ALL/MONTHLY/SEASONAL).
    """

    @pytest.mark.parametrize("mode", ["ALL", "MONTHLY", "SEASONAL"])
    def test_recalculate_skill_metrics_keeps_accepting_its_full_domain(self, synth_tree, mode):
        """recalculate_skill_metrics.py's own VALID_MODES accepts eight
        modes (PENTAD, DECAD, BOTH, MONTHLY, ALL, DAILY, QUARTERLY,
        SEASONAL) and already exits 1 on its own; Block 1 deliberately
        excludes this target so as not to duplicate (and inevitably drift
        from) that list in bash.
        """
        result = run_main(
            synth_tree,
            "recalculate_skill_metrics",
            extra_env={"SAPPHIRE_PREDICTION_MODE": mode},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert any("module=postprocessing_forecasts" in ln for ln in synth_tree.calls())

    def test_unrecognised_mode_on_daily_still_runs(self, synth_tree):
        """`daily` overwrites SAPPHIRE_PREDICTION_MODE itself in Phases 3-4
        before any module runs under it, so a stale/invalid value the
        operator happened to have exported must not newly break `daily`.
        """
        result = run_main(synth_tree, "daily", extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAAD"})
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert any("module=preprocessing_runoff" in ln for ln in synth_tree.calls())
        assert any("module=machine_learning" in ln for ln in synth_tree.calls())

    def test_unrecognised_mode_on_initialize_still_runs(self, synth_tree):
        """F2 (documented, not fixed): `initialize` dispatches
        linear_regression (run_initialize_deployment) but is absent from
        Block 1. This is harmless, not an oversight to close here --
        run_initialize_deployment forces SAPPHIRE_PREDICTION_MODE=$mode
        with PENTAD then DECAD on every linear_regression/skill-metrics
        call it makes, so an operator's stale/invalid value never reaches
        those consumers. Same rationale as the `daily` exclusion. Adding
        `initialize` to Block 1 would newly reject a currently-harmless
        invocation, so it stays out.
        """
        result = run_main(
            synth_tree, "initialize", extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAAD"}
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "is not valid" not in out, out
        assert any("module=linear_regression" in ln for ln in synth_tree.calls())

    def test_unrecognised_mode_on_long_term_still_runs(self, synth_tree):
        """`long-term` doesn't depend on SAPPHIRE_PREDICTION_MODE at all
        (see validate_env's untouched WARN case), so neither block applies.
        """
        result = run_main(
            synth_tree, "long-term", extra_env={"SAPPHIRE_PREDICTION_MODE": "PENTAAD"}
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert any("module=long_term_forecasting" in ln for ln in synth_tree.calls())

    @pytest.mark.parametrize("org", ["demo", "uzhm"])
    def test_daily_still_skips_machine_learning_for_orgs_that_skip_it(self, synth_tree, org):
        """Regression guard, narrowed after the per-mode ML override
        variable was removed.

        This used to double as coverage for INFRA-039 Block 2's org gate
        (`! should_skip_module machine_learning`) by injecting an invalid
        value for that variable alongside the org and checking it did not
        newly reject a `daily` run for demo/uzhm. Block 2 and the variable
        are both gone now, so there is nothing left to gate -- what
        remains load-bearing here is the underlying fact the old test also
        happened to prove: `daily` must still skip machine_learning
        entirely for orgs that skip it, while every other module still
        runs.
        """
        result = run_main(
            synth_tree,
            "daily",
            extra_env={"ieasyhydroforecast_organization": org},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "is not valid" not in out, out
        assert not any("module=machine_learning" in ln for ln in synth_tree.calls()), (
            f"machine_learning ran for org={org!r}, which should skip it entirely"
        )
        assert any("module=preprocessing_runoff" in ln for ln in synth_tree.calls())

        # ML-020 P0: each phase runs ML once as canonical DECAD -- one
        # operational SKIP row and one maintenance SKIP row (two total).
        assert f"machine_learning (DECAD): SKIP (not required for {org} org)" in out, out
        assert (
            f"machine_learning (maintenance) (DECAD): SKIP (not required for {org} org)" in out
        ), out
        assert out.count("machine_learning (DECAD): SKIP") == 1, out
        assert out.count("machine_learning (maintenance) (DECAD): SKIP") == 1, out

    def test_unset_prediction_mode_on_short_term_still_warns_and_defaults(self, synth_tree):
        """The pre-existing unset-mode WARN/OK case in validate_env (the
        block above the two new ones) must keep firing for its full
        current target list -- Block 1's narrower list must not have
        replaced it.
        """
        result = run_main(synth_tree, "short-term")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "SAPPHIRE_PREDICTION_MODE not set (will default to PENTAD)" in out
        assert synth_tree.calls()

    def test_unset_prediction_mode_on_recalculate_skill_metrics_still_warns(self, synth_tree):
        """recalculate_skill_metrics is excluded from Block 1 (its consumer
        validates its own, larger domain) but must still get the existing
        unset-mode WARN -- the narrowing must not have dropped it from
        that older, separate case block.
        """
        result = run_main(synth_tree, "recalculate_skill_metrics")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "SAPPHIRE_PREDICTION_MODE not set (will default to PENTAD)" in out

    def test_unset_prediction_mode_on_bare_linear_regression_still_runs(self, synth_tree):
        """Bare `linear_regression` has no outer mode loop, so with
        SAPPHIRE_PREDICTION_MODE unset it must still run and forward an
        empty mode to the module. This uses a stub, so it only proves that
        run_locally.sh does not invent a value and forwards the mode
        unchanged (empty) -- it does NOT exercise linear_regression.py's
        own default resolution. The module-side fallback that turns an
        empty mode into BOTH is `prediction_mode = os.getenv(
        "SAPPHIRE_PREDICTION_MODE", "") or "BOTH"` at linear_regression.py:634;
        that line, not this test, is what keeps the default BOTH rather than
        PENTAD or an invalid value.
        """
        result = run_main(synth_tree, "linear_regression")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        calls = [ln for ln in synth_tree.calls() if "module=linear_regression" in ln]
        assert calls, "linear_regression stub was never invoked"
        assert [_mode_of(ln) for ln in calls] == [""]


def _lt_forecast_mode_of(call_line: str) -> str:
    """Extract the `lt_forecast_mode=<value>` field from a call-log line.

    Unlike `_mode_of`, this cannot use rsplit("mode=", 1) -- the literal
    text "lt_forecast_mode=" itself contains "mode=" as a substring, and
    the stub template places this field BEFORE the trailing mode= field
    precisely so `_mode_of` keeps working unchanged. Split on the full key
    instead, and stop at the next space (the following ` mode=...` field).
    """
    return call_line.split("lt_forecast_mode=", 1)[1].split(" ", 1)[0]


class TestMaintenanceLongTermForecasting:
    """LTF-010: `maintenance:long_term_forecasting`, the local entry point
    for the operator-invoked long-term recovery (LTF-009 Stage A --
    `run_forecast.py --today <date> --recover`, run directly in the
    long_term_forecasting venv; no Luigi, no Docker).

    Both `lt_forecast_mode` and `LT_RECOVERY_DATE` are mandatory -- there is
    no default mode or date for a recovery -- and that check must fire
    ahead of --dry-run's early return in main() (validate_env runs before
    that return). The exit taxonomy is post-LTF-011 (PR #493, merged on
    trunk the same day this target was written): 0 -> PASS, 2 (REFUSED,
    declined -- nothing written by this run) -> FAIL labelled distinctly so
    it reads as different from 1 (FAILED -- could not be attempted, or
    started and failed partway) -> plain FAIL. Both 1 and 2 keep the
    process exit non-zero; REFUSED is not proof the month is complete
    (the existing-row guard can decline on a single row).
    """

    TARGET = "maintenance:long_term_forecasting"

    # All six aggregates named in the issue -- C3 requires every one of
    # them, not just the obvious three, to never dispatch the recovery.
    AGGREGATE_TARGETS = [
        "maintenance",
        "daily",
        "all",
        "long-term",
        "long-term-operational",
        "yearly",
    ]

    RECOVERY_ENV = {"lt_forecast_mode": "month_0", "LT_RECOVERY_DATE": "2026-08-01"}

    @staticmethod
    def _recover_calls(synth_tree):
        """Calls that are specifically the guarded recovery invocation.

        Filtered on "--recover" in the args, not just the script name --
        `long-term-operational` (and `daily` when a long-term window is
        active) also call run_forecast.py, with --all/--today instead of
        --recover, and must not be mistaken for a recovery call.
        """
        return [
            ln for ln in synth_tree.calls() if "script=run_forecast.py" in ln and "--recover" in ln
        ]

    def test_happy_path_invokes_recover_and_reports_pass(self, synth_tree):
        result = run_main(synth_tree, self.TARGET, extra_env=self.RECOVERY_ENV)
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        calls = self._recover_calls(synth_tree)
        assert len(calls) == 1, synth_tree.calls()
        assert "args=--today 2026-08-01 --recover" in calls[0], calls[0]
        assert "long_term_forecasting (recovery): PASS" in out, out

    def test_refused_exit_2_is_labelled_distinctly_and_stays_nonzero(self, synth_tree):
        synth_tree.override(
            "long_term_forecasting",
            'if [ "$script" = "run_forecast.py" ]; then exit 2; fi',
        )
        result = run_main(synth_tree, self.TARGET, extra_env=self.RECOVERY_ENV)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert len(self._recover_calls(synth_tree)) == 1, synth_tree.calls()
        assert "REFUSED" in out, out
        # Distinguishable from a plain exit-1 FAIL row -- this is the test
        # that pins "exit 2 is not benign": it must fail if REFUSED is ever
        # rendered identically to a plain FAIL (or to PASS) without first
        # splitting the refusal classes inside lt_recovery.py.
        assert "long_term_forecasting (recovery): FAIL (REFUSED)" in out, out
        # A REFUSED row must still get a MODULE ERROR DETAILS log tail, not
        # just a distinct summary label -- print_error_details' has_failures
        # scan and per-module loop both need to treat "FAIL (REFUSED)" as a
        # failure. Reverting either of those two conditionals back to a
        # literal `= "FAIL"` match (while keeping the summary-label change)
        # leaves every other new test in this class passing, so this is the
        # only assertion in the file that pins the log-tail half.
        assert "MODULE ERROR DETAILS" in out, out
        assert "--- long_term_forecasting (recovery) ---" in out, out

    def test_failed_exit_1_reports_plain_fail(self, synth_tree):
        synth_tree.override(
            "long_term_forecasting",
            'if [ "$script" = "run_forecast.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, self.TARGET, extra_env=self.RECOVERY_ENV)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert len(self._recover_calls(synth_tree)) == 1, synth_tree.calls()
        assert "long_term_forecasting (recovery): FAIL" in out, out
        assert "long_term_forecasting (recovery): FAIL (REFUSED)" not in out, out
        assert "REFUSED" not in out, out

    def test_missing_mode_refuses_before_invoking_anything(self, synth_tree):
        result = run_main(synth_tree, self.TARGET, extra_env={"LT_RECOVERY_DATE": "2026-08-01"})
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "lt_forecast_mode" in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    def test_missing_date_refuses_before_invoking_anything(self, synth_tree):
        result = run_main(synth_tree, self.TARGET, extra_env={"lt_forecast_mode": "month_0"})
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "LT_RECOVERY_DATE" in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    def test_missing_both_names_both_and_invokes_nothing(self, synth_tree):
        result = run_main(synth_tree, self.TARGET)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "lt_forecast_mode" in out, out
        assert "LT_RECOVERY_DATE" in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    @pytest.mark.parametrize("target", AGGREGATE_TARGETS)
    def test_not_part_of_any_aggregate(self, synth_tree, target):
        run_main(synth_tree, target, extra_env=self.RECOVERY_ENV)
        assert not self._recover_calls(synth_tree), (
            f"target {target!r} invoked the recovery stub: {synth_tree.calls()}"
        )

    def test_dry_run_with_missing_parameters_still_fails(self, synth_tree):
        result = run_main(synth_tree, self.TARGET, dry_run=True)
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "lt_forecast_mode" in out, out
        assert "LT_RECOVERY_DATE" in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    def test_mode_passthrough_not_defaulted(self, synth_tree):
        result = run_main(
            synth_tree,
            self.TARGET,
            extra_env={"lt_forecast_mode": "quarter", "LT_RECOVERY_DATE": "2026-08-01"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        calls = self._recover_calls(synth_tree)
        assert len(calls) == 1, calls
        assert _lt_forecast_mode_of(calls[0]) == "quarter", calls[0]

    @pytest.mark.parametrize("org", ["demo", "uzhm"])
    def test_skipped_organisations_refuse_and_name_the_org(self, synth_tree, org):
        result = run_main(
            synth_tree,
            self.TARGET,
            extra_env={**self.RECOVERY_ENV, "ieasyhydroforecast_organization": org},
        )
        out = result.stdout + result.stderr

        assert result.returncode != 0, out
        assert "not available for this deployment" in out, out
        assert org in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    def test_child_always_receives_in_docker_false(self, synth_tree):
        """run_in_venv inherits the ambient environment, so an operator's
        shell exporting IN_DOCKER=True must not leak into the child --
        data_interface.py:65 selects the database hostname from this var.
        """
        synth_tree.override(
            "long_term_forecasting",
            'if [ "$script" = "run_forecast.py" ]; then '
            'if [ "${IN_DOCKER:-}" = "False" ]; then exit 0; else exit 9; fi; '
            "fi",
        )
        result = run_main(
            synth_tree,
            self.TARGET,
            extra_env={**self.RECOVERY_ENV, "IN_DOCKER": "True"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "exited unexpectedly" not in out, out
        assert len(self._recover_calls(synth_tree)) == 1, synth_tree.calls()


class TestSkipSummaryRows:
    """INFRA-030: a skipped module must appear in PIPELINE SUMMARY as a SKIP
    row (module, reason), counted separately from pass/fail, kept out of the
    red MODULE ERROR DETAILS block, and must not change the exit code. See
    doc/plans/issues -- these tests drive the real should_skip_module /
    should_skip_ml_for_mode / LT-schedule gates end to end through main(),
    the same synthetic-venv harness every other class in this file uses.
    """

    def test_operational_schedule_gate_records_skip_row(self, synth_tree):
        """long-term-operational with the schedule query returning no
        active window: Phase 1 preprocessing still runs (shared, runs
        before the schedule check), but the headline operational runner
        must never be invoked, and its absence must show up as a SKIP row
        -- not as silence, which is the whole defect this issue fixes.
        """
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "long_term_forecasting (operational): SKIP (no modes active today)" in out, out
        assert "Modules: 2 passed, 0 failed, 1 skipped" in out, out

        # The only long_term_forecasting call allowed is the schedule query
        # itself (query_lt_schedule, which runs unconditionally to decide
        # whether anything is active today) -- the headline operational
        # runner (run_forecast.py) and everything downstream of it
        # (postprocessing_forecasts) must never be invoked.
        lt_calls = [ln for ln in synth_tree.calls() if "module=long_term_forecasting" in ln]
        assert lt_calls, "expected the schedule query to have been invoked"
        assert all("script=lt_schedule_query.py" in ln for ln in lt_calls), lt_calls
        assert not any("module=postprocessing_forecasts" in ln for ln in synth_tree.calls()), (
            synth_tree.calls()
        )

    def test_maintenance_ml_unset_mode_runs_canonical_decad(self, synth_tree):
        """ML-020 P0: with SAPPHIRE_PREDICTION_MODE unset,
        `maintenance:machine_learning` runs the canonical DECAD generation
        once (no PENTAD default, no WARN). The (DECAD)-suffixed row must
        appear in PIPELINE SUMMARY.
        """
        result = run_main(synth_tree, "maintenance:machine_learning")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        calls = [ln for ln in synth_tree.calls() if "module=machine_learning" in ln]
        assert calls, "maintenance:machine_learning ran no ML maintenance"
        assert [_mode_of(ln) for ln in calls] == ["DECAD"]
        assert "machine_learning (maintenance) (DECAD): PASS" in out, out
        assert "SKIP" not in out, out

    def test_maintenance_ml_org_skip_prints_a_summary_at_all(self, synth_tree):
        """maintenance:machine_learning for an org that skips machine_
        learning entirely (demo): before INFRA-030, RESULTS_MODULE stayed
        empty and main() printed no PIPELINE SUMMARY whatsoever (it is
        gated on RESULTS_MODULE being non-empty). Recording a SKIP row
        here is what makes the summary appear at all for a run that does
        nothing.

        Previously this test reached the same "records nothing" case with
        a SAPPHIRE_PREDICTION_MODE and per-mode ML override mismatch --
        unset mode defaults to PENTAD, but a conflicting override variable
        skipped it anyway. That override variable and its skip path were
        removed entirely, so it can no longer be constructed; the org skip
        is the one remaining path into this target that empties
        RESULTS_MODULE.
        """
        result = run_main(
            synth_tree,
            "maintenance:machine_learning",
            extra_env={"ieasyhydroforecast_organization": "demo"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "PIPELINE SUMMARY" in out, out
        assert "machine_learning (maintenance): SKIP (not required for demo org)" in out, out
        assert "Modules: 0 passed, 0 failed, 1 skipped" in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    @pytest.mark.parametrize("org", ["demo", "uzhm"])
    def test_aggregate_maintenance_org_skip_pins_ml_label(self, synth_tree, org):
        """ML-020 P0: the aggregate `maintenance` target's ML org-skip
        records one (DECAD)-suffixed SKIP row (canonical DECAD, run once).
        """
        result = run_main(
            synth_tree,
            "maintenance",
            extra_env={"ieasyhydroforecast_organization": org},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert (
            f"machine_learning (maintenance) (DECAD): SKIP (not required for {org} org)" in out
        ), out
        assert out.count("machine_learning (maintenance) (DECAD): SKIP") == 1, out
        assert not any("module=machine_learning" in ln for ln in synth_tree.calls()), (
            synth_tree.calls()
        )

    def test_short_term_org_skip_records_one_decad_skip_row(self, synth_tree):
        """ML-020 P0: uzhm skips machine_learning at the org level. With
        SAPPHIRE_PREDICTION_MODE=BOTH, run_short_term_pipeline runs ML
        once as canonical DECAD (not once per horizon), so exactly one
        (DECAD)-suffixed SKIP row is recorded.
        """
        result = run_main(
            synth_tree,
            "short-term",
            extra_env={
                "SAPPHIRE_PREDICTION_MODE": "BOTH",
                "ieasyhydroforecast_organization": "uzhm",
            },
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "machine_learning (DECAD): SKIP (not required for uzhm org)" in out, out
        assert out.count("machine_learning (DECAD): SKIP") == 1, out
        # preprocessing_gateway (uzhm skip) + machine_learning DECAD (uzhm skip) = 2 skips
        assert "Modules: 5 passed, 0 failed, 2 skipped" in out, out
        assert not any("module=machine_learning" in ln for ln in synth_tree.calls()), (
            synth_tree.calls()
        )

    def test_one_fail_and_one_skip_fail_count_is_one_not_two(self, synth_tree):
        """Anti-vacuity pin for D3: a run with one real FAIL and one SKIP
        must count fail_count as 1 (not 2), keep the SKIP row out of MODULE
        ERROR DETAILS, and still exit 1. Fails if someone folds SKIP into
        `_is_fail_status` or drops the third `elif` branch in print_summary.

        `yearly` under org=demo gives exactly one SKIP (the snow-norm org
        gate) and, with recalculate_skill_metrics.py forced to fail, exactly
        one FAIL -- a minimal two-row mix instead of the larger short-term
        run above.
        """
        synth_tree.override(
            "postprocessing_forecasts",
            'if [ "$script" = "recalculate_skill_metrics.py" ]; then exit 1; fi',
        )
        result = run_main(
            synth_tree, "yearly", extra_env={"ieasyhydroforecast_organization": "demo"}
        )
        out = result.stdout + result.stderr

        assert result.returncode == 1, out
        assert "preprocessing_gateway (snow norms): SKIP (not required for demo org)" in out, out
        assert "postprocessing_forecasts (recalculate): FAIL" in out, out
        assert "Modules: 0 passed, 1 failed, 1 skipped" in out, out

        assert "MODULE ERROR DETAILS" in out, out
        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "postprocessing_forecasts (recalculate)" in details, details
        assert "preprocessing_gateway (snow norms)" not in details, details

    def test_no_skip_baseline_totals_line_is_byte_identical_to_today(self, synth_tree):
        """Invariant 5: a target with no skips at all must produce the exact
        pre-fix totals-line shape, with no ", 0 skipped" suffix and no
        occurrence of the word "skipped" anywhere in the output. Without
        this, an implementation that unconditionally appends ", N skipped"
        (N possibly 0) would pass every other test in this class.

        Anchored to the complete counts section of the totals line, not
        just its "Modules: 1 passed, 0 failed" prefix -- the prefix alone
        would still match a line that grew an extra suffix after "0
        failed" (e.g. a stray ", 0 skipped"), which is exactly the
        regression this test exists to catch. The totals line is built as
        `"${summary} | $(format_duration ...) elapsed"`, so pinning
        "Modules: 1 passed, 0 failed |" proves nothing was appended between
        the counts and the pipe.
        """
        result = run_main(synth_tree, "maintenance:linear_regression")
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "Modules: 1 passed, 0 failed |" in out, out
        assert "skipped" not in out, out

    def test_unknown_status_is_still_counted_as_a_failure(self, tmp_path):
        """Invariant 4: print_summary has no producer for an unknown status
        via main(), so this test sources run_locally.sh directly (permitted
        by its own BASH_SOURCE guard, same technique run_main uses) and
        calls record_result/print_summary with a synthetic "WEIRD" status.
        The row must still be rendered, counted as exactly one failure, and
        print_summary must still return 1. Without this, a renderer that
        closed the failure branch to a known set (PASS/SKIP only) would
        silently drop the row from all three counts and pass everything
        else in this class.
        """
        log_file = tmp_path / "run.log"
        # run_locally.sh runs under `set -e`, so calling print_summary as a
        # bare statement would abort the script the instant it returns 1
        # (it is a FAIL row) -- before the echo below ever ran. `|| rc=$?`
        # is the standard idiom to capture a nonzero return without -e
        # firing, since the failure is "handled" by the `||` list.
        script = textwrap.dedent(f"""
            source "{RUN_LOCALLY_SH}"
            LOG_FILE="{log_file}"
            record_result "synthetic" "WEIRD" 1 ""
            rc=0
            print_summary 1 || rc=$?
            echo "PRINT_SUMMARY_RC=${{rc}}"
            """)

        env = os.environ.copy()
        for var in _ISOLATE_ENV_VARS:
            env.pop(var, None)

        result = subprocess.run(
            ["bash", "-c", script],
            cwd=str(APPS_DIR),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        out = result.stdout + result.stderr

        assert "synthetic: WEIRD" in out, out
        assert "Modules: 0 passed, 1 failed" in out, out
        assert "PRINT_SUMMARY_RC=1" in out, out

    def test_org_skip_short_circuits_resolve_ml_bare_target_modes(self, synth_tree):
        """Exclusivity seam between the org-level `machine_learning` skip
        and `resolve_ml_bare_target_modes`: the `machine_learning` dispatch
        arm checks `should_skip_module machine_learning` *first*
        (run_locally.sh, the `machine_learning)` case in main()) and only
        calls resolve_ml_bare_target_modes when that org-level check
        passes. For an org that skips machine_learning outright (demo, via
        DEMO_SKIP_MODULES), the resolver must never run at all -- so even
        with SAPPHIRE_PREDICTION_MODE=BOTH, which inside the resolver
        would otherwise dispatch both PENTAD and DECAD (see
        TestMachineLearningBareTargetModes.
        test_both_mode_runs_pentad_then_decad_in_order), exactly one
        generic org-level SKIP row is recorded here, with no per-horizon
        `mode=` suffix and no second row for the horizon the resolver
        never got to see.
        """
        result = run_main(
            synth_tree,
            "machine_learning",
            extra_env={
                "SAPPHIRE_PREDICTION_MODE": "BOTH",
                "ieasyhydroforecast_organization": "demo",
            },
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "machine_learning: SKIP (not required for demo org)" in out, out
        # Exactly one SKIP row for machine_learning -- BOTH would have
        # produced two dispatch calls if the resolver ran; it must not run
        # at all here.
        assert out.count("machine_learning: SKIP") == 1, out
        # The reason is the org-level string verbatim, with no mode suffix
        # a per-horizon skip would have appended.
        assert "mode=" not in out.split("machine_learning: SKIP", 1)[1].split("\n", 1)[0], out
        assert "Modules: 0 passed, 0 failed, 1 skipped" in out, out
        assert not any("module=machine_learning" in ln for ln in synth_tree.calls()), (
            synth_tree.calls()
        )

    def test_direct_dispatch_arm_skip_site(self, synth_tree):
        """Coverage for a single-target dispatch-arm skip site (D6's
        `recalculate_snow_norms` example), distinct from the whole-pipeline
        org gate exercised below.
        """
        result = run_main(
            synth_tree,
            "recalculate_snow_norms",
            extra_env={"ieasyhydroforecast_organization": "demo"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "preprocessing_gateway (snow norms): SKIP (not required for demo org)" in out, out
        assert "Modules: 0 passed, 0 failed, 1 skipped" in out, out
        assert not synth_tree.calls(), synth_tree.calls()

    def test_whole_pipeline_org_gate_skip_site(self, synth_tree):
        """Coverage for a whole-pipeline org gate (`long-term` -> run_long_
        term_pipeline's should_skip_module check), distinct from the
        dispatch-arm and resolve_ml_bare_target_modes shapes above.
        """
        result = run_main(
            synth_tree,
            "long-term",
            extra_env={"ieasyhydroforecast_organization": "demo"},
        )
        out = result.stdout + result.stderr

        assert result.returncode == 0, out
        assert "long_term_forecasting: SKIP (not required for demo org)" in out, out
        assert "Modules: 0 passed, 0 failed, 1 skipped" in out, out
        assert not synth_tree.calls(), synth_tree.calls()


# ---------------------------------------------------------------------------
# Group F -- PP-075 W1: long-horizon publication in long-term-operational
# ---------------------------------------------------------------------------
#
# Behavioral contracts for the new publication wiring added by PP-075 W1:
# `run_long_term_operational_pipeline` calls the shared _run_long_horizon_sync
# helper after runoff succeeds, before the weather gateway, and before the
# no-active-mode return gate.  The existing Group C tests cover the same exit
# codes on the `maintenance:preprocessing_runoff` path; these tests cover the
# same contracts on the `long-term-operational` path, reusing _override_sync_exit_code
# and _LONG_HORIZON_ROW from Group C.
#
# Note on gateway calls in long-term-operational: run_preprocessing_gateway
# runs BEFORE the no-active-mode gate (even with no active modes), so gateway
# calls appear in the call log for all long-term-operational runs where runoff
# succeeded -- no active-modes stub is needed for ordering tests.


def _writer_calls(tree: SynthTree) -> list[str]:
    """Call-log lines for sync_long_horizon_hydrograph.py via preprocessing_runoff."""
    return [
        ln
        for ln in tree.calls()
        if "module=preprocessing_runoff" in ln and "script=sync_long_horizon_hydrograph.py" in ln
    ]


# (lt_rc, expect_nonzero_exit, expect_lt_op_row_pass, expect_long_horizon_fail_row)
#
# expect_lt_op_row_pass: whether the long-term operational module rows exit
# successfully (no fatal abort caused by this publication exit alone).
# expect_long_horizon_fail_row: whether a FAIL row for the long-horizon sync
# sub-step appears in the output.
#
# Operational semantics match the shared helper's contracts:
#   0  → success; no row; overall exit 0
#   2  → no-records warning; no row; overall exit 0
#   4  → informational norm failure; no row; overall exit 0
#   6  → sub-step FAIL row (from helper); run continues; overall exit nonzero
#   1/3/5 → fatal; caller records FAIL row; abort or continue
_LT_OP_RC_CASES = [
    (0, False, False),
    (2, False, False),
    (4, False, False),
    (6, True, True),
    (1, True, True),
    (3, True, True),
    (5, True, True),
]


class TestLongTermOperationalPublicationWiring:
    """PP-075 W1: long-horizon publication wiring in run_long_term_operational_pipeline.

    Contracts:
    - runoff → one publication → weather gateway order
    - publication occurs on no-active-mode days (before the skip gate)
    - org-skipped LT pipeline does not publish
    - failed runoff never publishes (default and continue-on-error)
    - dry-run performs no writes
    - RUNOFF_LONG_HORIZON_TARGET_YEAR forwarded as --target-year
    - LT_FORECAST_TODAY alone → no --today / --target-year to writer
    - exit 6 → exactly one FAIL row (from helper, not duplicated by caller)
    - fatal exits (1/3/5) → FAIL row + abort or continue per flag
    - sticky failure not erased by later no-active-mode skip or success
    """

    def test_writer_called_exactly_once_on_success(self, synth_tree):
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr
        assert result.returncode == 0, out
        calls = _writer_calls(synth_tree)
        assert len(calls) == 1, (
            f"expected exactly one sync_long_horizon_hydrograph.py call, got: {calls}"
        )

    def test_runoff_precedes_writer_in_call_log(self, synth_tree):
        """Ordering: preprocessing_runoff.py call appears before the writer."""
        run_main(synth_tree, "long-term-operational")
        all_calls = synth_tree.calls()
        runoff_indices = [
            i
            for i, ln in enumerate(all_calls)
            if "module=preprocessing_runoff" in ln and "script=preprocessing_runoff.py" in ln
        ]
        writer_indices = [
            i for i, ln in enumerate(all_calls) if "script=sync_long_horizon_hydrograph.py" in ln
        ]
        assert runoff_indices, "preprocessing_runoff.py was not called"
        assert writer_indices, "sync_long_horizon_hydrograph.py was not called"
        assert max(runoff_indices) < min(writer_indices), (
            "publication must come after the runoff preprocessing call"
        )

    def test_writer_precedes_gateway_in_call_log(self, synth_tree):
        """Ordering: writer call appears before any preprocessing_gateway call.
        run_preprocessing_gateway runs before the no-active-mode gate so this
        holds even with no active modes (the default synth_tree schedule).
        """
        run_main(synth_tree, "long-term-operational")
        all_calls = synth_tree.calls()
        writer_indices = [
            i for i, ln in enumerate(all_calls) if "script=sync_long_horizon_hydrograph.py" in ln
        ]
        gateway_indices = [
            i for i, ln in enumerate(all_calls) if "module=preprocessing_gateway" in ln
        ]
        assert writer_indices, "sync_long_horizon_hydrograph.py was not called"
        assert gateway_indices, (
            "preprocessing_gateway was not called -- run_preprocessing_gateway must "
            "run before the no-active-mode gate"
        )
        assert min(writer_indices) < min(gateway_indices), (
            "publication must precede the weather gateway processing"
        )

    def test_writer_called_on_no_active_mode_day(self, synth_tree):
        """Publication occurs before the no-active-mode return gate.
        Default synth_tree returns empty active modes from lt_schedule_query.py.
        """
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr
        assert result.returncode == 0, out
        calls = _writer_calls(synth_tree)
        assert calls, "writer must be called even on a no-active-mode day; output:\n" + out
        # The no-active-mode skip row must still appear.
        assert "long_term_forecasting (operational)" in out, (
            "long_term_forecasting (operational) skip row must still appear"
        )

    @pytest.mark.parametrize("continue_on_error", [False, True])
    def test_runoff_failure_skips_publication(self, synth_tree, continue_on_error):
        """Failed runoff never triggers publication, with or without continue-on-error."""
        synth_tree.override(
            "preprocessing_runoff",
            'if [ "$script" = "preprocessing_runoff.py" ]; then exit 1; fi',
        )
        result = run_main(synth_tree, "long-term-operational", continue_on_error=continue_on_error)
        assert result.returncode != 0
        calls = _writer_calls(synth_tree)
        assert not calls, (
            f"writer must not be called when runoff fails "
            f"(continue_on_error={continue_on_error}); calls: {calls}"
        )

    def test_dry_run_skips_publication(self, synth_tree):
        """--dry-run must not invoke sync_long_horizon_hydrograph.py."""
        run_main(synth_tree, "long-term-operational", dry_run=True)
        assert not _writer_calls(synth_tree), (
            "sync_long_horizon_hydrograph.py must not be invoked under --dry-run"
        )

    def test_org_skip_suppresses_publication(self, synth_tree):
        """An org that skips long_term_forecasting (demo) must also skip the
        publication: run_long_term_operational_pipeline returns early before
        runoff or the writer are ever invoked.
        """
        result = run_main(
            synth_tree,
            "long-term-operational",
            extra_env={"ieasyhydroforecast_organization": "demo"},
        )
        out = result.stdout + result.stderr
        assert result.returncode == 0, out
        # Neither runoff nor the writer may have been called.
        assert not any("module=preprocessing_runoff" in ln for ln in synth_tree.calls()), (
            "runoff must not be called when the org gate skips long-term-operational"
        )
        assert not _writer_calls(synth_tree), (
            "writer must not be called when the org gate skips long-term-operational"
        )

    def test_explicit_year_forwarded_as_target_year(self, synth_tree):
        """RUNOFF_LONG_HORIZON_TARGET_YEAR is forwarded as --target-year."""
        result = run_main(
            synth_tree,
            "long-term-operational",
            extra_env={"RUNOFF_LONG_HORIZON_TARGET_YEAR": "2024"},
        )
        out = result.stdout + result.stderr
        assert result.returncode == 0, out
        calls = _writer_calls(synth_tree)
        assert calls, "writer was not called"
        assert any("--target-year" in ln and "2024" in ln for ln in calls), (
            f"--target-year 2024 not found in writer call args: {calls}"
        )

    def test_lt_forecast_today_alone_not_forwarded_to_writer(self, synth_tree):
        """LT_FORECAST_TODAY without RUNOFF_LONG_HORIZON_TARGET_YEAR must not
        pass --today or --target-year to the long-horizon writer.
        """
        result = run_main(
            synth_tree,
            "long-term-operational",
            extra_env={"LT_FORECAST_TODAY": "2024-01-15"},
        )
        out = result.stdout + result.stderr
        assert result.returncode == 0, out
        calls = _writer_calls(synth_tree)
        assert calls, "writer was not called"
        assert not any("--today" in ln for ln in calls), (
            f"--today must not be forwarded from LT_FORECAST_TODAY: {calls}"
        )
        assert not any("--target-year" in ln for ln in calls), (
            f"--target-year must not appear when only LT_FORECAST_TODAY is set: {calls}"
        )

    @pytest.mark.parametrize(
        ("lt_rc", "expect_nonzero_exit", "expect_long_horizon_fail_row"),
        _LT_OP_RC_CASES,
        ids=[f"lt_rc={case[0]}" for case in _LT_OP_RC_CASES],
    )
    def test_lt_op_exit_code_table(
        self, synth_tree, lt_rc, expect_nonzero_exit, expect_long_horizon_fail_row
    ):
        """Exit-code routing for the operational publication path.

        Exit 6: sub-step FAIL row recorded by helper; run continues; overall
        exit nonzero because print_summary sees the FAIL row.
        Exits 1/3/5: caller records FAIL row + aborts (CONTINUE_ON_ERROR=false).
        Exits 0/2/4: no failure row; run exits 0 (all other steps succeed).
        """
        _override_sync_exit_code(synth_tree, lt_rc)
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        if expect_nonzero_exit:
            assert result.returncode != 0, f"lt_rc={lt_rc}: expected nonzero exit; output:\n{out}"
        else:
            assert result.returncode == 0, f"lt_rc={lt_rc}: expected zero exit; output:\n{out}"

        if expect_long_horizon_fail_row:
            assert f"{_LONG_HORIZON_ROW}: FAIL" in out, (
                f"lt_rc={lt_rc}: expected a FAIL row for '{_LONG_HORIZON_ROW}'; output:\n{out}"
            )
        else:
            assert _LONG_HORIZON_ROW not in out, (
                f"lt_rc={lt_rc}: must not record any row for '{_LONG_HORIZON_ROW}'; output:\n{out}"
            )

    def test_exit6_no_duplicate_failure_row(self, synth_tree):
        """Exit 6: the helper records exactly one FAIL row; the operational
        caller must not add a duplicate.
        """
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        fail_row_count = out.count(f"{_LONG_HORIZON_ROW}: FAIL")
        assert fail_row_count == 1, (
            f"expected exactly one FAIL row for '{_LONG_HORIZON_ROW}' (exit 6), "
            f"got {fail_row_count}; output:\n{out}"
        )

    def test_fatal_exit_records_failure_and_error_details(self, synth_tree):
        """Exit 1: a distinctive marker emitted by the writer appears under
        MODULE ERROR DETAILS, confirming CURRENT_MODULE_LOG was still pointing
        at the long-horizon log when the FAIL row was recorded.
        """
        synth_tree.override(
            "preprocessing_runoff",
            textwrap.dedent("""\
                if [ "$script" = "preprocessing_runoff.py" ]; then
                    exit 0
                fi
                if [ "$script" = "sync_long_horizon_hydrograph.py" ]; then
                    echo "LT_OP_WRITER_FAIL_MARKER_e39b"
                    exit 1
                fi
                """),
        )
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out, (
            f"a FAIL row for the long-horizon sync must appear on fatal exit 1; output:\n{out}"
        )
        assert "MODULE ERROR DETAILS" in out, out
        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "LT_OP_WRITER_FAIL_MARKER_e39b" in details, (
            "writer output must appear under MODULE ERROR DETAILS so the operator "
            "sees what caused the publication failure; got:\n" + details
        )

    def test_exit6_error_points_to_run_summary_and_its_log(self, synth_tree):
        """Exit 6 on the operational path: the ERROR message names the
        LONG-HORIZON RUN SUMMARY block and the sub-step log file, matching
        the same pointer contract as on the maintenance path (Group C).
        """
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert "Long-horizon hydrograph sync had SDK norm lookup failure(s)" in out
        assert "LONG-HORIZON RUN SUMMARY" in out, (
            "the exit-6 ERROR line should name the LONG-HORIZON RUN SUMMARY block"
        )
        assert "preprocessing_runoff_long_horizon.log" in out, (
            "the exit-6 ERROR line should point at the sub-step log file"
        )

    def test_fatal_exit_with_continue_on_error_still_nonzero(self, synth_tree):
        """With --continue-on-error, a fatal publication exit (exit 1) still
        makes the final run exit nonzero and records the FAIL row.
        """
        _override_sync_exit_code(synth_tree, 1)
        result = run_main(synth_tree, "long-term-operational", continue_on_error=True)
        out = result.stdout + result.stderr

        assert result.returncode != 0, "--continue-on-error must not mask a fatal publication exit"
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out, (
            "FAIL row must still be recorded under --continue-on-error; output:\n" + out
        )

    def test_sticky_failure_not_erased_by_no_active_mode_return(self, synth_tree):
        """Exit 6 (sub-step FAIL row) + no-active-mode skip (the default):
        the no-active-mode return must not erase the FAIL row; the run must
        exit nonzero.
        """
        # Default synth_tree already has empty active modes.
        _override_sync_exit_code(synth_tree, 6)
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        assert result.returncode != 0, (
            "a sub-step FAIL row (exit 6) must keep the run nonzero even when "
            "LT has no active modes and returns early; output:\n" + out
        )
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out

    def test_exit_six_operational_log_attributed_to_long_horizon_log(self, synth_tree):
        """Exit 6 on the operational path: the FAIL row for the long-horizon
        sync sub-step must reference the long-horizon log (not whatever
        CURRENT_MODULE_LOG happened to be before the helper ran).
        """
        synth_tree.override(
            "preprocessing_runoff",
            textwrap.dedent("""\
                if [ "$script" = "preprocessing_runoff.py" ]; then
                    exit 0
                fi
                if [ "$script" = "sync_long_horizon_hydrograph.py" ]; then
                    echo "LT_OP_EXIT6_LOG_ATTRIBUTION_MARKER"
                    exit 6
                fi
                """),
        )
        result = run_main(synth_tree, "long-term-operational")
        out = result.stdout + result.stderr

        assert result.returncode != 0
        assert f"{_LONG_HORIZON_ROW}: FAIL" in out
        assert "MODULE ERROR DETAILS" in out

        details = out.split("MODULE ERROR DETAILS", 1)[1]
        assert "LT_OP_EXIT6_LOG_ATTRIBUTION_MARKER" in details, (
            "MODULE ERROR DETAILS for exit-6 on the operational path must tail "
            "the long-horizon log (the sub-step that failed), not the runoff log "
            "or '(no output captured)'; got:\n" + details
        )


@pytest.mark.parametrize("target", ["daily", "long-term-operational"])
@pytest.mark.parametrize("decision", ["exit 17", "echo not-json; exit 0", "echo '{}'; exit 0"])
def test_long_term_schedule_error_is_not_a_quiet_day(synth_tree, target, decision):
    synth_tree.override(
        "long_term_forecasting",
        f'if [ "$script" = "lt_schedule_query.py" ]; then {decision}; fi',
    )

    result = run_main(synth_tree, target, continue_on_error=True)
    output = result.stdout + result.stderr

    assert result.returncode == 1, output
    assert "long_term_schedule: FAIL" in output, output
    assert "Long-term schedule query failed or returned invalid JSON" in output, output
    lt_calls = [line for line in synth_tree.calls() if "module=long_term_forecasting" in line]
    assert len(lt_calls) == 1 and "script=lt_schedule_query.py" in lt_calls[0]
    assert not any(
        "script=postprocessing_operational_long_term.py" in line for line in synth_tree.calls()
    )


def test_operational_validation_uses_the_same_date_and_only_scheduled_manifests(synth_tree):
    synth_tree.override(
        "long_term_forecasting",
        'if [ "$script" = "lt_schedule_query.py" ]; then '
        'echo \'{"active_modes":["month_0"],"skill_metric_types":["MONTHLY"]}\'; exit 0; fi',
    )
    result = run_main(
        synth_tree, "long-term-operational", extra_env={"LT_FORECAST_TODAY": "2026-11-13"}
    )
    assert result.returncode == 0, result.stdout + result.stderr
    schedule = next(line for line in synth_tree.calls() if "script=lt_schedule_query.py" in line)
    forecast = next(line for line in synth_tree.calls() if "script=run_forecast.py" in line)
    validator = next(line for line in synth_tree.calls() if "script=../validate_pipeline/" in line)
    assert "--today 2026-11-13" in schedule
    assert "--today 2026-11-13" in forecast
    manifest = forecast.split("--validation-manifest ", 1)[1].split()[0]
    assert manifest.endswith("/month_0.json")
    assert f"--forecast-date 2026-11-13 --lt-operational-manifest {manifest}" in validator
    assert validator.count("--lt-operational-manifest") == 1

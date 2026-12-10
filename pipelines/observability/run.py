"""
Observability runner: executes any pipeline script and records it as a step run.

    python -m pipelines.observability.run <pipeline> <script.py> [--step NAME] [-- script args...]

What it adds, with zero changes to the script:
  * dependency preflight (`--requires pg,s3`): a service that is down fails the step BEFORE the script runs, in
    one `dependency_unavailable` event with the cause, exit code 75 (pipelines/commons/dependencies.py)
  * audit.pipeline_step_runs row (running -> success/skipped/failed, duration, exit code, error)
  * structured `step_started` / `step_finished` events (Loki)
  * alert on partial loads (Telegram / Slack / Discord / generic webhook, if configured);
    hard failures are alerted by the Airflow callbacks after the last retry
  * exit code is preserved, so Airflow semantics do not change (99 = skipped, !=0 = failed)
  * a value the next task needs (`current_step().set_result(x)`) is printed as the last stdout line on success,
    which is what BashOperator pushes to XCom

Scripts can enrich the run with volumes via `current_step().add(rows_out=...)`.
"""
from __future__ import annotations

import argparse
import logging
import os
import runpy
import signal
import sys
import traceback

from pipelines.commons.dependencies import (EXIT_DEPENDENCY_UNAVAILABLE, DependencyUnavailable, check_all,
                                            parse_requires)
from pipelines.commons.logger import get_logger, log_event
from pipelines.observability.alerting import send_alert
from pipelines.observability.tracker import StepRun, _set_current

logger = get_logger("observability.runner")


class _Terminated(BaseException):
    """Raised inside the step when Airflow (execution_timeout, manual stop) sends SIGTERM."""


def _on_sigterm(signum, _frame):
    raise _Terminated(signum)


def runner_command(pipeline: str, target: str, *, module: bool = False, requires=(), args: str = "") -> str:
    """The command line that runs `target` through this runner (what the DAG tasks execute).

    `requires`: services checked before the script runs (pg, s3); a missing one fails the step with exit code 75
    and its cause. Built here, next to the parser that reads it, so the two cannot drift (tests/test_runner.py).
    """
    if isinstance(requires, str):
        requires = (requires,)
    cmd = f"python -u -m pipelines.observability.run {pipeline} {target}"
    if module:
        cmd += " --module"
    if requires:
        cmd += f" --requires {','.join(requires)}"
    if args:
        cmd += f" -- {args}"
    return cmd


def _exit_code(exc: SystemExit) -> int:
    code = exc.code
    if code is None:
        return 0
    if isinstance(code, int):
        return code
    print(code, file=sys.stderr)  # sys.exit("message") semantics
    return 1


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    script_args: list[str] = []
    if "--" in argv:
        idx = argv.index("--")
        argv, script_args = argv[:idx], argv[idx + 1:]

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("pipeline", help="logical pipeline name: anp | rfb | lc214 | obs ...")
    parser.add_argument("script", help="path to the python script (or module with -m semantics if --module)")
    parser.add_argument("--step", help="step name (default: Airflow task_id or script file name)")
    parser.add_argument("--module", action="store_true", help="treat `script` as a python module path")
    parser.add_argument("--requires", default="", metavar="pg,s3",
                        help="services checked before the script runs (pipelines/commons/dependencies.py)")
    args = parser.parse_args(argv)
    try:
        requires = parse_requires(args.requires)
    except ValueError as exc:
        parser.error(str(exc))

    default_name = args.script.rsplit(".", 1)[-1] if args.module else os.path.splitext(os.path.basename(args.script))[0]
    step_name = args.step or os.getenv("AIRFLOW_CTX_TASK_ID") or default_name
    step = StepRun(pipeline=args.pipeline, step=step_name, script=args.script)
    _set_current(step)
    step.start()

    if requires:
        try:
            step.set(requires=list(requires), preflight_ms=check_all(requires))
        except DependencyUnavailable as exc:
            # the root cause in one event, before the script can fail somewhere inside with a stack trace
            log_event(logger, "dependency_unavailable", f"{exc.dependency} unavailable: {exc.cause}",
                      level=logging.ERROR, dependency=exc.dependency, error_type=exc.error_type,
                      pipeline=args.pipeline, step=step_name)
            step.finish(exit_code=EXIT_DEPENDENCY_UNAVAILABLE, error=f"dependency_unavailable: {exc}")
            return EXIT_DEPENDENCY_UNAVAILABLE

    exit_code, error = 0, None
    sys.argv = [args.script, *script_args]
    # Without this, a SIGTERM kills the process before finish(): the audit row stays "running" forever
    signal.signal(signal.SIGTERM, _on_sigterm)
    try:
        if args.module:
            runpy.run_module(args.script, run_name="__main__", alter_sys=True)
        else:
            runpy.run_path(args.script, run_name="__main__")
    except SystemExit as exc:
        exit_code = _exit_code(exc)
        if exit_code not in (0, 99):
            error = f"script exited with code {exit_code}"
    except _Terminated:
        exit_code = 128 + signal.SIGTERM
        error = "terminated by SIGTERM (Airflow execution_timeout or manual stop)"
    except BaseException:  # noqa: BLE001 - we must record *anything* that kills the step
        exit_code = 1
        error = traceback.format_exc()
        traceback.print_exc()

    step.finish(exit_code=exit_code, error=error)

    # Hard failures are alerted once, by the Airflow on_failure_callback (after retries).
    # Here we only alert what Airflow cannot see: a step that "succeeded" with partial data.
    if step.status == "success" and step.counters.get("files_failed"):
        send_alert(
            title=f"Partial load: {args.pipeline}.{step_name}",
            message=f"{step.counters.get('files_failed')} file(s) failed, {step.counters.get('files_ok', 0)} ok",
            severity="warning",
            fields={"dag_id": step.dag_id, "run_id": step.dag_run_id},
        )
    if step.status == "success" and step.result is not None:
        # last, after every log line: BashOperator pushes the last stdout line to XCom (current_step().set_result)
        sys.stderr.flush()
        print(step.result, flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())

import textwrap

import pytest

from pipelines.observability import run
from pipelines.observability.tracker import current_step


def _script(tmp_path, body: str) -> str:
    path = tmp_path / "step.py"
    path.write_text(textwrap.dedent(body))
    return str(path)


@pytest.mark.parametrize("body,code", [
    ("print('ok')", 0),
    ("import sys; sys.exit(99)", 99),       # no new data -> Airflow skip
    ("import sys; sys.exit(3)", 3),
    ("raise ValueError('boom')", 1),
])
def test_runner_preserves_exit_codes(tmp_path, body, code):
    assert run.main(["test", _script(tmp_path, body), "--step", "s"]) == code


def test_runner_collects_metrics_and_status(tmp_path):
    script = _script(tmp_path, """
        from pipelines.observability import current_step
        step = current_step()
        step.add(rows_in=10, files_total=2)
        step.add(rows_in=5, rows_out=12, source="unit-test")
    """)
    assert run.main(["test", script, "--step", "metrics"]) == 0
    step = current_step()
    assert step.status == "success"
    assert step.counters == {"rows_in": 15, "files_total": 2, "rows_out": 12}
    assert step.metrics["source"] == "unit-test"


def test_failed_step_records_traceback(tmp_path):
    run.main(["test", _script(tmp_path, "raise RuntimeError('source down')"), "--step", "boom"])
    step = current_step()
    assert step.status == "failed"
    assert "source down" in step.error_message


def test_script_args_are_forwarded(tmp_path):
    script = _script(tmp_path, "import sys; sys.exit(0 if sys.argv[1:] == ['--pipeline', 'anp'] else 2)")
    assert run.main(["test", script, "--", "--pipeline", "anp"]) == 0


# ------------------------------------------------------------------ dependency preflight (--requires)
def test_unavailable_dependency_fails_before_the_script_runs(tmp_path, monkeypatch):
    from pipelines.commons.dependencies import DependencyUnavailable

    marker = tmp_path / "ran"
    script = _script(tmp_path, f"open({str(marker)!r}, 'w').write('x')")

    def down(names):
        raise DependencyUnavailable("pg", "cannot connect to postgres:5432/datalab: connection refused",
                                    "OperationalError")

    monkeypatch.setattr(run, "check_all", down)
    assert run.main(["test", script, "--step", "s", "--requires", "pg,s3"]) == 75
    step = current_step()
    assert not marker.exists()                                   # no work done against a missing service
    assert step.status == "failed" and step.exit_code == 75
    assert step.error_message.startswith("dependency_unavailable: pg: cannot connect")


def test_available_dependencies_are_recorded_with_their_latency(tmp_path, monkeypatch):
    seen = []

    def up(names):
        seen.append(names)
        return {n: 2.5 for n in names}

    monkeypatch.setattr(run, "check_all", up)
    assert run.main(["test", _script(tmp_path, "print('ok')"), "--requires", "s3,pg"]) == 0
    step = current_step()
    assert seen == [("s3", "pg")]
    assert step.metrics["requires"] == ["s3", "pg"] and step.metrics["preflight_ms"] == {"s3": 2.5, "pg": 2.5}


def test_no_requires_means_no_preflight(tmp_path, monkeypatch):
    monkeypatch.setattr(run, "check_all", lambda names: pytest.fail("preflight ran without --requires"))
    assert run.main(["test", _script(tmp_path, "print('ok')")]) == 0
    assert "preflight_ms" not in current_step().metrics


def test_unknown_dependency_is_a_usage_error(tmp_path):
    with pytest.raises(SystemExit) as exc:
        run.main(["test", _script(tmp_path, "print('ok')"), "--requires", "ollama"])
    assert exc.value.code == 2


@pytest.mark.parametrize("kw,expected", [
    ({}, "python -u -m pipelines.observability.run rfb /x/s.py"),
    ({"requires": "pg"}, "python -u -m pipelines.observability.run rfb /x/s.py --requires pg"),
    ({"requires": ("s3", "pg"), "args": "--force"},
     "python -u -m pipelines.observability.run rfb /x/s.py --requires s3,pg -- --force"),
])
def test_runner_command(kw, expected):
    assert run.runner_command("rfb", "/x/s.py", **kw) == expected


def test_the_command_the_dag_builds_is_the_one_the_runner_reads(tmp_path, monkeypatch):
    """Round trip: what dag_helpers puts in bash_command parses back into the same requires and script args."""
    import shlex

    seen = {}
    monkeypatch.setattr(run, "check_all", lambda names: seen.setdefault("requires", names) and {})
    script = _script(tmp_path, "import sys; sys.exit(0 if sys.argv[1:] == ['--pipeline', 'anp'] else 2)")
    cmd = run.runner_command("obs", script, requires=("pg",), args="--pipeline anp")
    argv = shlex.split(cmd)[4:]                     # drop `python -u -m pipelines.observability.run`
    assert run.main(argv) == 0
    assert seen["requires"] == ("pg",)


# ------------------------------------------------------------------ the step's result -> XCom
def test_result_is_the_last_stdout_line_on_success(tmp_path, capfd):
    script = _script(tmp_path, """
        from pipelines.observability import current_step
        print("a log line the script writes")
        current_step().set_result(42)
    """)
    assert run.main(["test", script, "--step", "with_result"]) == 0
    out = capfd.readouterr().out.strip().splitlines()
    assert out[-1] == "42"                       # BashOperator pushes the last line: the lote_id, not a log line


def test_no_result_line_when_the_step_fails(tmp_path, capfd):
    script = _script(tmp_path, """
        from pipelines.observability import current_step
        current_step().set_result(42)
        raise SystemExit(1)
    """)
    assert run.main(["test", script, "--step", "failed_with_result"]) == 1
    assert "42" not in capfd.readouterr().out.strip().splitlines()[-1:]

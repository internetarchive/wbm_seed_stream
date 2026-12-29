import subprocess
from unittest.mock import Mock

import pytest

from spark import file_watcher
from testing.profiler_integration import get_active_profiler, set_active_profiler


@pytest.fixture
def job(tmp_path, monkeypatch):
    source = tmp_path / "batch.tsv"
    source.write_text("1756684800\thttps://example.org/\n", encoding="utf-8")
    profiler = Mock()
    submit = Mock()
    monkeypatch.setattr(file_watcher, "configure_spark_logging", Mock())
    monkeypatch.setattr(file_watcher, "setup_spark_environment", Mock())
    monkeypatch.setattr(file_watcher, "create_profiler_for_job", Mock(return_value=profiler))
    monkeypatch.setattr(file_watcher.SparkConfig, "SPARK_JOB_PATH", __file__)
    monkeypatch.setattr(file_watcher.subprocess, "run", submit)
    watcher = file_watcher.FileWatcher(tmp_path, tmp_path / "output")
    monkeypatch.setattr(watcher, "_should_recreate_zip", lambda: False)
    yield watcher, source, submit, profiler
    set_active_profiler(None)


@pytest.mark.parametrize("contents, reason", [
    ("", "empty"),
    ("1\thttps://example.org\nmalformed\n", "line 2"),
    ("1\t \n", "line 1"),
    ("\t\n", "line 1"),
    ("1\turl\textra\n", "line 1"),
])
def test_invalid_tsv_stays_in_place(job, caplog, contents, reason):
    watcher, source, submit, _ = job
    source.write_text(contents, encoding="utf-8")
    watcher._trigger_spark_job(source)
    submit.assert_not_called()
    assert source.exists()
    assert source.name in caplog.text
    assert reason in caplog.text


def test_missing_job_script(job, monkeypatch, caplog):
    watcher, source, submit, _ = job
    monkeypatch.setattr(file_watcher.SparkConfig, "SPARK_JOB_PATH", "missing_job.py")
    watcher._trigger_spark_job(source)
    submit.assert_not_called()
    assert source.exists()
    assert "missing_job.py" in caplog.text
    assert source.name in caplog.text


@pytest.mark.parametrize("failure, reason", [
    (subprocess.CalledProcessError(2, "spark-submit", stderr="driver failed"), "exit code 2"),
    (subprocess.TimeoutExpired("spark-submit", 30, stderr=b"driver failed"), "30 seconds"),
])
def test_submission_failure(job, caplog, failure, reason):
    watcher, source, submit, profiler = job
    submit.side_effect = failure
    watcher._trigger_spark_job(source)
    assert source.name in caplog.text
    assert reason in caplog.text
    assert "driver failed" in caplog.text
    events = {call.args[0]: call.args[1] for call in profiler.log_process_event.call_args_list}
    assert "driver failed" in events["spark_job_error"]
    assert "job_completed" not in events
    profiler.stop_monitoring.assert_called_once()
    assert get_active_profiler() is None


def test_setup_failure_stops_profiler(job, monkeypatch, caplog):
    watcher, source, submit, profiler = job
    monkeypatch.setattr(file_watcher.shutil, "move", Mock(side_effect=OSError("disk full")))
    watcher._trigger_spark_job(source)
    submit.assert_not_called()
    assert source.exists()
    assert "disk full" in caplog.text
    assert source.name in caplog.text
    assert profiler.log_process_event.call_args.args[0] == "error"
    profiler.stop_monitoring.assert_called_once()
    assert get_active_profiler() is None


def test_successful_submission(job):
    watcher, source, submit, profiler = job
    watcher._trigger_spark_job(source)
    submit.assert_called_once()
    assert not source.exists()
    assert profiler.log_process_event.call_args.args[0] == "job_completed"
    profiler.stop_monitoring.assert_called_once()
    assert get_active_profiler() is None

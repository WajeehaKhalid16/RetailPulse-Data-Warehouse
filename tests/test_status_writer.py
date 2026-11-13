"""Optional --status-file monitoring: off by default, atomic JSON, final state, never disturbs the pipeline."""
import importlib.util
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Mesh-Join"))
from run_control import RunControl, parse_run_options  # noqa: E402
from status_writer import StatusWriter, final_state  # noqa: E402

SECRET = "pw-Never-Print-123"


class FakePipeline:
    def __init__(self, errors=(), loaded=False, broken=False):
        self._errors, self.loaded, self.broken, self.calls = list(errors), loaded, broken, 0

    def snapshot(self):
        self.calls += 1
        if self.broken:
            raise RuntimeError("snapshot failed")
        return {"records_in_h": 12, "buffer": {"total": 3, "capacity": 1000}, "online_sent": 99,
                "groups_released": 2, "shed_pending": 5, "facts_loaded": 80, "error": None}

    def all_data_loaded(self):
        return self.loaded

    def errors(self):
        return self._errors


def test_option_is_off_by_default():
    assert parse_run_options([]).status_file is None
    assert parse_run_options(["--status-file", "x.json"]).status_file == "x.json"


def test_document_contents_and_no_credentials(tmp_path):
    path = tmp_path / "logs" / "status.json"
    control = RunControl(speed_mode="non-peak")
    w = StatusWriter(str(path), control, FakePipeline(), "retail_dw_test", live_cache=True)
    assert w.write("running") is True
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["state"] == "running" and doc["database"] == "retail_dw_test" and doc["load_mode"] == "live_cache"
    assert (doc["form_mode"], doc["arrival_mode"], doc["current_speed"]) == ("both", "non-peak", 10.0)
    assert doc["snapshot"]["records_in_h"] == 12 and doc["snapshot"]["buffer"]["capacity"] == 1000
    assert abs(doc["written_at_epoch"] - time.time()) < 5 and doc["written_at"] and doc["started_at"]
    text = path.read_text(encoding="utf-8").lower()
    assert "password" not in text and "user" not in text
    assert [f for f in os.listdir(path.parent) if f.endswith(".tmp")] == []      # temporary file replaced


def test_periodic_writes_and_final_state(tmp_path):
    path = tmp_path / "status.json"
    pipe = FakePipeline()
    w = StatusWriter(str(path), RunControl(), pipe, "retail_dw_test", interval=0.05)
    w.start()
    time.sleep(0.3)
    assert w.writes >= 3 and json.loads(path.read_text(encoding="utf-8"))["state"] == "running"
    pipe.loaded = True
    assert w.finish(final_state(pipe)) is True and not w.is_alive()
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["state"] == "completed" and doc["all_data_loaded"] is True
    assert final_state(FakePipeline()) == "stopped" and final_state(FakePipeline(errors=["x"])) == "error"


def test_write_failures_never_raise(tmp_path):
    w = StatusWriter(str(tmp_path / "s.json"), RunControl(), FakePipeline(broken=True), "db")
    assert w.write("running") is False and "snapshot failed" in w.last_error
    blocked = tmp_path / "is_a_folder.json"
    blocked.mkdir()
    w2 = StatusWriter(str(blocked), RunControl(), FakePipeline(), "db")
    assert w2.write("running") is False and w2.finish("stopped") is False


def test_writer_only_reads_the_pipeline(tmp_path):
    class Strict(FakePipeline):
        def __getattr__(self, name):
            raise AssertionError(f"status writer touched pipeline.{name}")
    control = RunControl()
    before = (control.form, control.speed_mode, control.speeds(), control.stop_producers.is_set())
    w = StatusWriter(str(tmp_path / "s.json"), control, Strict(), "db")
    assert w.write("running")
    assert (control.form, control.speed_mode, control.speeds(), control.stop_producers.is_set()) == before


# ------------------------------------------------------------------ main(): with and without the option
def _run_main(monkeypatch, tmp_path, argv):
    spec = importlib.util.spec_from_file_location("mesh_main_status", os.path.join(os.path.dirname(__file__), "..", "Mesh-Join", "main.py"))
    M = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(M)
    excel = tmp_path / "Online Retail.xlsx"
    excel.write_bytes(b"x")
    log = []

    class P(FakePipeline):
        live_cache = False

        def restart_summary(self):
            return "restart checks: none"

        def start(self):
            log.append("start")

        def shutdown(self, timeout=None):
            log.append("shutdown")
            return {}

        def snapshot(self):
            return {**super().snapshot(), "online_skipped_loaded": 0}
    conn = type("C", (), {"close": lambda self: None})
    monkeypatch.setattr(M, "prepare_files", lambda *a, **k: ({}, {}))
    monkeypatch.setattr(M, "prepare_schema", lambda *a, **k: None)
    monkeypatch.setattr(M, "staging_sources", lambda r: {})
    monkeypatch.setattr(M, "load_staging", lambda *a, **k: None)
    monkeypatch.setattr(M, "build_runtime", lambda *a, **k: (P(loaded=True), {"loader": conn()}))
    monkeypatch.setattr(M, "MySQLShedStore", lambda c: type("S", (), {"totals": lambda self: {"shed_peak": 0, "shed_non_peak": 0, "recovered": 0}})())
    prompts = iter(["", "", "retail_dw_test", "", str(tmp_path / "online.csv"), str(excel)])
    cmds = iter(["status", "quit"])
    out = []
    code = M.main(argv, ask=lambda p="": next(prompts), secret=lambda p: SECRET, out=lambda *a: out.append(" ".join(map(str, a))),
                  connect=lambda s: conn(), read_command=lambda p="": next(cmds))
    return code, "\n".join(out), log


def test_main_without_option_writes_no_file(monkeypatch, tmp_path):
    code, text, log = _run_main(monkeypatch, tmp_path, [])
    assert code == 0 and "Monitoring:" not in text and log == ["start", "shutdown"]
    assert not list(tmp_path.glob("*.json"))


def test_main_with_option_writes_final_state_without_credentials(monkeypatch, tmp_path):
    path = tmp_path / "logs" / "pipeline_status.json"
    code, text, log = _run_main(monkeypatch, tmp_path, ["--status-file", str(path)])
    assert code == 0 and "Monitoring: status written every 2 s" in text and "RUN COMPLETED" in text
    doc = json.loads(path.read_text(encoding="utf-8"))
    assert doc["state"] == "completed" and doc["database"] == "retail_dw_test" and doc["load_mode"] == "direct"
    assert SECRET not in path.read_text(encoding="utf-8") and SECRET not in text

from pathlib import Path

from streamlit.testing.v1 import AppTest

from radar import processor

DASHBOARD = str(Path(__file__).parent.parent / "dashboard.py")


def test_dashboard_renders(tmp_path, log, monkeypatch):
    processor.process(tmp_path / "radar.db", log)
    monkeypatch.setenv("RADAR_DB", str(tmp_path / "radar.db"))
    app = AppTest.from_file(DASHBOARD, default_timeout=30).run()
    assert not app.exception
    assert [m.value for m in app.metric][2] == "1"  # edit war pages

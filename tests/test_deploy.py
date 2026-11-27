"""Проверки шаблонов systemd: файлы должны оставаться рабочими и согласованными."""

from __future__ import annotations

from pathlib import Path

DEPLOY_DIR = Path(__file__).parents[1] / "deploy"


def _read(name: str) -> str:
    return (DEPLOY_DIR / name).read_text(encoding="utf-8")


def test_service_runs_download_command() -> None:
    text = _read("geolfond.service")

    assert "Type=oneshot" in text
    assert "User=geolfond" in text
    assert "ExecStart=/opt/geolfond/.venv/bin/geolfond download" in text
    assert "--config /etc/geolfond/config.toml" in text
    assert "StateDirectory=geolfond" in text
    assert "ProtectSystem=strict" in text
    # Сервисом управляет таймер: включать его в multi-user.target не нужно.
    assert "WantedBy=" not in text


def test_timer_is_daily_and_persistent() -> None:
    text = _read("geolfond.timer")

    assert "OnCalendar=*-*-* 04:20:00" in text
    assert "RandomizedDelaySec=" in text
    assert "Persistent=true" in text
    assert "Unit=geolfond.service" in text
    assert "WantedBy=timers.target" in text


def test_deploy_files_are_consistent() -> None:
    service = _read("geolfond.service")
    readme = _read("README.md")

    for name in ("geolfond.service", "geolfond.timer"):
        assert (DEPLOY_DIR / name).is_file()
        assert name in readme
    assert "systemctl enable --now geolfond.timer" in readme
    assert "config.example.toml" in readme
    assert "/var/lib/geolfond" in readme
    assert "StateDirectory=geolfond" in service

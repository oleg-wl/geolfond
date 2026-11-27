# Запуск geolfond по расписанию (systemd)

Шаблоны рассчитаны на сервер с systemd: сервис делает одну выгрузку, таймер
запускает его каждый день.

| Файл | Назначение |
| --- | --- |
| `geolfond.service` | одна выгрузка (`Type=oneshot`) от пользователя `geolfond` |
| `geolfond.timer` | запуск сервиса ежедневно в 04:20 + случайный разброс до 45 минут |

Шаблоны предполагают такую раскладку:

| Что | Где |
| --- | --- |
| код и venv | `/opt/geolfond` (`/opt/geolfond/.venv/bin/geolfond`) |
| конфиг | `/etc/geolfond/config.toml` |
| выгрузки | `/var/lib/geolfond` (`StateDirectory=geolfond`) |
| системный пользователь | `geolfond` без домашнего каталога и без входа |

Если пути другие — поправь `ExecStart` в `geolfond.service` и `User`/`Group`.

## Установка

```bash
# 1. Пользователь без входа в систему.
sudo useradd --system --no-create-home --shell /usr/sbin/nologin geolfond

# 2. Код и зависимости.
sudo git clone <repo-url> /opt/geolfond
cd /opt/geolfond
sudo uv sync --frozen --no-dev          # или: sudo python -m venv .venv && sudo .venv/bin/pip install .
sudo chown -R geolfond:geolfond /opt/geolfond

# 3. Конфиг: каталог выгрузок — внутри StateDirectory, маскировка включена.
sudo install -d -m 0755 /etc/geolfond
sudo cp config.example.toml /etc/geolfond/config.toml
sudo sed -i 's|^output_dir = .*|output_dir = "/var/lib/geolfond"|' /etc/geolfond/config.toml
sudo sed -i 's|^formats = .*|formats = ["xlsx", "csv"]|' /etc/geolfond/config.toml
sudo chown root:geolfond /etc/geolfond/config.toml
sudo chmod 0640 /etc/geolfond/config.toml

# 4. Юниты.
sudo cp deploy/geolfond.service deploy/geolfond.timer /etc/systemd/system/
sudo systemctl daemon-reload

# 5. Проверочный запуск и включение таймера.
sudo systemctl start geolfond.service
sudo journalctl -u geolfond.service -n 30 --no-pager
sudo systemctl enable --now geolfond.timer
```

`config.example.toml` уже содержит `impersonate = "chrome"` — маскировка под
браузер включена. Каталог `output_dir` создаётся при первом запуске, поэтому он
должен лежать внутри `/var/lib/geolfond`: только этот путь systemd оставляет
доступным на запись (`ProtectSystem=strict` + `StateDirectory`).

## Эксплуатация

```bash
# Когда следующий запуск и когда был последний.
systemctl list-timers geolfond.timer

# Ручной запуск вне расписания.
sudo systemctl start geolfond.service

# Полное обновление выгрузки для внешних отчётов: файл rgrf_asln_latest.xlsx
# с постоянным именем (на него настраивается источник в Power Query / BI).
sudo -u geolfond /opt/geolfond/.venv/bin/geolfond update \
    --config /etc/geolfond/config.toml

# Логи последнего запуска.
journalctl -u geolfond.service -n 100 --no-pager
journalctl -u geolfond.timer -n 20 --no-pager

# Проверить, что структура дашборда не изменилась (и guid-ы колонок на месте).
sudo -u geolfond /opt/geolfond/.venv/bin/geolfond guids \
    --config /etc/geolfond/config.toml --no-save --check
```

## Что стоит знать

* Таймер запускает `geolfond download`. Если внешним отчётам нужен файл с
  постоянным именем, замени в `ExecStart` команду `download` на `update` — тогда
  каждый запуск перезаписывает `rgrf_asln_latest.xlsx` в каталоге выгрузок.
* `Persistent=true` у таймера: если сервер был выключен в 04:20, выгрузка
  выполнится при следующей загрузке.
* Сервис не пишет в `/etc` и не требует root: `ProtectSystem=strict` оставляет
  доступной на запись только `/var/lib/geolfond`.
* Если нужен прокси — задай `proxy` в `config.toml`; SOCKS поддерживается curl
  без дополнительных пакетов.
* Если Роснедра начнут блокировать частые запросы, увеличь `RandomizedDelaySec`
  в таймере или измени `OnCalendar` на `weekly`.
* Маскировку под браузер можно отключить в конфиге (`impersonate = ""`), но
  по умолчанию включён профиль `chrome`.

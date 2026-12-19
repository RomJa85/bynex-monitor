import getpass
import hashlib
import json
import os
import secrets
import sqlite3
import csv
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from datetime import datetime, timezone
from contextlib import closing


from admin_settings import (
    DEFAULT_SETTINGS,
    SETTING_DEFINITIONS,
    SERVER_SETTING_DEFINITIONS,
    ARCHIVE_SETTING_DEFINITIONS,
    load_settings,
    save_settings,
    validate_settings,
    normalize_extension_origin,
)

def save_and_notify_settings(candidate, **kwargs):
    """Save settings and notify the local server to push the Bridge configuration."""
    saved = save_settings(candidate, **kwargs)
    payload = json.dumps({"revision": saved["revision"]}).encode("utf-8")
    request = Request(
        "http://127.0.0.1:8000/api/bridge-config-publish",
        data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=2) as response:
            response.read()
        print("Сервер уведомлён; Bridge получит конфигурацию по WebSocket.")
    except (HTTPError, URLError, OSError, TimeoutError):
        print("Сервер сейчас недоступен. Bridge получит конфигурацию при следующем подключении.")
    return saved

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SECRETS_FILE = os.path.join(BASE_DIR, "secrets.json")
ARBITRAGE_HISTORY_DB = os.path.join(BASE_DIR, "arbitrage_history.db")
ARBITRAGE_BACKUP_DIR = os.path.join(BASE_DIR, "arbitrage_history_backups")

SECTIONS = {
    "1": ("Сессия и DOM", [
        "mutation_debounce_ms", "session_activity_base_ms",
        "session_activity_random_ms", "dom_retry_ms", "dom_retry_limit",
    ]),
    "2": ("Обновление данных", [
        "connection_heartbeat_ms", "extended_balances_interval_ms",
        "orders_interval_ms",
    ]),
    "3": ("Перезагрузка и синхронизация", [
        "order_history_days", "order_history_page_size", "reload_interval_minutes",
    ]),
}


def test_bridge_channel():
    """Queue one safe diagnostics.ping command and wait briefly for its result."""
    base_url = "http://127.0.0.1:8000"
    payload = json.dumps({
        "command_type": "diagnostics.ping",
        "params": {},
        "ttl_seconds": 30,
    }).encode("utf-8")
    request = Request(
        base_url + "/api/bridge-commands",
        data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=5) as response:
            command = json.loads(response.read().decode("utf-8"))
        command_id = command["command_id"]
        print("\nКоманда диагностики поставлена в очередь: {}".format(command_id))
        print("Ожидание ответа Bridge (до 15 секунд)...")
        deadline = time.monotonic() + 15
        latest = command
        while time.monotonic() < deadline:
            status_request = Request(
                base_url + "/api/bridge-command-status?command_id=" + command_id,
                headers={"Accept": "application/json"},
            )
            with urlopen(status_request, timeout=5) as response:
                latest = json.loads(response.read().decode("utf-8"))
            if latest.get("status") in ("succeeded", "failed", "expired"):
                break
            time.sleep(0.5)

        print("Статус команды: {}".format(latest.get("status", "unknown")))
        if latest.get("result") is not None:
            print("Результат:")
            print(json.dumps(latest["result"], ensure_ascii=False, indent=2))
        if latest.get("error"):
            print("Ошибка: {}".format(latest["error"]))
        if latest.get("status") not in ("succeeded", "failed", "expired"):
            print("Команда пока не завершена. Повтори просмотр статуса позже.")
    except HTTPError as error:
        try:
            details = error.read().decode("utf-8")
        except Exception:
            details = str(error)
        print("HTTP ошибка при проверке Bridge: {}".format(details))
    except (URLError, OSError, ValueError, KeyError) as error:
        print("Не удалось проверить канал Bridge: {}".format(error))


def configure_secrets():
    print("\nПервоначальная настройка / изменение секретов")
    token = getpass.getpass("Telegram bot token (ввод скрыт): ").strip()
    if not token:
        print("Токен не введён. Настройка отменена.")
        return

    chat_id = input("Telegram chat_id: ").strip()
    if not chat_id:
        print("chat_id не введён. Настройка отменена.")
        return

    password = getpass.getpass("Пароль управления монитором: ")
    confirmation = getpass.getpass("Повтори пароль: ")
    if len(password) < 12:
        print("Пароль должен содержать не менее 12 символов.")
        return
    if password != confirmation:
        print("Пароли не совпадают.")
        return

    salt = secrets.token_bytes(16)
    password_hash = hashlib.scrypt(
        password.encode("utf-8"), salt=salt, n=2**14, r=8, p=1
    ).hex()
    data = {
        "telegram_token": token,
        "chat_id": chat_id,
        "password_salt": salt.hex(),
        "password_hash": password_hash,
    }
    temporary = SECRETS_FILE + ".tmp"
    with open(temporary, "w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, SECRETS_FILE)
    try:
        os.chmod(SECRETS_FILE, 0o600)
    except OSError:
        pass
    print("Секреты сохранены в secrets.json.")


def show_settings(settings):
    print("\nТекущие административные настройки Bridge")
    for key, definition in SETTING_DEFINITIONS.items():
        value = settings["bridge"][key]
        print("  {}. {}: {} {}".format(
            key, definition["title"], value, definition["unit"]
        ))
    print("\nНастройки сервера")
    print("  Origin Chrome Extension: {}".format(settings["server"]["extension_origin"]))
    for key, definition in SERVER_SETTING_DEFINITIONS.items():
        value = settings["server"][key]
        print("  {}: {} {} (применение: {})".format(
            definition["title"], value, definition["unit"], definition["apply"]
        ))
    print("\nНастройки архива арбитража")
    for key, definition in ARCHIVE_SETTING_DEFINITIONS.items():
        value = settings["arbitrage_archive"][key]
        print("  {}: {}".format(definition["title"], value))


def edit_section(section_key):
    title, keys = SECTIONS[section_key]
    try:
        settings, _ = load_settings()
    except ValueError as error:
        print(error)
        print("Сначала восстанови конфигурацию вручную или выбери возврат к значениям по умолчанию.")
        return

    original = json.loads(json.dumps(settings))
    print("\n{} — вводи номер параметра.".format(title))
    for index, key in enumerate(keys, 1):
        definition = SETTING_DEFINITIONS[key]
        value = settings["bridge"][key]
        print("{}. {}: {} {} (диапазон {}–{})".format(
            index, definition["title"], value, definition["unit"],
            definition["min"], definition["max"]
        ))
        print("   {}".format(definition["description"]))

    choice = input("Номер параметра (Enter — назад): ").strip()
    if not choice:
        return
    if not choice.isdigit() or not 1 <= int(choice) <= len(keys):
        print("Некорректный номер.")
        return

    key = keys[int(choice) - 1]
    definition = SETTING_DEFINITIONS[key]
    raw = input(
        "Новое значение для «{}» (Enter — без изменений): ".format(definition["title"])
    ).strip()
    if not raw:
        return
    try:
        settings["bridge"][key] = int(raw)
        settings = validate_settings(settings)
    except ValueError as error:
        print("Изменение отклонено: {}".format(error))
        return

    print("\nБудет изменено:")
    print("  {}: {} → {} {}".format(
        definition["title"], original["bridge"][key],
        settings["bridge"][key], definition["unit"]
    ))
    if input("Сохранить? [y/N]: ").strip().lower() != "y":
        print("Изменения отменены.")
        return
    try:
        saved = save_and_notify_settings(settings)
        print("Сохранено. Версия конфигурации: {}.".format(saved["revision"]))
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def reset_settings():
    try:
        current, _ = load_settings()
    except ValueError as error:
        print(error)
        current = DEFAULT_SETTINGS
    reset_values = json.loads(json.dumps(DEFAULT_SETTINGS))
    reset_values["arbitrage_archive"] = current.get(
        "arbitrage_archive", DEFAULT_SETTINGS["arbitrage_archive"]
    )
    reset_values["server"] = current.get("server", DEFAULT_SETTINGS["server"])
    print("\nБудут восстановлены значения Bridge по умолчанию.")
    print("Настройки сервера и архива арбитража останутся без изменений.")
    show_settings(reset_values)
    if input("Продолжить? [y/N]: ").strip().lower() != "y":
        print("Сброс отменён.")
        return
    try:
        saved = save_and_notify_settings(reset_values, allow_recovery=True)
        print("Настройки сброшены. Версия конфигурации: {}.".format(saved["revision"]))
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))



def edit_server_settings():
    try:
        settings, _ = load_settings()
    except ValueError as error:
        print(error)
        return
    original = json.loads(json.dumps(settings))
    keys = list(SERVER_SETTING_DEFINITIONS)
    print("\nНастройки сервера")
    for index, key in enumerate(keys, 1):
        definition = SERVER_SETTING_DEFINITIONS[key]
        print("{}. {}: {} {} (диапазон {}–{}; применение: {})".format(
            index, definition["title"], settings["server"][key], definition["unit"],
            definition["min"], definition["max"], definition["apply"]
        ))
    choice = input("Номер параметра (Enter — назад): ").strip()
    if not choice:
        return
    if not choice.isdigit() or not 1 <= int(choice) <= len(keys):
        print("Некорректный номер.")
        return
    key = keys[int(choice) - 1]
    definition = SERVER_SETTING_DEFINITIONS[key]
    raw = input("Новое значение: ").strip()
    if not raw:
        return
    try:
        settings["server"][key] = int(raw)
        settings = validate_settings(settings)
    except ValueError as error:
        print("Изменение отклонено: {}".format(error))
        return
    print("\nБудет изменено:")
    print("  {}: {} → {} {}".format(
        definition["title"], original["server"][key],
        settings["server"][key], definition["unit"]
    ))
    if input("Сохранить? [y/N]: ").strip().lower() != "y":
        print("Изменения отменены.")
        return
    try:
        saved = save_and_notify_settings(settings)
        print("Сохранено. Версия конфигурации: {}.".format(saved["revision"]))
        if definition["apply"] == "restart":
            print("Параметр будет применён после перезапуска сервера.")
        else:
            print("Параметр применяется к следующим запросам.")
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def reset_server_settings():
    try:
        settings, _ = load_settings()
    except ValueError as error:
        print(error)
        return
    candidate = json.loads(json.dumps(settings))
    current_extension_origin = settings["server"]["extension_origin"]
    candidate["server"] = json.loads(json.dumps(DEFAULT_SETTINGS["server"]))
    candidate["server"]["extension_origin"] = current_extension_origin
    print("\nБудут восстановлены настройки производительности и диагностики сервера.")
    for key, definition in SERVER_SETTING_DEFINITIONS.items():
        print("  {}: {} {}".format(definition["title"], candidate["server"][key], definition["unit"]))
    if input("Продолжить? [y/N]: ").strip().lower() != "y":
        print("Сброс отменён.")
        return
    try:
        saved = save_and_notify_settings(candidate)
        print("Настройки сервера сброшены. Версия конфигурации: {}.".format(saved["revision"]))
        print("Тайм-ауты применятся к следующим запросам; параметры параллельности и диагностики — после перезапуска сервера.")
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def edit_extension_origin():
    try:
        settings, _ = load_settings()
    except ValueError as error:
        print(error)
        return
    current = settings["server"]["extension_origin"]
    print("\nНастройка Origin Chrome Extension")
    print("Текущее значение: {}".format(current))
    print("Можно ввести ID расширения (32 символа a–p) или полный Origin.")
    raw = input("Новый Origin (Enter — без изменений): ").strip()
    if not raw:
        return
    try:
        normalized = normalize_extension_origin(raw)
        settings["server"]["extension_origin"] = normalized
        settings = validate_settings(settings)
    except ValueError as error:
        print("Изменение отклонено: {}".format(error))
        return
    print("\nБудет изменено:")
    print("  Origin Chrome Extension: {} → {}".format(current, normalized))
    if input("Сохранить? [y/N]: ").strip().lower() != "y":
        print("Изменения отменены.")
        return
    try:
        saved = save_and_notify_settings(settings)
        print("Сохранено. Версия конфигурации: {}.".format(saved["revision"]))
        print("Новый Origin будет применён после перезапуска сервера.")
        if os.environ.get("BYNEX_EXTENSION_ORIGIN"):
            print("Примечание: переменная BYNEX_EXTENSION_ORIGIN задана, но сохранённая настройка имеет приоритет.")
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def server_menu():
    while True:
        print("\nНастройки сервера\n1. Изменить параметр производительности или диагностики\n2. Просмотреть текущие настройки\n3. Сбросить настройки сервера по умолчанию\n4. Настроить Origin Chrome Extension\n0. Назад")
        choice = input("Выбери пункт: ").strip()
        if choice == "1":
            edit_server_settings()
        elif choice == "2":
            try:
                settings, _ = load_settings()
                print("  Origin Chrome Extension: {}".format(settings["server"]["extension_origin"]))
                for key, definition in SERVER_SETTING_DEFINITIONS.items():
                    print("  {}: {} {} (применение: {})".format(definition["title"], settings["server"][key], definition["unit"], definition["apply"]))
            except ValueError as error:
                print(error)
        elif choice == "3":
            reset_server_settings()
        elif choice == "4":
            edit_extension_origin()
        elif choice == "0":
            return
        else:
            print("Неизвестный пункт меню.")

def edit_archive_settings():
    try:
        settings, _ = load_settings()
    except ValueError as error:
        print(error)
        return
    original = json.loads(json.dumps(settings))
    keys = list(ARCHIVE_SETTING_DEFINITIONS)
    print("\nНастройки архива арбитража")
    for index, key in enumerate(keys, 1):
        definition = ARCHIVE_SETTING_DEFINITIONS[key]
        value = settings["arbitrage_archive"][key]
        if definition["type"] == "choice":
            hint = "допустимо: {}".format(", ".join(map(str, definition["choices"])))
        elif definition["type"] == "int":
            hint = "диапазон {}–{} {}".format(definition["min"], definition["max"], definition["unit"])
        else:
            hint = "введите y или n"
        print("{}. {}: {} ({})".format(index, definition["title"], value, hint))
    choice = input("Номер параметра (Enter — назад): ").strip()
    if not choice:
        return
    if not choice.isdigit() or not 1 <= int(choice) <= len(keys):
        print("Некорректный номер.")
        return
    key = keys[int(choice) - 1]
    definition = ARCHIVE_SETTING_DEFINITIONS[key]
    raw = input("Новое значение: ").strip()
    if not raw:
        return
    try:
        if definition["type"] == "bool":
            if raw.lower() not in ("y", "n", "да", "нет", "true", "false", "1", "0"):
                raise ValueError("Для логического параметра введи y или n.")
            value = raw.lower() in ("y", "да", "true", "1")
        else:
            value = int(raw)
        settings["arbitrage_archive"][key] = value
        settings = validate_settings(settings)
    except ValueError as error:
        print("Изменение отклонено: {}".format(error))
        return
    print("\nБудет изменено:")
    print("  {}: {} → {}".format(
        definition["title"], original["arbitrage_archive"][key],
        settings["arbitrage_archive"][key]
    ))
    if input("Сохранить? [y/N]: ").strip().lower() != "y":
        print("Изменения отменены.")
        return
    try:
        saved = save_and_notify_settings(settings)
        print("Сохранено. Версия конфигурации: {}.".format(saved["revision"]))
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def archive_connection():
    try:
        settings, _ = load_settings()
    except ValueError:
        settings = DEFAULT_SETTINGS
    timeout = settings["arbitrage_archive"]["sqlite_timeout_seconds"]
    return sqlite3.connect(ARBITRAGE_HISTORY_DB, timeout=timeout)


def show_archive_status(settings):
    print("\nСостояние архива арбитража")
    if not os.path.exists(ARBITRAGE_HISTORY_DB):
        print("База данных ещё не создана.")
        return
    size = sum(
        os.path.getsize(path) for path in (
            ARBITRAGE_HISTORY_DB,
            ARBITRAGE_HISTORY_DB + "-wal",
            ARBITRAGE_HISTORY_DB + "-shm",
        ) if os.path.exists(path)
    )
    try:
        with closing(archive_connection()) as connection:
            count = connection.execute("SELECT COUNT(*) FROM arbitrage_history").fetchone()[0]
            oldest, newest = connection.execute(
                "SELECT MIN(calculated_at), MAX(calculated_at) FROM arbitrage_history"
            ).fetchone()
        print("Записей: {}".format(count))
        print("Размер файла БД: {:.2f} МБ".format(size / (1024 * 1024)))
        print("Первая запись: {}".format(oldest or "—"))
        print("Последняя запись: {}".format(newest or "—"))
        limit = settings["arbitrage_archive"]["warning_size_mb"]
        if size >= limit * 1024 * 1024:
            print("ВНИМАНИЕ: размер БД достиг порога {} МБ.".format(limit))
        backups = [
            name for name in os.listdir(ARBITRAGE_BACKUP_DIR)
            if name.endswith(".db")
        ] if os.path.isdir(ARBITRAGE_BACKUP_DIR) else []
        print("Резервных копий: {}".format(len(backups)))
    except sqlite3.Error as error:
        print("Ошибка чтения архива: {}".format(error))


def create_archive_backup(settings):
    archive = settings["arbitrage_archive"]
    if not archive["backup_enabled"]:
        print("Создание резервных копий отключено в настройках.")
        return
    if not os.path.exists(ARBITRAGE_HISTORY_DB):
        print("Архив ещё не создан.")
        return
    os.makedirs(ARBITRAGE_BACKUP_DIR, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    destination = os.path.join(ARBITRAGE_BACKUP_DIR, "arbitrage_history_{}.db".format(stamp))
    try:
        with closing(sqlite3.connect(ARBITRAGE_HISTORY_DB, timeout=archive["sqlite_timeout_seconds"])) as source:
            with closing(sqlite3.connect(destination)) as backup:
                source.backup(backup)
        backups = sorted(
            [os.path.join(ARBITRAGE_BACKUP_DIR, name) for name in os.listdir(ARBITRAGE_BACKUP_DIR) if name.endswith(".db")],
            key=os.path.getmtime,
            reverse=True,
        )
        for old_path in backups[archive["backup_count"]:]:
            os.remove(old_path)
        print("Резервная копия создана: {}".format(destination))
    except (OSError, sqlite3.Error) as error:
        print("Не удалось создать резервную копию: {}".format(error))


def export_archive(export_format, settings):
    if not os.path.exists(ARBITRAGE_HISTORY_DB):
        print("Архив ещё не создан.")
        return
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = os.path.join(BASE_DIR, "arbitrage_history_export_{}.{}".format(stamp, export_format))
    try:
        with closing(archive_connection()) as connection:
            rows = connection.execute(
                "SELECT id, calculated_at, start_currency, start_amount, final_amount, "
                "profit, margin, min_margin, meets_threshold, total_fees_json, route_json "
                "FROM arbitrage_history ORDER BY calculated_at DESC, id DESC"
            ).fetchall()
        if export_format == "json":
            records = []
            for row in rows:
                item = dict(zip(
                    ["id", "calculated_at", "start_currency", "start_amount", "final_amount",
                     "profit", "margin", "min_margin", "meets_threshold", "total_fees_json", "route_json"],
                    row
                ))
                item["meets_threshold"] = bool(item["meets_threshold"])
                item["total_fees"] = json.loads(item.pop("total_fees_json") or "{}")
                item["route"] = json.loads(item.pop("route_json") or "{}")
                records.append(item)
            with open(path, "w", encoding="utf-8") as file:
                json.dump(records, file, ensure_ascii=False, indent=2)
        else:
            with open(path, "w", encoding="utf-8-sig", newline="") as file:
                writer = csv.writer(file)
                writer.writerow([
                    "id", "calculated_at", "start_currency", "start_amount", "final_amount",
                    "profit", "margin_percent", "min_margin_percent", "meets_threshold",
                    "total_fees", "route_details"
                ])
                for row in rows:
                    writer.writerow(list(row[:9]) + [
                        json.dumps(json.loads(row[9] or "{}"), ensure_ascii=False),
                        json.dumps(json.loads(row[10] or "{}"), ensure_ascii=False),
                    ])
        print("Экспортировано записей: {}. Файл: {}".format(len(rows), path))
    except (OSError, sqlite3.Error, ValueError) as error:
        print("Ошибка экспорта: {}".format(error))


def clear_archive():
    if not os.path.exists(ARBITRAGE_HISTORY_DB):
        print("Архив ещё не создан.")
        return
    print("ВНИМАНИЕ: будут удалены ВСЕ записи архива арбитража.")
    if input("Для подтверждения введи CLEAR: ").strip() != "CLEAR":
        print("Очистка отменена.")
        return
    if input("Подтверди окончательное удаление [y/N]: ").strip().lower() != "y":
        print("Очистка отменена.")
        return
    try:
        with closing(archive_connection()) as connection:
            connection.execute("DELETE FROM arbitrage_history")
            connection.commit()
            connection.execute("VACUUM")
        print("Архив очищен.")
    except sqlite3.Error as error:
        print("Не удалось очистить архив: {}".format(error))


def vacuum_archive():
    if not os.path.exists(ARBITRAGE_HISTORY_DB):
        print("Архив ещё не создан.")
        return
    if input("Выполнить VACUUM? Во время операции возможна блокировка БД. [y/N]: ").strip().lower() != "y":
        print("Операция отменена.")
        return
    try:
        connection = archive_connection()
        try:
            connection.execute("VACUUM")
        finally:
            connection.close()
        print("VACUUM завершён.")
    except sqlite3.Error as error:
        print("Не удалось выполнить VACUUM: {}".format(error))


def archive_menu():
    while True:
        try:
            settings, _ = load_settings()
        except ValueError as error:
            print(error)
            return
        print("""
Управление архивом арбитража
1. Состояние архива
2. Настройки архива
3. Создать резервную копию
4. Экспорт всего архива в CSV
5. Экспорт всего архива в JSON
6. Очистить архив
7. Выполнить VACUUM
0. Назад
""")
        choice = input("Выбери пункт: ").strip()
        if choice == "1":
            show_archive_status(settings)
        elif choice == "2":
            edit_archive_settings()
        elif choice == "3":
            create_archive_backup(settings)
        elif choice == "4":
            export_archive("csv", settings)
        elif choice == "5":
            export_archive("json", settings)
        elif choice == "6":
            clear_archive()
        elif choice == "7":
            vacuum_archive()
        elif choice == "0":
            return
        else:
            print("Неизвестный пункт меню.")



def help_menu():
    print("""
Справка:
- Изменяется только выбранный параметр; остальные значения сохраняются.
- Enter без значения отменяет изменение.
- Перед записью показывается изменение и запрашивается подтверждение.
- Диапазоны и взаимозависимости проверяются до сохранения.
- Bridge получает раздел bridge по защищённому WebSocket-каналу.
- Секреты хранятся отдельно в secrets.json и не передаются Bridge.
- Изменения интервалов применяются Bridge после push-обновления по WebSocket.
- Настройки сервера с пометкой «next» применяются к следующим запросам.
- Параметры диагностики, максимальная параллельность и Origin расширения применяются после перезапуска сервера.
- Сохранённый Origin Chrome Extension имеет приоритет над BYNEX_EXTENSION_ORIGIN.
- Для перезагрузки вкладки используется Chrome alarm; минимальная точность
  интервала ограничивается возможностями Chrome.
""")


def main():
    print("BYNEX Monitor — администрирование")
    while True:
        print("""
1. Настройки Bridge: сессия и DOM
2. Настройки Bridge: обновление данных
3. Настройки Bridge: перезагрузка и синхронизация
4. Просмотр текущих административных настроек
5. Вернуть настройки Bridge по умолчанию
6. Первоначальная настройка / изменение секретов
7. Справка
8. Настройки сервера
9. Управление архивом арбитража
10. Проверить канал Bridge (diagnostics.ping)
0. Выход
""")
        choice = input("Выбери пункт: ").strip()
        if choice in SECTIONS:
            edit_section(choice)
        elif choice == "4":
            try:
                settings, _ = load_settings()
                show_settings(settings)
            except ValueError as error:
                print(error)
        elif choice == "5":
            reset_settings()
        elif choice == "6":
            configure_secrets()
        elif choice == "7":
            help_menu()
        elif choice == "8":
            server_menu()
        elif choice == "9":
            archive_menu()
        elif choice == "10":
            test_bridge_channel()
        elif choice == "0":
            print("Выход.")
            return
        else:
            print("Неизвестный пункт меню.")


if __name__ == "__main__":
    main()

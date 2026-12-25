"""Administrative server settings shared by setup.py and server.py.

This file intentionally contains only non-secret operational settings.
Secrets remain in secrets.json and are never exposed through the Bridge API.
"""
import json
import os
import re
from copy import deepcopy

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SETTINGS_FILE = os.path.join(BASE_DIR, "server_settings.json")

DEFAULT_SETTINGS = {
    "schema_version": 1,
    "revision": 0,
    "bridge": {
        "mutation_debounce_ms": 250,
        "session_activity_base_ms": 45000,
        "session_activity_random_ms": 15000,
        "dom_retry_ms": 1000,
        "dom_retry_limit": 60,
        "connection_heartbeat_ms": 15000,
        "extended_balances_interval_ms": 60000,
        "orders_interval_ms": 12000,
        "order_history_days": 7,
        "order_history_page_size": 50,
        "reload_interval_minutes": 10,
    },
    "server": {
        "extension_origin": "chrome-extension://diggegcfchlaegeigkbhleklhhmgcmlh",
        "orderbook_max_concurrent": 3,
        "bynex_request_timeout_seconds": 15,
        "orderbook_semaphore_wait_seconds": 15,
        "telegram_timeout_seconds": 15,
        "diagnostics_rolling_samples": 300,
        "http_diagnostics_max_routes": 100,
        "diagnostic_events_max_count": 200,
        "diagnostic_journal_max_mb": 5,
        "diagnostic_journal_backup_count": 5,
        "arbitrage_no_transaction_timeout_seconds": 5,
        "arbitrage_transaction_poll_interval_ms": 500,
    },
    "arbitrage_archive": {
        "enabled": True,
        "sqlite_timeout_seconds": 30,
        "warning_size_mb": 500,
        "retention_days": 0,
        "auto_cleanup": False,
        "backup_enabled": True,
        "backup_count": 5,
    },
}

SETTING_DEFINITIONS = {
    "mutation_debounce_ms": {
        "title": "Задержка объединения DOM-событий",
        "description": "Пауза перед отправкой изменившегося баланса.",
        "min": 50, "max": 2000, "unit": "мс",
    },
    "session_activity_base_ms": {
        "title": "Базовый интервал активности сессии",
        "description": "Минимальная пауза между синтетическими событиями активности.",
        "min": 10000, "max": 300000, "unit": "мс",
    },
    "session_activity_random_ms": {
        "title": "Случайная добавка к активности сессии",
        "description": "Случайная добавка к базовому интервалу; итоговый интервал не превышает сумму двух значений.",
        "min": 0, "max": 60000, "unit": "мс",
    },
    "dom_retry_ms": {
        "title": "Интервал поиска элементов кошелька",
        "description": "Пауза между повторными попытками найти элементы баланса на странице BYNEX.",
        "min": 250, "max": 5000, "unit": "мс",
    },
    "dom_retry_limit": {
        "title": "Количество попыток поиска элементов",
        "description": "Максимальное количество повторных попыток поиска DOM-элементов.",
        "min": 5, "max": 180, "unit": "попыток",
    },
    "connection_heartbeat_ms": {
        "title": "Интервал heartbeat Bridge",
        "description": "Как часто Bridge сообщает серверу, что вкладка кошелька доступна.",
        "min": 5000, "max": 120000, "unit": "мс",
    },
    "extended_balances_interval_ms": {
        "title": "Интервал обновления остатков кошелька",
        "description": "Период получения и передачи расширенных остатков BYNEX.",
        "min": 15000, "max": 600000, "unit": "мс",
    },
    "orders_interval_ms": {
        "title": "Интервал проверки ордеров",
        "description": "Период получения списка открытых ордеров и передачи снимка серверу.",
        "min": 5000, "max": 120000, "unit": "мс",
    },
    "order_history_days": {
        "title": "Глубина истории ордеров",
        "description": "Количество последних дней истории BYNEX, загружаемых для проверки закрытия ордеров.",
        "min": 1, "max": 30, "unit": "дней",
    },
    "order_history_page_size": {
        "title": "Количество записей истории ордеров на страницу",
        "description": "Размер одной страницы при загрузке истории ордеров BYNEX.",
        "min": 10, "max": 100, "unit": "записей",
    },
    "reload_interval_minutes": {
        "title": "Интервал перезагрузки вкладки BYNEX",
        "description": "Периодическая перезагрузка вкладки кошелька для поддержания стабильной работы Bridge.",
        "min": 1, "max": 120, "unit": "мин",
    },
}

SERVER_SETTING_DEFINITIONS = {
    "orderbook_max_concurrent": {"title": "Максимум одновременных запросов к BYNEX", "min": 1, "max": 10, "unit": "соединений", "apply": "restart"},
    "bynex_request_timeout_seconds": {"title": "Тайм-аут запроса к BYNEX", "min": 5, "max": 60, "unit": "сек.", "apply": "next"},
    "orderbook_semaphore_wait_seconds": {"title": "Ожидание свободного соединения BYNEX", "min": 5, "max": 60, "unit": "сек.", "apply": "next"},
    "telegram_timeout_seconds": {"title": "Тайм-аут Telegram", "min": 5, "max": 60, "unit": "сек.", "apply": "next"},
    "diagnostics_rolling_samples": {"title": "Размер окна метрик", "min": 50, "max": 2000, "unit": "замеров на показатель", "apply": "restart"},
    "http_diagnostics_max_routes": {"title": "Максимум HTTP-маршрутов в диагностике", "min": 20, "max": 500, "unit": "маршрутов", "apply": "restart"},
    "diagnostic_events_max_count": {"title": "Максимум событий диагностики в памяти", "min": 50, "max": 2000, "unit": "событий", "apply": "restart"},
    "diagnostic_journal_max_mb": {"title": "Максимальный размер одного журнала диагностики", "min": 1, "max": 100, "unit": "МБ", "apply": "restart"},
    "diagnostic_journal_backup_count": {"title": "Количество архивов журнала диагностики", "min": 0, "max": 20, "unit": "файлов", "apply": "restart"},
    "arbitrage_no_transaction_timeout_seconds": {"title": "Тайм-аут отсутствия новых транзакций арбитража", "min": 1, "max": 60, "unit": "сек.", "apply": "next"},
    "arbitrage_transaction_poll_interval_ms": {"title": "Интервал ускоренной проверки транзакций арбитража", "min": 100, "max": 5000, "unit": "мс", "apply": "next"},
}

ARCHIVE_SETTING_DEFINITIONS = {
    "enabled": {"title": "Запись расчётов в архив", "type": "bool"},
    "sqlite_timeout_seconds": {"title": "Ожидание SQLite", "type": "int", "min": 5, "max": 120, "unit": "сек."},
    "warning_size_mb": {"title": "Порог предупреждения о размере БД", "type": "int", "min": 50, "max": 10000, "unit": "МБ"},
    "retention_days": {"title": "Срок хранения расчётов", "type": "int", "min": 0, "max": 36500, "unit": "дней (0 — бессрочно)"},
    "auto_cleanup": {"title": "Автоматическая очистка по сроку хранения", "type": "bool"},
    "backup_enabled": {"title": "Разрешить создание резервных копий", "type": "bool"},
    "backup_count": {"title": "Количество хранимых резервных копий", "type": "int", "min": 1, "max": 30, "unit": "копий"},
}


_EXTENSION_ID_RE = re.compile(r"^[a-p]{32}$")
_EXTENSION_ORIGIN_PREFIX = "chrome-extension://"


def normalize_extension_origin(value):
    """Validate and normalize a Chrome extension ID or exact origin."""
    if not isinstance(value, str):
        raise ValueError("Origin расширения должен быть строкой.")
    value = value.strip()
    extension_id = (
        value[len(_EXTENSION_ORIGIN_PREFIX):]
        if value.startswith(_EXTENSION_ORIGIN_PREFIX)
        else value
    )
    if not _EXTENSION_ID_RE.fullmatch(extension_id):
        raise ValueError(
            "Ожидается ID Chrome Extension из 32 символов a–p "
            "или полный Origin chrome-extension://<ID>."
        )
    return _EXTENSION_ORIGIN_PREFIX + extension_id


def resolve_extension_origin(settings, settings_file_exists, environment_value=None):
    """Persisted Setup value wins; environment is a first-run fallback only."""
    if settings_file_exists:
        return normalize_extension_origin(settings["server"]["extension_origin"])
    if environment_value:
        return normalize_extension_origin(environment_value)
    return normalize_extension_origin(DEFAULT_SETTINGS["server"]["extension_origin"])


def validate_settings(candidate):
    if not isinstance(candidate, dict):
        raise ValueError("Конфигурация должна быть объектом JSON.")
    allowed_top_level = {"schema_version", "revision", "bridge", "server", "arbitrage_archive"}
    unknown_top_level = set(candidate) - allowed_top_level
    if unknown_top_level:
        raise ValueError("Неизвестные разделы конфигурации: " + ", ".join(sorted(unknown_top_level)))
    schema_version = candidate.get("schema_version", 1)
    if type(schema_version) is not int or schema_version != DEFAULT_SETTINGS["schema_version"]:
        raise ValueError("Неподдерживаемая версия схемы административной конфигурации.")

    result = deepcopy(DEFAULT_SETTINGS)
    result["revision"] = candidate.get("revision", 0)
    if type(result["revision"]) is not int or result["revision"] < 0:
        raise ValueError("Некорректная версия конфигурации.")

    bridge = candidate.get("bridge", {})
    if not isinstance(bridge, dict):
        raise ValueError("Раздел bridge должен быть объектом.")
    # Accept and ignore the retired polling interval in existing settings files.
    unknown = set(bridge) - (set(SETTING_DEFINITIONS) | {"config_poll_interval_ms"})
    if unknown:
        raise ValueError("Неизвестные параметры Bridge: " + ", ".join(sorted(unknown)))

    for key, definition in SETTING_DEFINITIONS.items():
        value = bridge.get(key, result["bridge"][key])
        if type(value) is not int:
            raise ValueError("{} должен быть целым числом.".format(key))
        if not definition["min"] <= value <= definition["max"]:
            raise ValueError(
                "{} должен быть в диапазоне {}–{} {}.".format(
                    definition["title"], definition["min"],
                    definition["max"], definition["unit"]
                )
            )
        result["bridge"][key] = value

    if result["bridge"]["session_activity_base_ms"] + result["bridge"]["session_activity_random_ms"] > 360000:
        raise ValueError("Суммарный интервал активности сессии не должен превышать 360000 мс.")

    server = candidate.get("server", {})
    if not isinstance(server, dict):
        raise ValueError("Раздел server должен быть объектом.")
    allowed_server = set(SERVER_SETTING_DEFINITIONS) | {"extension_origin"}
    unknown_server = set(server) - allowed_server
    if unknown_server:
        raise ValueError("Неизвестные параметры сервера: " + ", ".join(sorted(unknown_server)))
    result["server"]["extension_origin"] = normalize_extension_origin(
        server.get("extension_origin", result["server"]["extension_origin"])
    )
    for key, definition in SERVER_SETTING_DEFINITIONS.items():
        value = server.get(key, result["server"][key])
        if type(value) is not int or not definition["min"] <= value <= definition["max"]:
            raise ValueError("{} должен быть целым числом в диапазоне {}–{} {}.".format(
                definition["title"], definition["min"], definition["max"], definition["unit"]
            ))
        result["server"][key] = value

    archive = candidate.get("arbitrage_archive", {})
    if not isinstance(archive, dict):
        raise ValueError("Раздел arbitrage_archive должен быть объектом.")
    unknown_archive = set(archive) - set(ARCHIVE_SETTING_DEFINITIONS)
    if unknown_archive:
        raise ValueError("Неизвестные параметры архива арбитража: " + ", ".join(sorted(unknown_archive)))
    for key, definition in ARCHIVE_SETTING_DEFINITIONS.items():
        value = archive.get(key, result["arbitrage_archive"][key])
        if definition["type"] == "bool":
            if type(value) is not bool:
                raise ValueError("{} должен быть логическим значением.".format(key))
        elif type(value) is not int:
            raise ValueError("{} должен быть целым числом.".format(key))
        elif definition["type"] == "choice":
            if value not in definition["choices"]:
                raise ValueError("{}: допустимые значения {}.".format(key, definition["choices"]))
        elif not definition["min"] <= value <= definition["max"]:
            raise ValueError("{} должен быть в диапазоне {}–{} {}.".format(
                definition["title"], definition["min"], definition["max"], definition["unit"]
            ))
        result["arbitrage_archive"][key] = value
    return result


def load_settings():
    if not os.path.exists(SETTINGS_FILE):
        return deepcopy(DEFAULT_SETTINGS), False
    try:
        with open(SETTINGS_FILE, "r", encoding="utf-8") as file:
            raw = json.load(file)
        return validate_settings(raw), True
    except (OSError, ValueError, TypeError, json.JSONDecodeError) as error:
        raise ValueError("Не удалось прочитать server_settings.json: {}".format(error)) from error


def save_settings(candidate, allow_recovery=False):
    validated = validate_settings(candidate)
    if os.path.exists(SETTINGS_FILE):
        try:
            current, _ = load_settings()
        except ValueError:
            if not allow_recovery:
                raise
            current = deepcopy(DEFAULT_SETTINGS)
    else:
        current = deepcopy(DEFAULT_SETTINGS)
    validated["revision"] = current["revision"] + 1
    temporary = SETTINGS_FILE + ".tmp"
    try:
        with open(temporary, "w", encoding="utf-8") as file:
            json.dump(validated, file, ensure_ascii=False, indent=2)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, SETTINGS_FILE)
        try:
            os.chmod(SETTINGS_FILE, 0o600)
        except OSError:
            pass
    finally:
        if os.path.exists(temporary):
            try:
                os.remove(temporary)
            except OSError:
                pass
    return validated

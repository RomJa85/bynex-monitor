import getpass
import hashlib
import json
import os
import secrets

from admin_settings import (
    DEFAULT_SETTINGS,
    SETTING_DEFINITIONS,
    load_settings,
    save_settings,
    validate_settings,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SECRETS_FILE = os.path.join(BASE_DIR, "secrets.json")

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
        "reload_interval_minutes", "config_poll_interval_ms",
    ]),
}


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
        saved = save_settings(settings)
        print("Сохранено. Версия конфигурации: {}.".format(saved["revision"]))
        print("Bridge получит изменения при следующей проверке конфигурации.")
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def reset_settings():
    try:
        current, _ = load_settings()
    except ValueError as error:
        print(error)
        current = DEFAULT_SETTINGS
    print("\nБудут восстановлены значения Bridge по умолчанию.")
    show_settings(DEFAULT_SETTINGS)
    if input("Продолжить? [y/N]: ").strip().lower() != "y":
        print("Сброс отменён.")
        return
    try:
        saved = save_settings(DEFAULT_SETTINGS, allow_recovery=True)
        print("Настройки сброшены. Версия конфигурации: {}.".format(saved["revision"]))
    except (OSError, ValueError) as error:
        print("Ошибка сохранения: {}".format(error))


def help_menu():
    print("""
Справка:
- Изменяется только выбранный параметр; остальные значения сохраняются.
- Enter без значения отменяет изменение.
- Перед записью показывается изменение и запрашивается подтверждение.
- Диапазоны и взаимозависимости проверяются до сохранения.
- Bridge получает только раздел bridge через локальный API сервера.
- Секреты хранятся отдельно в secrets.json и не передаются Bridge.
- Изменения интервалов применяются Bridge после получения новой конфигурации.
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
        elif choice == "0":
            print("Выход.")
            return
        else:
            print("Неизвестный пункт меню.")


if __name__ == "__main__":
    main()

"use strict";

const enabledInput = document.getElementById("enabled");
const apiUrlInput = document.getElementById("apiUrl");
const saveButton = document.getElementById("save");
const statusElement = document.getElementById("status");

async function loadSettings() {
    const settings = await chrome.storage.local.get({
        enabled: false,
        apiUrl: ""
    });
    enabledInput.checked = settings.enabled;
    apiUrlInput.value = settings.apiUrl;
}

function validateApiUrl(value) {
    if (!value) return true;
    let url;
    try {
        url = new URL(value);
    } catch {
        return false;
    }

    if (!["https:", "http:"].includes(url.protocol)) return false;
    if (!url.pathname.endsWith("/api/wallet-balance")) return false;
    if (url.protocol === "http:" &&
        !["localhost", "127.0.0.1"].includes(url.hostname)) return false;
    return true;
}

saveButton.addEventListener("click", async () => {
    const apiUrl = apiUrlInput.value.trim();
    if (!validateApiUrl(apiUrl)) {
        statusElement.textContent =
            "Проверь адрес: нужен HTTPS или localhost и путь /api/wallet-balance.";
        statusElement.style.color = "#f0b45c";
        return;
    }

    await chrome.storage.local.set({
        enabled: enabledInput.checked,
        apiUrl
    });

    statusElement.textContent = "Настройки сохранены.";
    statusElement.style.color = "#36d69a";
});

loadSettings();

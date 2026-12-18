#include "theme.h"

#include <QDir>
#include <QFile>
#include <QJsonDocument>
#include <QJsonObject>
#include <QStandardPaths>

ThemeManager::ThemeManager(QObject *parent)
    : QObject(parent) {
    applyDefaultTokyoNight();
    const QString themeDir = resolveOmarchyThemeDir();
    if (!themeDir.isEmpty()) {
        reloadFromDirectory(themeDir);
        m_watcher.addPath(themeDir);
        connect(&m_watcher, &QFileSystemWatcher::directoryChanged, this, [this](const QString &dir) {
            reloadFromDirectory(dir);
        });
    }
}

void ThemeManager::applyDefaultTokyoNight() {
    m_themeName = QStringLiteral("tokyo-night");
    m_background = QColor(QStringLiteral("#1a1b26"));
    m_elevated = QColor(QStringLiteral("#16161e"));
    m_surface = QColor(QStringLiteral("#24283b"));
    m_foreground = QColor(QStringLiteral("#c0caf5"));
    m_muted = QColor(QStringLiteral("#787c99"));
    m_border = QColor(QStringLiteral("#2f3549"));
    m_accent = QColor(QStringLiteral("#7aa2f7"));
    m_green = QColor(QStringLiteral("#9ece6a"));
    m_yellow = QColor(QStringLiteral("#e0af68"));
    m_red = QColor(QStringLiteral("#f7768e"));
    m_noAnimations = false;
}

QString ThemeManager::resolveOmarchyThemeDir() const {
    const QString home = QDir::homePath();
    const QStringList candidates = {
        home + QStringLiteral("/.local/state/omarchy/current/theme"),
        home + QStringLiteral("/.config/omarchy/current/theme")
    };
    for (const QString &path : candidates) {
        if (QDir(path).exists()) {
            return path;
        }
    }
    return {};
}

void ThemeManager::reloadFromDirectory(const QString &themeDir) {
    QFile file(QDir(themeDir).filePath(QStringLiteral("theme.json")));
    if (!file.open(QIODevice::ReadOnly)) {
        return;
    }

    const QJsonDocument doc = QJsonDocument::fromJson(file.readAll());
    if (!doc.isObject()) {
        return;
    }

    const QJsonObject obj = doc.object();
    auto readColor = [&obj](const QString &key, QColor &target) {
        const QString value = obj.value(key).toString();
        if (!value.isEmpty() && QColor::isValidColorName(value)) {
            target = QColor(value);
        }
    };

    const QString name = obj.value(QStringLiteral("name")).toString();
    if (!name.isEmpty()) {
        m_themeName = name;
    }
    readColor(QStringLiteral("background"), m_background);
    readColor(QStringLiteral("elevated"), m_elevated);
    readColor(QStringLiteral("surface"), m_surface);
    readColor(QStringLiteral("foreground"), m_foreground);
    readColor(QStringLiteral("muted"), m_muted);
    readColor(QStringLiteral("border"), m_border);
    readColor(QStringLiteral("accent"), m_accent);
    readColor(QStringLiteral("green"), m_green);
    readColor(QStringLiteral("yellow"), m_yellow);
    readColor(QStringLiteral("red"), m_red);

    if (obj.contains(QStringLiteral("no_animations"))) {
        m_noAnimations = obj.value(QStringLiteral("no_animations")).toBool(false);
    }

    emit themeChanged();
}

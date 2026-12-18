#include <QDir>
#include <QFile>
#include <QSignalSpy>
#include <QTemporaryDir>
#include <QtTest>

#include "theme.h"

class ThemeManagerTest : public QObject {
    Q_OBJECT

private slots:
    void defaultsToTokyoNight();
    void reloadsLiveThemeJson();
};

void ThemeManagerTest::defaultsToTokyoNight() {
    QTemporaryDir isolatedHome;
    QVERIFY(isolatedHome.isValid());
    const QByteArray prevHome = qgetenv("HOME");
    qputenv("HOME", isolatedHome.path().toUtf8());

    ThemeManager manager;
    if (prevHome.isNull()) {
        qunsetenv("HOME");
    } else {
        qputenv("HOME", prevHome);
    }

    QCOMPARE(manager.themeName(), QStringLiteral("tokyo-night"));
    QCOMPARE(manager.background(), QColor(QStringLiteral("#1a1b26")));
    QCOMPARE(manager.accent(), QColor(QStringLiteral("#7aa2f7")));
    QCOMPARE(manager.noAnimations(), false);
}

void ThemeManagerTest::reloadsLiveThemeJson() {
    QTemporaryDir dir;
    QVERIFY(dir.isValid());

    QFile themeFile(QDir(dir.path()).filePath(QStringLiteral("theme.json")));
    QVERIFY(themeFile.open(QIODevice::WriteOnly));
    themeFile.write(
        "{"
        "\"name\":\"catppuccin-latte\","
        "\"background\":\"#eff1f5\","
        "\"foreground\":\"#4c4f69\","
        "\"accent\":\"#1e66f5\","
        "\"no_animations\":true"
        "}"
    );
    themeFile.close();

    ThemeManager manager;
    QSignalSpy spy(&manager, &ThemeManager::themeChanged);
    manager.reloadFromDirectory(dir.path());

    QCOMPARE(spy.count(), 1);
    QCOMPARE(manager.themeName(), QStringLiteral("catppuccin-latte"));
    QCOMPARE(manager.background(), QColor(QStringLiteral("#eff1f5")));
    QCOMPARE(manager.foreground(), QColor(QStringLiteral("#4c4f69")));
    QCOMPARE(manager.accent(), QColor(QStringLiteral("#1e66f5")));
    QCOMPARE(manager.noAnimations(), true);
}

QTEST_MAIN(ThemeManagerTest)
#include "test_theme.moc"

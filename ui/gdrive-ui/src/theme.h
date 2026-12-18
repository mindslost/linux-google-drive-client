#pragma once

#include <QColor>
#include <QFileSystemWatcher>
#include <QObject>
#include <QString>
#include <QtQml/qqmlregistration.h>

class ThemeManager : public QObject {
    Q_OBJECT
    QML_ELEMENT
    QML_SINGLETON
    Q_PROPERTY(QString themeName READ themeName NOTIFY themeChanged)
    Q_PROPERTY(QColor background READ background NOTIFY themeChanged)
    Q_PROPERTY(QColor elevated READ elevated NOTIFY themeChanged)
    Q_PROPERTY(QColor surface READ surface NOTIFY themeChanged)
    Q_PROPERTY(QColor foreground READ foreground NOTIFY themeChanged)
    Q_PROPERTY(QColor muted READ muted NOTIFY themeChanged)
    Q_PROPERTY(QColor border READ border NOTIFY themeChanged)
    Q_PROPERTY(QColor accent READ accent NOTIFY themeChanged)
    Q_PROPERTY(QColor green READ green NOTIFY themeChanged)
    Q_PROPERTY(QColor yellow READ yellow NOTIFY themeChanged)
    Q_PROPERTY(QColor red READ red NOTIFY themeChanged)
    Q_PROPERTY(bool noAnimations READ noAnimations NOTIFY themeChanged)

public:
    explicit ThemeManager(QObject *parent = nullptr);

    QString themeName() const { return m_themeName; }
    QColor background() const { return m_background; }
    QColor elevated() const { return m_elevated; }
    QColor surface() const { return m_surface; }
    QColor foreground() const { return m_foreground; }
    QColor muted() const { return m_muted; }
    QColor border() const { return m_border; }
    QColor accent() const { return m_accent; }
    QColor green() const { return m_green; }
    QColor yellow() const { return m_yellow; }
    QColor red() const { return m_red; }
    bool noAnimations() const { return m_noAnimations; }

    Q_INVOKABLE void reloadFromDirectory(const QString &themeDir);

signals:
    void themeChanged();

private:
    void applyDefaultTokyoNight();
    QString resolveOmarchyThemeDir() const;

    QFileSystemWatcher m_watcher;
    QString m_themeName;
    QColor m_background;
    QColor m_elevated;
    QColor m_surface;
    QColor m_foreground;
    QColor m_muted;
    QColor m_border;
    QColor m_accent;
    QColor m_green;
    QColor m_yellow;
    QColor m_red;
    bool m_noAnimations = false;
};

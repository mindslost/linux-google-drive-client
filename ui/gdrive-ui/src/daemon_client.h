#pragma once

#include <QDBusArgument>
#include <QDBusInterface>
#include <QList>
#include <QMap>
#include <QMetaType>
#include <QObject>
#include <QString>
#include <QVariantList>
#include <QtQml/qqmlregistration.h>

struct SyncFilterRuleDto {
    QString remoteFolderId;
    QString ruleType;
    bool recursive = true;
};
Q_DECLARE_METATYPE(SyncFilterRuleDto)
Q_DECLARE_METATYPE(QList<SyncFilterRuleDto>)

struct AppSettingsDbusDto {
    bool limitUpload = false;
    quint64 uploadKbps = 0;
    bool limitDownload = false;
    quint64 downloadKbps = 0;
    QString proxyMode;
    bool autostart = true;
    bool promptUsb = true;
    bool differentialUploads = true;
    bool ignoreRawPhotos = false;
    bool folioThumbnails = true;
    QString oauthMode;
    QString byocClientId;
};
Q_DECLARE_METATYPE(AppSettingsDbusDto)

QDBusArgument &operator<<(QDBusArgument &arg, const SyncFilterRuleDto &rule);
const QDBusArgument &operator>>(const QDBusArgument &arg, SyncFilterRuleDto &rule);
QDBusArgument &operator<<(QDBusArgument &arg, const AppSettingsDbusDto &settings);
const QDBusArgument &operator>>(const QDBusArgument &arg, AppSettingsDbusDto &settings);

class DaemonClient : public QObject {
    Q_OBJECT
    QML_ELEMENT
    QML_SINGLETON
    Q_PROPERTY(bool connected READ connected NOTIFY stateChanged)
    Q_PROPERTY(bool globalPaused READ globalPaused NOTIFY stateChanged)
    Q_PROPERTY(int accountCount READ accountCount NOTIFY stateChanged)
    Q_PROPERTY(int conflictCount READ conflictCount NOTIFY stateChanged)
    Q_PROPERTY(QString statusText READ statusText NOTIFY stateChanged)
    Q_PROPERTY(QVariantList accounts READ accounts NOTIFY stateChanged)
    Q_PROPERTY(QVariantList activity READ activity NOTIFY stateChanged)
    Q_PROPERTY(QVariantList conflicts READ conflicts NOTIFY stateChanged)
    Q_PROPERTY(QVariantList searchResults READ searchResults NOTIFY searchChanged)
    Q_PROPERTY(QVariantList browserItems READ browserItems NOTIFY browserChanged)
    Q_PROPERTY(QString browserPath READ browserPath NOTIFY browserChanged)
    Q_PROPERTY(bool canGoUpBrowser READ canGoUpBrowser NOTIFY browserChanged)
    Q_PROPERTY(bool isSearching READ isSearching NOTIFY searchChanged)
    Q_PROPERTY(QVariantList folderTree READ folderTree NOTIFY syncChanged)
    Q_PROPERTY(QVariantList syncRoots READ syncRoots NOTIFY syncChanged)
    Q_PROPERTY(QVariantList usbPrompts READ usbPrompts NOTIFY backupChanged)
    Q_PROPERTY(QVariantList usbDevices READ usbDevices NOTIFY backupChanged)
    Q_PROPERTY(QVariantMap settings READ settings NOTIFY settingsChanged)
    Q_PROPERTY(QString currentFolderId READ currentFolderId NOTIFY syncChanged)
    Q_PROPERTY(bool canGoUpFolder READ canGoUpFolder NOTIFY syncChanged)
    Q_PROPERTY(QString activeAccountId READ activeAccountId WRITE setActiveAccountId NOTIFY stateChanged)
    Q_PROPERTY(QString lastError READ lastError NOTIFY stateChanged)

public:
    explicit DaemonClient(QObject *parent = nullptr);

    bool connected() const { return m_connected; }
    bool globalPaused() const { return m_globalPaused; }
    int accountCount() const { return m_accounts.size(); }
    int conflictCount() const { return m_conflicts.size(); }
    QString statusText() const { return m_statusText; }
    QVariantList accounts() const { return m_accounts; }
    QVariantList activity() const { return m_activity; }
    QVariantList conflicts() const { return m_conflicts; }
    QVariantList searchResults() const { return m_searchResults; }
    QVariantList browserItems() const { return m_browserItems; }
    QString browserPath() const { return m_browserStackLabels.isEmpty() ? QStringLiteral("My Drive") : m_browserStackLabels.join(QStringLiteral(" / ")); }
    bool canGoUpBrowser() const { return m_browserInodeStack.size() > 1; }
    bool isSearching() const { return m_isSearching; }
    QVariantList folderTree() const { return m_folderTree; }
    QVariantList syncRoots() const { return m_syncRoots; }
    QVariantList usbPrompts() const { return m_usbPrompts; }
    QVariantList usbDevices() const { return m_usbDevices; }
    QVariantMap settings() const { return m_settings; }
    QString currentFolderId() const { return m_currentFolderId; }
    bool canGoUpFolder() const { return !m_folderStack.isEmpty(); }
    QString activeAccountId() const;
    void setActiveAccountId(const QString &accountId);
    QString lastError() const { return m_lastError; }

    Q_INVOKABLE void refresh();
    Q_INVOKABLE void togglePause();
    Q_INVOKABLE void search(const QString &query, const QString &filter = QStringLiteral("all"));
    Q_INVOKABLE void clearSearch();
    Q_INVOKABLE void loadBrowserDir(qint64 inode, const QString &label = QString());
    Q_INVOKABLE void goUpBrowserDir();
    Q_INVOKABLE void openBrowserItem(const QVariantMap &item);
    Q_INVOKABLE void loadFolderTree(const QString &parentFileId = QStringLiteral("root"));
    Q_INVOKABLE void goUpFolder();
    Q_INVOKABLE void loadSyncRoots();
    Q_INVOKABLE void addHybridMapping(
        const QString &remoteFolderId,
        const QString &localDir,
        const QString &direction = QStringLiteral("bidirectional")
    );
    Q_INVOKABLE void addLocalBackupRoot(
        const QString &localDir,
        const QString &direction = QStringLiteral("upload_only")
    );
    Q_INVOKABLE void removeSyncRoot(qint64 rootId, bool keepLocalFiles = true);
    Q_INVOKABLE void setSelectiveSyncRule(
        qint64 rootId,
        const QString &remoteFolderId,
        const QString &ruleType
    );
    Q_INVOKABLE void loadBackupState();
    Q_INVOKABLE void respondUsbPrompt(const QString &deviceUuid, const QString &action);
    Q_INVOKABLE void loadSettings();
    Q_INVOKABLE void saveSettings(const QVariantMap &next);
    Q_INVOKABLE void openPathInFolio(const QString &relativePath, const QString &accountId = QString());
    Q_INVOKABLE void resolveConflict(
        const QString &accountId,
        qint64 conflictId,
        const QString &resolution
    );
    Q_INVOKABLE void setBandwidthLimits(quint64 uploadKbps, quint64 downloadKbps);
    Q_INVOKABLE void startLogin(const QString &customClientId = QString());
    Q_INVOKABLE static QString formatBytes(double bytes);

signals:
    void stateChanged();
    void searchChanged();
    void browserChanged();
    void syncChanged();
    void backupChanged();
    void settingsChanged();

private:
    bool ensureConnected();
    void clearOnDisconnect(const QString &errorMessage);
    void fetchCurrentFolderTree();

    QDBusInterface *m_daemon = nullptr;
    bool m_connected = false;
    bool m_globalPaused = false;
    QString m_statusText = QStringLiteral("Daemon offline");
    QString m_lastError;
    QString m_selectedAccountId;
    QVariantList m_accounts;
    QVariantList m_activity;
    QVariantList m_conflicts;
    QVariantList m_searchResults;
    bool m_isSearching = false;
    QVariantList m_browserItems;
    QList<qint64> m_browserInodeStack = {2};
    QStringList m_browserStackLabels = {QStringLiteral("My Drive")};
    QVariantList m_folderTree;
    QVariantList m_syncRoots;
    QVariantList m_usbPrompts;
    QVariantList m_usbDevices;
    QVariantMap m_settings;
    QMap<qint64, QMap<QString, SyncFilterRuleDto>> m_rulesByRoot;
    QString m_currentFolderId = QStringLiteral("root");
    QStringList m_folderStack;
};

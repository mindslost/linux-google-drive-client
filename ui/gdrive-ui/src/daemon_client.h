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

QDBusArgument &operator<<(QDBusArgument &arg, const SyncFilterRuleDto &rule);
const QDBusArgument &operator>>(const QDBusArgument &arg, SyncFilterRuleDto &rule);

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
    Q_PROPERTY(QVariantList folderTree READ folderTree NOTIFY syncChanged)
    Q_PROPERTY(QVariantList syncRoots READ syncRoots NOTIFY syncChanged)
    Q_PROPERTY(QString currentFolderId READ currentFolderId NOTIFY syncChanged)
    Q_PROPERTY(QString activeAccountId READ activeAccountId NOTIFY stateChanged)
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
    QVariantList folderTree() const { return m_folderTree; }
    QVariantList syncRoots() const { return m_syncRoots; }
    QString currentFolderId() const { return m_currentFolderId; }
    QString activeAccountId() const;
    QString lastError() const { return m_lastError; }

    Q_INVOKABLE void refresh();
    Q_INVOKABLE void togglePause();
    Q_INVOKABLE void search(const QString &query, const QString &filter = QStringLiteral("all"));
    Q_INVOKABLE void loadFolderTree(const QString &parentFileId = QStringLiteral("root"));
    Q_INVOKABLE void loadSyncRoots();
    Q_INVOKABLE void addHybridMapping(
        const QString &remoteFolderId,
        const QString &localDir,
        const QString &direction = QStringLiteral("bidirectional")
    );
    Q_INVOKABLE void removeSyncRoot(qint64 rootId, bool keepLocalFiles = true);
    Q_INVOKABLE void setSelectiveSyncRule(
        qint64 rootId,
        const QString &remoteFolderId,
        const QString &ruleType
    );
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
    void syncChanged();

private:
    bool ensureConnected();

    QDBusInterface *m_daemon = nullptr;
    bool m_connected = false;
    bool m_globalPaused = false;
    QString m_statusText = QStringLiteral("Daemon offline");
    QString m_lastError;
    QVariantList m_accounts;
    QVariantList m_activity;
    QVariantList m_conflicts;
    QVariantList m_searchResults;
    QVariantList m_folderTree;
    QVariantList m_syncRoots;
    QMap<qint64, QMap<QString, SyncFilterRuleDto>> m_rulesByRoot;
    QString m_currentFolderId = QStringLiteral("root");
};

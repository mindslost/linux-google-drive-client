#include "daemon_client.h"

#include <QDBusArgument>
#include <QDBusConnection>
#include <QDBusMetaType>
#include <QDBusPendingCall>
#include <QDBusPendingCallWatcher>
#include <QDBusPendingReply>
#include <QDBusReply>
#include <QVariantMap>

QDBusArgument &operator<<(QDBusArgument &arg, const SyncFilterRuleDto &rule) {
    arg.beginStructure();
    arg << rule.remoteFolderId << rule.ruleType << rule.recursive;
    arg.endStructure();
    return arg;
}

const QDBusArgument &operator>>(const QDBusArgument &arg, SyncFilterRuleDto &rule) {
    arg.beginStructure();
    arg >> rule.remoteFolderId >> rule.ruleType >> rule.recursive;
    arg.endStructure();
    return arg;
}

namespace {
constexpr const char *kService = "org.gdrive.Daemon";
constexpr const char *kPath = "/org/gdrive/Daemon";
constexpr const char *kInterface = "org.gdrive.Daemon1";

QVariantList unpackAccounts(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        QString accountId, email, displayName, mountPath, syncMode, status;
        quint64 quotaUsed = 0, quotaTotal = 0, cacheUsed = 0, cachePinned = 0, cacheMax = 0;
        bool paused = false;
        arg.beginStructure();
        arg >> accountId >> email >> displayName >> mountPath >> syncMode
            >> quotaUsed >> quotaTotal >> cacheUsed >> cachePinned >> cacheMax
            >> paused >> status;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("accountId"), accountId},
            {QStringLiteral("email"), email},
            {QStringLiteral("displayName"), displayName},
            {QStringLiteral("mountPath"), mountPath},
            {QStringLiteral("syncMode"), syncMode},
            {QStringLiteral("quotaUsedBytes"), quotaUsed},
            {QStringLiteral("quotaTotalBytes"), quotaTotal},
            {QStringLiteral("cacheUsedBytes"), cacheUsed},
            {QStringLiteral("paused"), paused},
            {QStringLiteral("status"), status},
        });
    }
    arg.endArray();
    return out;
}

QVariantList unpackConflicts(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        qint64 id = 0, inode = 0, localMtime = 0, remoteMtime = 0, detectedAt = 0;
        quint64 localSize = 0, remoteSize = 0;
        QString accountId, fileName, conflictType, localCopyPath, localMd5, remoteRevId, remoteMd5;
        arg.beginStructure();
        arg >> id >> accountId >> inode >> fileName >> conflictType >> localCopyPath
            >> localSize >> localMtime >> localMd5 >> remoteRevId >> remoteSize
            >> remoteMtime >> remoteMd5 >> detectedAt;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("id"), id},
            {QStringLiteral("accountId"), accountId},
            {QStringLiteral("fileName"), fileName},
            {QStringLiteral("conflictType"), conflictType},
            {QStringLiteral("localCopyPath"), localCopyPath},
            {QStringLiteral("localSizeBytes"), localSize},
            {QStringLiteral("remoteSizeBytes"), remoteSize},
        });
    }
    arg.endArray();
    return out;
}

QVariantList unpackActivity(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        qint64 id = 0, timestampSecs = 0;
        quint64 sizeBytes = 0;
        QString accountId, fileName, relativePath, action, mimeType, errorMessage;
        arg.beginStructure();
        arg >> id >> accountId >> fileName >> relativePath >> action >> mimeType
            >> sizeBytes >> timestampSecs >> errorMessage;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("id"), id},
            {QStringLiteral("fileName"), fileName},
            {QStringLiteral("relativePath"), relativePath},
            {QStringLiteral("action"), action},
            {QStringLiteral("sizeBytes"), sizeBytes},
            {QStringLiteral("errorMessage"), errorMessage},
        });
    }
    arg.endArray();
    return out;
}

QVariantList unpackSearchResults(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        qint64 inode = 0;
        quint64 sizeBytes = 0;
        bool isFolder = false, isGoogleDoc = false;
        QString accountId, fileId, rootSection, posixName, relativePath, mimeType,
                syncState, pinMode, webViewLink;
        arg.beginStructure();
        arg >> accountId >> inode >> fileId >> rootSection >> posixName >> relativePath
            >> mimeType >> isFolder >> isGoogleDoc >> sizeBytes >> syncState >> pinMode
            >> webViewLink;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("posixName"), posixName},
            {QStringLiteral("relativePath"), relativePath},
            {QStringLiteral("mimeType"), mimeType},
            {QStringLiteral("isFolder"), isFolder},
            {QStringLiteral("sizeBytes"), sizeBytes},
            {QStringLiteral("syncState"), syncState},
            {QStringLiteral("webViewLink"), webViewLink},
        });
    }
    arg.endArray();
    return out;
}
QVariantList unpackFolderTree(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        QString fileId, parentFileId, driveId, name, mirrorMode;
        quint64 sizeBytes = 0, itemCount = 0;
        bool hasChildren = false;
        arg.beginStructure();
        arg >> fileId >> parentFileId >> driveId >> name
            >> sizeBytes >> itemCount >> hasChildren >> mirrorMode;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("fileId"), fileId},
            {QStringLiteral("parentFileId"), parentFileId},
            {QStringLiteral("name"), name},
            {QStringLiteral("sizeBytes"), sizeBytes},
            {QStringLiteral("itemCount"), itemCount},
            {QStringLiteral("hasChildren"), hasChildren},
            {QStringLiteral("mirrorMode"), mirrorMode},
        });
    }
    arg.endArray();
    return out;
}

QVariantList unpackSyncRoots(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        qint64 id = 0;
        quint64 itemCount = 0;
        bool enabled = false;
        QString accountId, rootType, localDir, remoteFolderId, remoteLabel, direction, deviceUuid;
        arg.beginStructure();
        arg >> id >> accountId >> rootType >> localDir >> remoteFolderId
            >> remoteLabel >> direction >> deviceUuid >> enabled >> itemCount;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("id"), id},
            {QStringLiteral("accountId"), accountId},
            {QStringLiteral("rootType"), rootType},
            {QStringLiteral("localDir"), localDir},
            {QStringLiteral("remoteFolderId"), remoteFolderId},
            {QStringLiteral("remoteLabel"), remoteLabel},
            {QStringLiteral("direction"), direction},
            {QStringLiteral("enabled"), enabled},
        });
    }
    arg.endArray();
    return out;
}
} // namespace

QString DaemonClient::activeAccountId() const {
    if (m_accounts.isEmpty()) {
        return {};
    }
    return m_accounts.first().toMap().value(QStringLiteral("accountId")).toString();
}

DaemonClient::DaemonClient(QObject *parent)
    : QObject(parent) {
    qDBusRegisterMetaType<SyncFilterRuleDto>();
    qDBusRegisterMetaType<QList<SyncFilterRuleDto>>();
    refresh();
}

bool DaemonClient::ensureConnected() {
    if (m_daemon && m_daemon->isValid()) {
        return true;
    }
    delete m_daemon;
    m_daemon = new QDBusInterface(
        QString::fromLatin1(kService),
        QString::fromLatin1(kPath),
        QString::fromLatin1(kInterface),
        QDBusConnection::sessionBus(),
        this
    );
    return m_daemon->isValid();
}

void DaemonClient::refresh() {
    if (!ensureConnected()) {
        m_connected = false;
        m_accounts.clear();
        m_activity.clear();
        m_conflicts.clear();
        m_syncRoots.clear();
        m_folderTree.clear();
        m_rulesByRoot.clear();
        m_statusText = tr("Daemon offline");
        m_lastError = m_daemon ? m_daemon->lastError().message() : tr("Session D-Bus unavailable");
        emit stateChanged();
        emit syncChanged();
        return;
    }

    QDBusReply<bool> pausedReply = m_daemon->call(QStringLiteral("GetGlobalPaused"));
    if (!pausedReply.isValid()) {
        m_connected = false;
        m_accounts.clear();
        m_activity.clear();
        m_conflicts.clear();
        m_syncRoots.clear();
        m_folderTree.clear();
        m_rulesByRoot.clear();
        m_statusText = tr("Daemon offline");
        m_lastError = pausedReply.error().message();
        emit stateChanged();
        emit syncChanged();
        return;
    }

    m_connected = true;
    m_globalPaused = pausedReply.value();
    m_lastError.clear();

    const QDBusMessage accountsReply = m_daemon->call(QStringLiteral("ListAccounts"));
    if (accountsReply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = accountsReply.errorMessage();
    } else {
        m_accounts = unpackAccounts(accountsReply);
    }

    const QDBusMessage conflictsReply = m_daemon->call(QStringLiteral("GetUnresolvedConflicts"));
    if (conflictsReply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = conflictsReply.errorMessage();
    } else {
        m_conflicts = unpackConflicts(conflictsReply);
    }

    const QDBusMessage activityReply =
        m_daemon->call(QStringLiteral("GetRecentActivity"), static_cast<quint32>(25));
    if (activityReply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = activityReply.errorMessage();
    } else {
        m_activity = unpackActivity(activityReply);
    }

    m_statusText = m_globalPaused ? tr("Paused") : tr("Active");
    emit stateChanged();
    loadSyncRoots();
    loadFolderTree(m_currentFolderId);
}

void DaemonClient::loadFolderTree(const QString &parentFileId) {
    m_currentFolderId = parentFileId.isEmpty() ? QStringLiteral("root") : parentFileId;
    m_folderTree.clear();
    if (!ensureConnected()) {
        emit syncChanged();
        return;
    }
    const QDBusMessage reply = m_daemon->call(
        QStringLiteral("ListRemoteFolderTree"),
        activeAccountId(),
        m_currentFolderId
    );
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
    } else {
        m_folderTree = unpackFolderTree(reply);
    }
    emit syncChanged();
}

void DaemonClient::loadSyncRoots() {
    m_syncRoots.clear();
    if (!ensureConnected()) {
        emit syncChanged();
        return;
    }
    const QDBusMessage reply = m_daemon->call(
        QStringLiteral("ListSyncRoots"),
        activeAccountId()
    );
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
    } else {
        m_syncRoots = unpackSyncRoots(reply);
    }
    emit syncChanged();
}

void DaemonClient::addHybridMapping(
    const QString &remoteFolderId,
    const QString &localDir,
    const QString &direction
) {
    if (!ensureConnected() || activeAccountId().isEmpty()) {
        return;
    }
    QDBusReply<qint64> reply = m_daemon->call(
        QStringLiteral("AddHybridFolderMapping"),
        activeAccountId(),
        remoteFolderId,
        localDir,
        direction
    );
    if (!reply.isValid()) {
        m_lastError = reply.error().message();
        emit stateChanged();
        return;
    }
    loadSyncRoots();
}

void DaemonClient::removeSyncRoot(qint64 rootId, bool keepLocalFiles) {
    if (!ensureConnected() || activeAccountId().isEmpty()) {
        return;
    }
    QDBusReply<void> reply = m_daemon->call(
        QStringLiteral("RemoveSyncRoot"),
        activeAccountId(),
        rootId,
        keepLocalFiles
    );
    if (!reply.isValid()) {
        m_lastError = reply.error().message();
        emit stateChanged();
        return;
    }
    loadSyncRoots();
}

void DaemonClient::setSelectiveSyncRule(
    qint64 rootId,
    const QString &remoteFolderId,
    const QString &ruleType
) {
    if (!ensureConnected() || activeAccountId().isEmpty()) {
        return;
    }
    // Merge into the root's rule set so other folder rules are not wiped by full replace.
    // shortcut: daemon IPC lacks an upsert-single-rule method or rule getter; reload rules if edited outside this UI.
    m_rulesByRoot[rootId][remoteFolderId] = SyncFilterRuleDto{remoteFolderId, ruleType, true};
    const QList<SyncFilterRuleDto> rules = m_rulesByRoot[rootId].values();

    QDBusMessage call = QDBusMessage::createMethodCall(
        QString::fromLatin1(kService),
        QString::fromLatin1(kPath),
        QString::fromLatin1(kInterface),
        QStringLiteral("SetSelectiveSyncRules")
    );
    call << activeAccountId() << rootId << QVariant::fromValue(rules);
    const QDBusMessage reply = QDBusConnection::sessionBus().call(call);
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
        return;
    }
    loadFolderTree(m_currentFolderId);
}

void DaemonClient::togglePause() {
    if (!ensureConnected()) {
        return;
    }
    const bool next = !m_globalPaused;
    QDBusReply<void> reply = m_daemon->call(QStringLiteral("SetGlobalPaused"), next);
    if (reply.isValid()) {
        m_globalPaused = next;
        m_statusText = m_globalPaused ? tr("Paused") : tr("Active");
        m_lastError.clear();
    } else {
        m_lastError = reply.error().message();
    }
    emit stateChanged();
}

void DaemonClient::search(const QString &query, const QString &filter) {
    m_searchResults.clear();
    if (!ensureConnected() || query.trimmed().isEmpty()) {
        emit searchChanged();
        return;
    }
    QDBusMessage reply = m_daemon->call(
        QStringLiteral("SearchItems"),
        QString(),
        query,
        filter,
        static_cast<quint32>(50)
    );
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
    } else {
        m_searchResults = unpackSearchResults(reply);
    }
    emit searchChanged();
}

void DaemonClient::resolveConflict(
    const QString &accountId,
    qint64 conflictId,
    const QString &resolution
) {
    if (!ensureConnected()) {
        return;
    }
    QDBusReply<void> reply = m_daemon->call(
        QStringLiteral("ResolveConflict"),
        accountId,
        conflictId,
        resolution
    );
    if (!reply.isValid()) {
        m_lastError = reply.error().message();
        emit stateChanged();
        return;
    }
    refresh();
}

void DaemonClient::setBandwidthLimits(quint64 uploadKbps, quint64 downloadKbps) {
    if (!ensureConnected()) {
        return;
    }
    QDBusReply<void> reply =
        m_daemon->call(QStringLiteral("SetBandwidthLimits"), uploadKbps, downloadKbps);
    if (!reply.isValid()) {
        m_lastError = reply.error().message();
        emit stateChanged();
    }
}

void DaemonClient::startLogin(const QString &customClientId) {
    if (!ensureConnected()) {
        return;
    }
    // OAuth2 browser consent can take up to 180s; never block the Qt UI thread.
    QDBusMessage call = QDBusMessage::createMethodCall(
        QString::fromLatin1(kService),
        QString::fromLatin1(kPath),
        QString::fromLatin1(kInterface),
        QStringLiteral("StartOauthLogin")
    );
    call << customClientId;
    QDBusPendingCall pending = QDBusConnection::sessionBus().asyncCall(call, 185000);
    auto *watcher = new QDBusPendingCallWatcher(pending, this);
    connect(watcher, &QDBusPendingCallWatcher::finished, this, [this](QDBusPendingCallWatcher *w) {
        QDBusPendingReply<QString> reply = *w;
        w->deleteLater();
        if (reply.isError()) {
            m_lastError = reply.error().message();
            emit stateChanged();
            return;
        }
        refresh();
    });
}

QString DaemonClient::formatBytes(double bytes) {
    if (bytes < 0.0) {
        return QStringLiteral("0 B");
    }
    static const char *kUnits[] = {"B", "KiB", "MiB", "GiB", "TiB"};
    int unit = 0;
    double value = bytes;
    while (value >= 1024.0 && unit < 4) {
        value /= 1024.0;
        ++unit;
    }
    return unit == 0
        ? QStringLiteral("%1 B").arg(static_cast<qint64>(value))
        : QStringLiteral("%1 %2").arg(QString::number(value, 'f', 1), QLatin1String(kUnits[unit]));
}

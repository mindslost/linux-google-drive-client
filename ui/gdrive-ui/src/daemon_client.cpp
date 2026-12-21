#include "daemon_client.h"

#include <QDBusArgument>
#include <QDBusConnection>
#include <QDBusMetaType>
#include <QDBusPendingCall>
#include <QDBusPendingCallWatcher>
#include <QDBusPendingReply>
#include <QDBusReply>
#include <QDir>
#include <QProcess>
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

QDBusArgument &operator<<(QDBusArgument &arg, const AppSettingsDbusDto &s) {
    arg.beginStructure();
    arg << s.limitUpload << s.uploadKbps << s.limitDownload << s.downloadKbps
        << s.proxyMode << s.autostart << s.promptUsb << s.differentialUploads
        << s.ignoreRawPhotos << s.folioThumbnails << s.oauthMode << s.byocClientId;
    arg.endStructure();
    return arg;
}

const QDBusArgument &operator>>(const QDBusArgument &arg, AppSettingsDbusDto &s) {
    arg.beginStructure();
    arg >> s.limitUpload >> s.uploadKbps >> s.limitDownload >> s.downloadKbps
        >> s.proxyMode >> s.autostart >> s.promptUsb >> s.differentialUploads
        >> s.ignoreRawPhotos >> s.folioThumbnails >> s.oauthMode >> s.byocClientId;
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

QString sanitizeAccountObjectPath(const QString &accountId) {
    QString clean;
    clean.reserve(accountId.size());
    for (QChar ch : accountId) {
        if (ch.isLetterOrNumber() || ch == QLatin1Char('_')) {
            clean.append(ch);
        } else {
            clean.append(QLatin1Char('_'));
        }
    }
    if (clean.isEmpty()) {
        clean = QStringLiteral("default");
    }
    return QStringLiteral("/org/gdrive/Accounts/%1").arg(clean);
}

QVariantList unpackDirectoryItems(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        qint64 inode = 0, parentInode = 0, modifiedSecs = 0;
        quint64 sizeBytes = 0;
        bool isFolder = false, isGoogleDoc = false, isPinned = false;
        QString fileId, posixName, mimeType, syncState, pinMode, webViewLink;
        arg.beginStructure();
        arg >> inode >> parentInode >> fileId >> posixName >> mimeType
            >> isFolder >> isGoogleDoc >> sizeBytes >> modifiedSecs
            >> syncState >> pinMode >> isPinned >> webViewLink;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("inode"), inode},
            {QStringLiteral("parentInode"), parentInode},
            {QStringLiteral("fileId"), fileId},
            {QStringLiteral("posixName"), posixName},
            {QStringLiteral("mimeType"), mimeType},
            {QStringLiteral("isFolder"), isFolder},
            {QStringLiteral("isGoogleDoc"), isGoogleDoc},
            {QStringLiteral("sizeBytes"), sizeBytes},
            {QStringLiteral("modifiedSecs"), modifiedSecs},
            {QStringLiteral("syncState"), syncState},
            {QStringLiteral("pinMode"), pinMode},
            {QStringLiteral("isPinnedOffline"), isPinned},
            {QStringLiteral("webViewLink"), webViewLink},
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
            {QStringLiteral("accountId"), accountId},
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
QVariantList unpackUsbPrompts(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        QString deviceUuid, label, mountPath;
        quint64 totalBytes = 0;
        arg.beginStructure();
        arg >> deviceUuid >> label >> mountPath >> totalBytes;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("deviceUuid"), deviceUuid},
            {QStringLiteral("label"), label},
            {QStringLiteral("mountPath"), mountPath},
            {QStringLiteral("totalBytes"), totalBytes},
        });
    }
    arg.endArray();
    return out;
}

QVariantList unpackUsbDevices(const QDBusMessage &reply) {
    QVariantList out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    arg.beginArray();
    while (!arg.atEnd()) {
        QString deviceUuid, label, mountPath, state;
        bool enabled = false;
        arg.beginStructure();
        arg >> deviceUuid >> label >> mountPath >> state >> enabled;
        arg.endStructure();
        out.append(QVariantMap{
            {QStringLiteral("deviceUuid"), deviceUuid},
            {QStringLiteral("label"), label},
            {QStringLiteral("mountPath"), mountPath},
            {QStringLiteral("state"), state},
            {QStringLiteral("enabled"), enabled},
        });
    }
    arg.endArray();
    return out;
}

QVariantMap unpackSettings(const QDBusMessage &reply) {
    QVariantMap out;
    if (reply.type() != QDBusMessage::ReplyMessage || reply.arguments().isEmpty()) {
        return out;
    }
    const auto arg = reply.arguments().at(0).value<QDBusArgument>();
    bool limitUpload = false, limitDownload = false, autostart = true, promptUsb = true;
    bool differentialUploads = true, ignoreRawPhotos = false, folioThumbnails = true;
    quint64 uploadKbps = 0, downloadKbps = 0;
    QString proxyMode, oauthMode, byocClientId;
    arg.beginStructure();
    arg >> limitUpload >> uploadKbps >> limitDownload >> downloadKbps
        >> proxyMode >> autostart >> promptUsb >> differentialUploads
        >> ignoreRawPhotos >> folioThumbnails >> oauthMode >> byocClientId;
    arg.endStructure();
    out.insert(QStringLiteral("limitUpload"), limitUpload);
    out.insert(QStringLiteral("uploadKbps"), uploadKbps);
    out.insert(QStringLiteral("limitDownload"), limitDownload);
    out.insert(QStringLiteral("downloadKbps"), downloadKbps);
    out.insert(QStringLiteral("proxyMode"), proxyMode);
    out.insert(QStringLiteral("autostart"), autostart);
    out.insert(QStringLiteral("promptUsb"), promptUsb);
    out.insert(QStringLiteral("differentialUploads"), differentialUploads);
    out.insert(QStringLiteral("ignoreRawPhotos"), ignoreRawPhotos);
    out.insert(QStringLiteral("folioThumbnails"), folioThumbnails);
    out.insert(QStringLiteral("oauthMode"), oauthMode);
    out.insert(QStringLiteral("byocClientId"), byocClientId);
    return out;
}
} // namespace

QString DaemonClient::activeAccountId() const {
    if (!m_selectedAccountId.isEmpty()) {
        for (const QVariant &v : m_accounts) {
            if (v.toMap().value(QStringLiteral("accountId")).toString() == m_selectedAccountId) {
                return m_selectedAccountId;
            }
        }
    }
    if (m_accounts.isEmpty()) {
        return {};
    }
    return m_accounts.first().toMap().value(QStringLiteral("accountId")).toString();
}

void DaemonClient::setActiveAccountId(const QString &accountId) {
    if (m_selectedAccountId == accountId) {
        return;
    }
    m_selectedAccountId = accountId;
    m_folderStack.clear();
    m_currentFolderId = QStringLiteral("root");
    emit stateChanged();
    loadSyncRoots();
    loadFolderTree(m_currentFolderId);
}

DaemonClient::DaemonClient(QObject *parent)
    : QObject(parent) {
    qDBusRegisterMetaType<SyncFilterRuleDto>();
    qDBusRegisterMetaType<QList<SyncFilterRuleDto>>();
    qDBusRegisterMetaType<AppSettingsDbusDto>();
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

void DaemonClient::clearOnDisconnect(const QString &errorMessage) {
    m_connected = false;
    m_accounts.clear();
    m_activity.clear();
    m_conflicts.clear();
    m_searchResults.clear();
    m_isSearching = false;
    m_browserItems.clear();
    m_browserInodeStack = {2};
    m_browserStackLabels = {QStringLiteral("My Drive")};
    m_syncRoots.clear();
    m_folderTree.clear();
    m_usbPrompts.clear();
    m_usbDevices.clear();
    m_settings.clear();
    m_rulesByRoot.clear();
    m_folderStack.clear();
    m_currentFolderId = QStringLiteral("root");
    m_statusText = tr("Daemon offline");
    m_lastError = errorMessage;
    emit stateChanged();
    emit searchChanged();
    emit browserChanged();
    emit syncChanged();
    emit backupChanged();
    emit settingsChanged();
}

void DaemonClient::fetchCurrentFolderTree() {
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

void DaemonClient::refresh() {
    if (!ensureConnected()) {
        clearOnDisconnect(
            m_daemon ? m_daemon->lastError().message() : tr("Session D-Bus unavailable")
        );
        return;
    }

    QDBusReply<bool> pausedReply = m_daemon->call(QStringLiteral("GetGlobalPaused"));
    if (!pausedReply.isValid()) {
        clearOnDisconnect(pausedReply.error().message());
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
    loadBrowserDir(m_browserInodeStack.last());
    loadBackupState();
    loadSettings();
}

void DaemonClient::clearSearch() {
    m_isSearching = false;
    m_searchResults.clear();
    emit searchChanged();
}

void DaemonClient::loadBrowserDir(qint64 inode, const QString &label) {
    m_browserItems.clear();
    const QString accId = activeAccountId();
    if (!ensureConnected() || accId.isEmpty()) {
        emit browserChanged();
        return;
    }

    if (inode == 2) {
        m_browserInodeStack = {2};
        m_browserStackLabels = {QStringLiteral("My Drive")};
    } else if (m_browserInodeStack.isEmpty() || m_browserInodeStack.last() != inode) {
        m_browserInodeStack.append(inode);
        m_browserStackLabels.append(label.isEmpty() ? QString::number(inode) : label);
    }

    QDBusMessage call = QDBusMessage::createMethodCall(
        QString::fromLatin1(kService),
        sanitizeAccountObjectPath(accId),
        QStringLiteral("org.gdrive.Account1"),
        QStringLiteral("ListDirectory")
    );
    call << inode;
    const QDBusMessage reply = QDBusConnection::sessionBus().call(call);
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
    } else {
        m_browserItems = unpackDirectoryItems(reply);
    }
    emit browserChanged();
}

void DaemonClient::goUpBrowserDir() {
    if (m_browserInodeStack.size() <= 1) {
        loadBrowserDir(2);
        return;
    }
    m_browserInodeStack.removeLast();
    m_browserStackLabels.removeLast();
    loadBrowserDir(m_browserInodeStack.last());
}

void DaemonClient::openBrowserItem(const QVariantMap &item) {
    if (item.value(QStringLiteral("isFolder")).toBool()) {
        loadBrowserDir(
            item.value(QStringLiteral("inode")).toLongLong(),
            item.value(QStringLiteral("posixName")).toString()
        );
        return;
    }
    const QString webLink = item.value(QStringLiteral("webViewLink")).toString();
    const bool isGdoc = item.value(QStringLiteral("isGoogleDoc")).toBool();
    if (isGdoc && webLink.startsWith(QLatin1String("https://"))) {
        if (!QProcess::startDetached(QStringLiteral("xdg-open"), {webLink})) {
            m_lastError = tr("Could not open link in browser.");
            emit stateChanged();
        }
        return;
    }
    const QString name = item.value(QStringLiteral("posixName")).toString();
    const QString rel = m_browserStackLabels.join(QLatin1Char('/')) + QLatin1Char('/') + name;
    openPathInFolio(rel, activeAccountId());
}

void DaemonClient::loadFolderTree(const QString &parentFileId) {
    const QString target = parentFileId.isEmpty() ? QStringLiteral("root") : parentFileId;
    if (target == QStringLiteral("root")) {
        m_folderStack.clear();
    } else if (target != m_currentFolderId && !m_currentFolderId.isEmpty()) {
        m_folderStack.append(m_currentFolderId);
    }
    m_currentFolderId = target;
    fetchCurrentFolderTree();
}

void DaemonClient::goUpFolder() {
    if (m_folderStack.isEmpty()) {
        loadFolderTree(QStringLiteral("root"));
        return;
    }
    m_currentFolderId = m_folderStack.takeLast();
    fetchCurrentFolderTree();
}

void DaemonClient::addLocalBackupRoot(const QString &localDir, const QString &direction) {
    if (!ensureConnected() || activeAccountId().isEmpty()) {
        return;
    }
    QDBusReply<qint64> reply = m_daemon->call(
        QStringLiteral("AddLocalBackupRoot"),
        activeAccountId(),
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

void DaemonClient::loadBackupState() {
    m_usbPrompts.clear();
    m_usbDevices.clear();
    if (!ensureConnected()) {
        emit backupChanged();
        return;
    }
    const QDBusMessage promptsReply = m_daemon->call(QStringLiteral("ListUsbPrompts"));
    if (promptsReply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = promptsReply.errorMessage();
        emit stateChanged();
    } else {
        m_usbPrompts = unpackUsbPrompts(promptsReply);
    }
    const QDBusMessage devicesReply = m_daemon->call(QStringLiteral("ListUsbDevices"));
    if (devicesReply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = devicesReply.errorMessage();
        emit stateChanged();
    } else {
        m_usbDevices = unpackUsbDevices(devicesReply);
    }
    emit backupChanged();
}

void DaemonClient::respondUsbPrompt(const QString &deviceUuid, const QString &action) {
    if (!ensureConnected()) {
        return;
    }
    QDBusReply<void> reply =
        m_daemon->call(QStringLiteral("RespondUsbPrompt"), deviceUuid, action);
    if (!reply.isValid()) {
        m_lastError = reply.error().message();
        emit stateChanged();
        return;
    }
    loadBackupState();
    loadSyncRoots();
}

void DaemonClient::loadSettings() {
    if (!ensureConnected()) {
        return;
    }
    const QDBusMessage reply = m_daemon->call(QStringLiteral("GetSettings"));
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
        return;
    }
    m_settings = unpackSettings(reply);
    emit settingsChanged();
}

void DaemonClient::saveSettings(const QVariantMap &next) {
    if (!ensureConnected()) {
        return;
    }
    const AppSettingsDbusDto dto{
        next.value(QStringLiteral("limitUpload")).toBool(),
        next.value(QStringLiteral("uploadKbps")).toULongLong(),
        next.value(QStringLiteral("limitDownload")).toBool(),
        next.value(QStringLiteral("downloadKbps")).toULongLong(),
        next.value(QStringLiteral("proxyMode"), QStringLiteral("auto")).toString(),
        next.value(QStringLiteral("autostart"), true).toBool(),
        next.value(QStringLiteral("promptUsb"), true).toBool(),
        next.value(QStringLiteral("differentialUploads"), true).toBool(),
        next.value(QStringLiteral("ignoreRawPhotos"), false).toBool(),
        next.value(QStringLiteral("folioThumbnails"), true).toBool(),
        next.value(QStringLiteral("oauthMode"), QStringLiteral("byoc")).toString(),
        next.value(QStringLiteral("byocClientId")).toString(),
    };

    QDBusMessage call = QDBusMessage::createMethodCall(
        QString::fromLatin1(kService),
        QString::fromLatin1(kPath),
        QString::fromLatin1(kInterface),
        QStringLiteral("UpdateSettings")
    );
    call << QVariant::fromValue(dto);
    const QDBusMessage reply = QDBusConnection::sessionBus().call(call);
    if (reply.type() == QDBusMessage::ErrorMessage) {
        m_lastError = reply.errorMessage();
        emit stateChanged();
        return;
    }
    m_settings = next;
    emit settingsChanged();
}

void DaemonClient::openPathInFolio(const QString &relativePath, const QString &accountId) {
    const QString targetAccount = accountId.isEmpty() ? activeAccountId() : accountId;
    QString mountPath;
    for (const QVariant &v : m_accounts) {
        const QVariantMap map = v.toMap();
        if (map.value(QStringLiteral("accountId")).toString() == targetAccount) {
            mountPath = map.value(QStringLiteral("mountPath")).toString();
            break;
        }
    }
    if (mountPath.isEmpty()) {
        m_lastError = tr("Could not resolve local mount path for account.");
        emit stateChanged();
        return;
    }
    const QString target = relativePath.isEmpty() ? mountPath : QDir(mountPath).filePath(relativePath);
    if (!QProcess::startDetached(QStringLiteral("folio"), {target})) {
        m_lastError = tr("Could not launch folio for %1").arg(target);
        emit stateChanged();
    }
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
        m_isSearching = false;
        emit searchChanged();
        return;
    }
    m_isSearching = true;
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

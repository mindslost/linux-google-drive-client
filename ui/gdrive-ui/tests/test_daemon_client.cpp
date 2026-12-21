#include <QDBusMetaType>
#include <QtTest/QtTest>

#include "daemon_client.h"

class TestDaemonClient : public QObject {
    Q_OBJECT

private slots:
    void formatsBytesAcrossUnits() {
        QCOMPARE(DaemonClient::formatBytes(-1.0), QStringLiteral("0 B"));
        QCOMPARE(DaemonClient::formatBytes(0.0), QStringLiteral("0 B"));
        QCOMPARE(DaemonClient::formatBytes(512.0), QStringLiteral("512 B"));
        QCOMPARE(DaemonClient::formatBytes(1024.0), QStringLiteral("1.0 KiB"));
        QCOMPARE(DaemonClient::formatBytes(1024.0 * 1024.0 * 1.5), QStringLiteral("1.5 MiB"));
        QCOMPARE(DaemonClient::formatBytes(1024.0 * 1024.0 * 1024.0 * 2.0), QStringLiteral("2.0 GiB"));
    }

    void registersSyncFilterRuleDbusSignature() {
        qDBusRegisterMetaType<SyncFilterRuleDto>();
        qDBusRegisterMetaType<QList<SyncFilterRuleDto>>();
        qDBusRegisterMetaType<AppSettingsDbusDto>();
        QCOMPARE(
            QString::fromLatin1(QDBusMetaType::typeToSignature(QMetaType::fromType<QList<SyncFilterRuleDto>>())),
            QStringLiteral("a(ssb)")
        );
        QCOMPARE(
            QString::fromLatin1(QDBusMetaType::typeToSignature(QMetaType::fromType<AppSettingsDbusDto>())),
            QStringLiteral("(btbtsbbbbbss)")
        );
    }
};

QTEST_MAIN(TestDaemonClient)
#include "test_daemon_client.moc"

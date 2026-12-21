#include <QCommandLineOption>
#include <QCommandLineParser>
#include <QFont>
#include <QGuiApplication>
#include <QQmlApplicationEngine>
#include <QQuickStyle>
#include <QVariantMap>

namespace {
int viewNameToTab(const QString &name) {
    const QString lower = name.trimmed().toLower();
    if (lower == QLatin1String("drive")) return 1;
    if (lower == QLatin1String("sync")) return 2;
    if (lower == QLatin1String("backup")) return 3;
    if (lower == QLatin1String("conflicts")) return 4;
    if (lower == QLatin1String("settings")) return 5;
    return 0;
}
} // namespace

int main(int argc, char *argv[]) {
    QGuiApplication app(argc, argv);
    QQuickStyle::setStyle(QStringLiteral("Basic"));
    // Match Omarchy 4.6 / Folio default monospace typography.
    QFont defaultFont(QStringLiteral("JetBrainsMono Nerd Font"));
    defaultFont.setStyleHint(QFont::Monospace);
    defaultFont.setPixelSize(16);
    app.setFont(defaultFont);
    app.setOrganizationName(QStringLiteral("Omarchy"));
    app.setApplicationName(QStringLiteral("gdrive-ui"));
    app.setDesktopFileName(QStringLiteral("gdrive-ui"));

    QCommandLineParser parser;
    parser.addHelpOption();
    QCommandLineOption viewOpt(
        QStringLiteral("view"),
        QStringLiteral("Initial tab (home|drive|sync|backup|conflicts|settings)"),
        QStringLiteral("name")
    );
    QCommandLineOption mirrorOpt(
        QStringLiteral("mirror-path"),
        QStringLiteral("Pre-selected Drive path for hybrid folder mirroring"),
        QStringLiteral("path")
    );
    parser.addOption(viewOpt);
    parser.addOption(mirrorOpt);
    parser.process(app);

    QVariantMap initialProps;
    if (parser.isSet(viewOpt)) {
        initialProps.insert(QStringLiteral("currentTab"), viewNameToTab(parser.value(viewOpt)));
    }
    if (parser.isSet(mirrorOpt)) {
        initialProps.insert(QStringLiteral("initialMirrorPath"), parser.value(mirrorOpt));
    }

    QQmlApplicationEngine engine;
    if (!initialProps.isEmpty()) {
        engine.setInitialProperties(initialProps);
    }
    QObject::connect(
        &engine,
        &QQmlApplicationEngine::objectCreationFailed,
        &app,
        []() { QCoreApplication::exit(-1); },
        Qt::QueuedConnection
    );
    engine.loadFromModule(QStringLiteral("GDriveUI"), QStringLiteral("Main"));

    return app.exec();
}

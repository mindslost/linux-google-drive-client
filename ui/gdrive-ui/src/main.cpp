#include <QGuiApplication>
#include <QQmlApplicationEngine>

int main(int argc, char *argv[]) {
    QGuiApplication app(argc, argv);
    app.setOrganizationName(QStringLiteral("Omarchy"));
    app.setApplicationName(QStringLiteral("gdrive-ui"));
    app.setDesktopFileName(QStringLiteral("gdrive-ui"));

    QQmlApplicationEngine engine;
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

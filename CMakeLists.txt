cmake_minimum_required(VERSION 3.24)
project(gdrive-omarchy VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(BUILD_TESTING "Build automated Qt6 offscreen tests" ON)

include(GNUInstallDirs)
if(BUILD_TESTING)
    enable_testing()
endif()

add_subdirectory(ui/gdrive-ui)

# System integration payloads
install(FILES data/systemd/gdrive-daemon.service
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/systemd/user)
install(FILES data/dbus/org.gdrive.Daemon.service
    DESTINATION ${CMAKE_INSTALL_DATADIR}/dbus-1/services)
install(FILES data/mime/gdrive-stubs.xml
    DESTINATION ${CMAKE_INSTALL_DATADIR}/mime/packages)
install(FILES data/desktop/gdrive-open.desktop data/desktop/gdrive-ui.desktop
    DESTINATION ${CMAKE_INSTALL_DATADIR}/applications)
install(FILES data/sysctl/90-gdrive-inotify.conf
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/sysctl.d)
install(FILES data/hypr/gdrive-rules.lua
    DESTINATION ${CMAKE_INSTALL_DATADIR}/gdrive-omarchy/hypr)

# Folio v1 plugin payload
install(FILES
    plugins/folio-gdrive/manifest.json
    plugins/folio-gdrive/gdrive.svg
    DESTINATION ${CMAKE_INSTALL_DATADIR}/folio/plugins/gdrive)
install(FILES
    plugins/folio-gdrive/i18n/en.json
    DESTINATION ${CMAKE_INSTALL_DATADIR}/folio/plugins/gdrive/i18n)

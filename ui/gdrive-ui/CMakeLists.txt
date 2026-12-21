find_package(Qt6 6.8 REQUIRED COMPONENTS Core Gui Qml Quick QuickControls2 DBus Svg)

qt_standard_project_setup(REQUIRES 6.8)

qt_add_executable(gdrive-ui
    src/main.cpp
)

qt_add_qml_module(gdrive-ui
    URI GDriveUI
    VERSION 1.0
    SOURCES
        src/daemon_client.h
        src/daemon_client.cpp
        src/theme.h
        src/theme.cpp
    QML_FILES
        qml/Main.qml
)

target_include_directories(gdrive-ui PRIVATE src)

target_link_libraries(gdrive-ui PRIVATE
    Qt6::Core
    Qt6::Gui
    Qt6::Qml
    Qt6::Quick
    Qt6::QuickControls2
    Qt6::DBus
    Qt6::Svg
)

install(TARGETS gdrive-ui RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})

if(BUILD_TESTING)
    find_package(Qt6 6.8 REQUIRED COMPONENTS Test)
    add_executable(gdrive-ui-tests
        tests/test_theme.cpp
        src/theme.h
        src/theme.cpp
    )
    target_include_directories(gdrive-ui-tests PRIVATE src)
    target_link_libraries(gdrive-ui-tests PRIVATE Qt6::Core Qt6::Gui Qt6::Qml Qt6::Test)
    add_test(NAME gdrive-ui-theme COMMAND gdrive-ui-tests)
    set_tests_properties(gdrive-ui-theme PROPERTIES
        ENVIRONMENT "QT_QPA_PLATFORM=offscreen;QT_FORCE_STDERR_LOGGING=1"
    )

    add_executable(gdrive-ui-daemon-tests
        tests/test_daemon_client.cpp
        src/daemon_client.h
        src/daemon_client.cpp
    )
    target_include_directories(gdrive-ui-daemon-tests PRIVATE src)
    target_link_libraries(gdrive-ui-daemon-tests PRIVATE Qt6::Core Qt6::DBus Qt6::Qml Qt6::Test)
    add_test(NAME gdrive-ui-daemon-client COMMAND gdrive-ui-daemon-tests)
    set_tests_properties(gdrive-ui-daemon-client PROPERTIES
        ENVIRONMENT "QT_QPA_PLATFORM=offscreen;QT_FORCE_STDERR_LOGGING=1"
    )
endif()

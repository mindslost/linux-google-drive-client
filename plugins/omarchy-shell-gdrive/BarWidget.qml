import QtQuick
import QtQuick.Controls
import QtQuick.Layouts
import Quickshell
import Quickshell.Io

Item {
    id: root
    implicitWidth: row.implicitWidth + 12
    implicitHeight: 24

    property string syncState: "offline"
    property bool paused: false
    property bool sawStatus: false
    property string summaryLine: "Daemon offline"

    Process {
        id: statusProc
        command: ["gdrive-cli", "status"]
        running: false
        onStarted: {
            root.sawStatus = false
        }
        stdout: SplitParser {
            onRead: function(line) {
                if (line.indexOf("gdrive-daemon: ") === 0) {
                    root.sawStatus = true
                    root.summaryLine = line.replace("gdrive-daemon: ", "")
                    if (line.indexOf("paused") !== -1) {
                        root.syncState = "paused"
                        root.paused = true
                    } else if (line.indexOf("active") !== -1) {
                        root.syncState = "active"
                        root.paused = false
                    }
                }
            }
        }
        onExited: function(code) {
            if (code !== 0 || !root.sawStatus) {
                root.syncState = "offline"
                root.paused = false
                root.summaryLine = "Daemon offline"
            }
        }
    }

    Process {
        id: toggleProc
        running: false
        onExited: function() {
            statusProc.running = true
        }
    }

    Timer {
        interval: 10000
        running: true
        repeat: true
        triggeredOnStart: true
        onTriggered: statusProc.running = true
    }

    RowLayout {
        id: row
        anchors.centerIn: parent
        spacing: 5

        Text {
            text: root.syncState === "paused" ? "󰏤" : (root.syncState === "active" ? "󰅟" : "󰅢")
            font.pixelSize: 13
        }

        Text {
            text: root.syncState === "paused" ? "Paused" : (root.syncState === "active" ? "Drive" : "Off")
            font.pixelSize: 11
        }
    }

    Menu {
        id: menu
        MenuItem {
            text: root.summaryLine
            enabled: false
        }
        MenuSeparator {}
        MenuItem {
            text: "Open Google Drive"
            onTriggered: Quickshell.execDetached(["gdrive-ui"])
        }
        MenuItem {
            text: root.paused ? "Resume Sync" : "Pause Sync"
            enabled: root.syncState !== "offline" && !toggleProc.running
            onTriggered: {
                toggleProc.command = ["gdrive-cli", root.paused ? "resume" : "pause"]
                toggleProc.running = true
            }
        }
        MenuItem {
            text: "Refresh Status"
            onTriggered: statusProc.running = true
        }
    }

    MouseArea {
        anchors.fill: parent
        acceptedButtons: Qt.LeftButton | Qt.RightButton
        onClicked: function(mouse) {
            if (mouse.button === Qt.RightButton) {
                menu.popup()
            } else {
                Quickshell.execDetached(["gdrive-ui"])
            }
        }
    }
}

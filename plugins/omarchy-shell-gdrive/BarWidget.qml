import QtQuick
import QtQuick.Layouts
import Quickshell
import Quickshell.Io

Item {
    id: root
    implicitWidth: row.implicitWidth + 12
    implicitHeight: 24

    property string syncState: "offline"
    property bool paused: false

    Process {
        id: statusProc
        command: ["gdrive-cli", "status"]
        running: false
        stdout: SplitParser {
            onRead: function(line) {
                if (line.indexOf("gdrive-daemon: ") !== 0) {
                    return
                }
                if (line.indexOf("paused") !== -1) {
                    root.syncState = "paused"
                    root.paused = true
                } else if (line.indexOf("active") !== -1) {
                    root.syncState = "active"
                    root.paused = false
                }
            }
        }
        onExited: function(code) {
            if (code !== 0) {
                root.syncState = "offline"
                root.paused = false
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

    MouseArea {
        anchors.fill: parent
        acceptedButtons: Qt.LeftButton | Qt.RightButton
        onClicked: function(mouse) {
            if (mouse.button === Qt.RightButton) {
                if (!toggleProc.running) {
                    toggleProc.command = ["gdrive-cli", root.paused ? "resume" : "pause"]
                    toggleProc.running = true
                }
            } else {
                Quickshell.execDetached(["gdrive-ui"])
            }
        }
    }
}

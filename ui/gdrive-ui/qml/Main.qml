import QtQuick
import QtQuick.Controls
import QtQuick.Layouts
import GDriveUI

ApplicationWindow {
    id: root
    width: 875
    height: 600
    visible: true
    title: qsTr("Google Drive")
    color: ThemeManager.background

    Rectangle {
        anchors.fill: parent
        color: ThemeManager.background
        border.color: ThemeManager.accent
        border.width: 1

        ColumnLayout {
            anchors.centerIn: parent
            spacing: 8

            Text {
                text: qsTr("Google Drive for Omarchy 4.6")
                color: ThemeManager.foreground
                font.pixelSize: 18
                font.weight: Font.DemiBold
                Layout.alignment: Qt.AlignHCenter
            }

            Text {
                text: qsTr("Phase 0 companion shell • Theme: %1").arg(ThemeManager.themeName)
                color: ThemeManager.muted
                font.pixelSize: 12
                Layout.alignment: Qt.AlignHCenter
            }
        }
    }

    Shortcut {
        sequence: StandardKey.Cancel
        onActivated: root.close()
    }
}

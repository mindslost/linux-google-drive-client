pragma ComponentBehavior: Bound
import QtQuick
import QtQuick.Controls
import QtQuick.Layouts
import GDriveUI

ApplicationWindow {
    id: root
    width: 980
    height: 640
    minimumWidth: 720
    minimumHeight: 480
    visible: true
    title: qsTr("Google Drive")
    color: ThemeManager.background

    property int currentTab: 0
    property string initialMirrorPath: ""

    readonly property var navItems: [
        { section: qsTr("WORKSPACE"), label: qsTr("Home"), glyph: "⌂", index: 0 },
        { section: qsTr("WORKSPACE"), label: qsTr("Drive"), glyph: "▤", index: 1 },
        { section: qsTr("SYNC"), label: qsTr("Sync"), glyph: "⇄", index: 2 },
        { section: qsTr("SYNC"), label: qsTr("Backup"), glyph: "⛁", index: 3 },
        { section: qsTr("SYSTEM"), label: qsTr("Conflicts"), glyph: "⚠", index: 4 },
        { section: qsTr("SYSTEM"), label: qsTr("Settings"), glyph: "⚙", index: 5 }
    ]

    readonly property var tabTitles: [
        qsTr("Home"),
        qsTr("Drive"),
        qsTr("Sync"),
        qsTr("Backup"),
        qsTr("Conflicts"),
        qsTr("Settings")
    ]

    // Folio-style sharp flat button (primary = solid accent + dark ink; secondary = transparent text)
    component FolioButton: Button {
        id: btn
        property bool primary: false
        implicitHeight: 42
        leftPadding: 20
        rightPadding: 20
        font.family: "JetBrainsMono Nerd Font"
        font.pixelSize: 16
        font.weight: btn.primary ? Font.DemiBold : Font.Normal
        hoverEnabled: true

        background: Rectangle {
            radius: 0
            color: btn.primary
                ? (btn.down ? Qt.darker(ThemeManager.accent, 1.15)
                   : (btn.hovered ? Qt.lighter(ThemeManager.accent, 1.08) : ThemeManager.accent))
                : (btn.down ? ThemeManager.border
                   : (btn.hovered ? ThemeManager.surface : "transparent"))
            opacity: btn.enabled ? 1.0 : 0.45
        }

        contentItem: Text {
            text: btn.text
            font: btn.font
            color: btn.primary ? ThemeManager.elevated : ThemeManager.foreground
            horizontalAlignment: Text.AlignHCenter
            verticalAlignment: Text.AlignVCenter
            opacity: btn.enabled ? 1.0 : 0.55
        }
    }

    // Folio-style flat sharp dark input
    component FolioInput: TextField {
        id: inp
        implicitHeight: 40
        leftPadding: 12
        rightPadding: 12
        font.family: "JetBrainsMono Nerd Font"
        font.pixelSize: 16
        color: ThemeManager.foreground
        placeholderTextColor: ThemeManager.muted
        selectionColor: Qt.rgba(ThemeManager.accent.r, ThemeManager.accent.g, ThemeManager.accent.b, 0.35)
        selectedTextColor: ThemeManager.foreground

        background: Rectangle {
            radius: 0
            color: ThemeManager.surface
            border.width: 1
            border.color: inp.activeFocus ? ThemeManager.accent : ThemeManager.border
        }
    }

    ColumnLayout {
        anchors.fill: parent
        spacing: 0

        // Top Folio-style toolbar (40px, clean hairline bottom)
        Rectangle {
            Layout.fillWidth: true
            Layout.preferredHeight: 40
            color: ThemeManager.background

            RowLayout {
                anchors.fill: parent
                anchors.leftMargin: 16
                anchors.rightMargin: 12
                spacing: 10

                Text {
                    text: root.tabTitles[root.currentTab] + (root.currentTab === 2 ? "  /  " + DaemonClient.currentFolderId : "")
                    color: ThemeManager.muted
                    font.pixelSize: 16
                    elide: Text.ElideMiddle
                    Layout.fillWidth: true
                }

                // Subtle inline status indicator (no heavy pill border)
                RowLayout {
                    spacing: 6
                    Rectangle {
                        Layout.preferredWidth: 7
                        Layout.preferredHeight: 7
                        radius: 4
                        color: DaemonClient.connected
                            ? (DaemonClient.globalPaused ? ThemeManager.yellow : ThemeManager.green)
                            : ThemeManager.red
                    }
                    Text {
                        text: DaemonClient.statusText
                        color: ThemeManager.muted
                        font.pixelSize: 14
                    }
                }
            }

            Rectangle {
                anchors.left: parent.left
                anchors.right: parent.right
                anchors.bottom: parent.bottom
                height: 1
                color: ThemeManager.border
                opacity: 0.65
            }
        }

        // Body: seamless sidebar + hairline + main content
        RowLayout {
            Layout.fillWidth: true
            Layout.fillHeight: true
            spacing: 0

            // Folio-style sidebar
            Rectangle {
                Layout.preferredWidth: 215
                Layout.fillHeight: true
                color: Qt.darker(ThemeManager.background, 1.06)

                ColumnLayout {
                    anchors.fill: parent
                    anchors.leftMargin: 8
                    anchors.rightMargin: 8
                    anchors.topMargin: 10
                    anchors.bottomMargin: 10
                    spacing: 2

                    Repeater {
                        model: root.navItems
                        delegate: ColumnLayout {
                            id: navEntry
                            required property int index
                            required property var modelData
                            Layout.fillWidth: true
                            spacing: 2

                            readonly property bool showHeader: navEntry.index === 0
                                || root.navItems[navEntry.index - 1].section !== navEntry.modelData.section

                            Text {
                                visible: navEntry.showHeader
                                text: String(navEntry.modelData.section)
                                color: ThemeManager.muted
                                font.pixelSize: 12
                                font.weight: Font.Medium
                                font.letterSpacing: 1.0
                                Layout.leftMargin: 10
                                Layout.topMargin: navEntry.index === 0 ? 4 : 18
                                Layout.bottomMargin: 4
                            }

                            Rectangle {
                                Layout.fillWidth: true
                                Layout.preferredHeight: 36
                                radius: 0
                                color: root.currentTab === Number(navEntry.modelData.index)
                                    ? Qt.rgba(ThemeManager.accent.r, ThemeManager.accent.g, ThemeManager.accent.b, 0.14)
                                    : (rowMouse.containsMouse ? ThemeManager.surface : "transparent")

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 10
                                    spacing: 12

                                    Text {
                                        text: String(navEntry.modelData.glyph)
                                        color: root.currentTab === Number(navEntry.modelData.index)
                                            ? ThemeManager.accent
                                            : ThemeManager.muted
                                        font.pixelSize: 16
                                        Layout.preferredWidth: 18
                                        horizontalAlignment: Text.AlignHCenter
                                    }

                                    Text {
                                        text: String(navEntry.modelData.label)
                                        color: root.currentTab === Number(navEntry.modelData.index)
                                            ? ThemeManager.foreground
                                            : Qt.darker(ThemeManager.foreground, 1.15)
                                        font.pixelSize: 16
                                        font.weight: root.currentTab === Number(navEntry.modelData.index)
                                            ? Font.Medium
                                            : Font.Normal
                                        Layout.fillWidth: true
                                    }

                                    Text {
                                        visible: Number(navEntry.modelData.index) === 4 && DaemonClient.conflictCount > 0
                                        text: String(DaemonClient.conflictCount)
                                        color: ThemeManager.yellow
                                        font.pixelSize: 16
                                        font.weight: Font.DemiBold
                                    }
                                }

                                MouseArea {
                                    id: rowMouse
                                    anchors.fill: parent
                                    hoverEnabled: true
                                    onClicked: root.currentTab = Number(navEntry.modelData.index)
                                }
                            }
                        }
                    }

                    Item { Layout.fillHeight: true }
                }
            }

            Rectangle {
                Layout.preferredWidth: 1
                Layout.fillHeight: true
                color: ThemeManager.border
                opacity: 0.65
            }

            // Main content area
            ColumnLayout {
                Layout.fillWidth: true
                Layout.fillHeight: true
                spacing: 0

                // Shared error banner (only visible on error)
                Rectangle {
                    Layout.fillWidth: true
                    Layout.preferredHeight: visible ? errorText.implicitHeight + 14 : 0
                    visible: DaemonClient.lastError.length > 0
                    color: Qt.rgba(ThemeManager.red.r, ThemeManager.red.g, ThemeManager.red.b, 0.12)

                    Text {
                        id: errorText
                        anchors.fill: parent
                        anchors.leftMargin: 16
                        anchors.rightMargin: 16
                        anchors.topMargin: 7
                        anchors.bottomMargin: 7
                        text: DaemonClient.lastError
                        color: ThemeManager.red
                        font.pixelSize: 16
                        wrapMode: Text.WordWrap
                    }

                    Rectangle {
                        anchors.left: parent.left
                        anchors.right: parent.right
                        anchors.bottom: parent.bottom
                        height: 1
                        color: ThemeManager.red
                        opacity: 0.35
                    }
                }

                StackLayout {
                    Layout.fillWidth: true
                    Layout.fillHeight: true
                    currentIndex: root.currentTab

                    // 1. Home (clean flat row list like Folio's directory view)
                    ColumnLayout {
                        spacing: 0

                        // Account summary rows
                        Repeater {
                            model: DaemonClient.accounts
                            delegate: Rectangle {
                                id: accRow
                                required property var modelData
                                Layout.fillWidth: true
                                Layout.leftMargin: 8
                                Layout.rightMargin: 8
                                Layout.topMargin: 6
                                Layout.preferredHeight: 40
                                radius: 0
                                color: Qt.rgba(ThemeManager.accent.r, ThemeManager.accent.g, ThemeManager.accent.b, 0.12)

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 12
                                    anchors.rightMargin: 14
                                    spacing: 10

                                    Text {
                                        text: "●"
                                        color: Boolean(accRow.modelData.paused) ? ThemeManager.yellow : ThemeManager.green
                                        font.pixelSize: 10
                                    }
                                    Text {
                                        text: String(accRow.modelData.email || "")
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        font.weight: Font.Medium
                                        Layout.fillWidth: true
                                        elide: Text.ElideRight
                                    }
                                    Text {
                                        text: DaemonClient.formatBytes(Number(accRow.modelData.quotaUsedBytes || 0))
                                            + " / "
                                            + DaemonClient.formatBytes(Number(accRow.modelData.quotaTotalBytes || 0))
                                        color: ThemeManager.muted
                                        font.pixelSize: 14
                                    }
                                    Text {
                                        text: String(accRow.modelData.syncMode || "stream")
                                        color: ThemeManager.muted
                                        font.pixelSize: 14
                                    }
                                }
                            }
                        }

                        Text {
                            visible: !DaemonClient.connected
                            Layout.leftMargin: 18
                            Layout.topMargin: 16
                            text: qsTr("gdrive-daemon is not running. Start it with: gdrive-daemon")
                            color: ThemeManager.muted
                            font.pixelSize: 16
                        }

                        Text {
                            Layout.leftMargin: 18
                            Layout.topMargin: 16
                            Layout.bottomMargin: 6
                            text: qsTr("RECENT ACTIVITY")
                            color: ThemeManager.muted
                            font.pixelSize: 12
                            font.weight: Font.Medium
                            font.letterSpacing: 1.0
                        }

                        ListView {
                            Layout.fillWidth: true
                            Layout.fillHeight: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            clip: true
                            model: DaemonClient.activity
                            delegate: Rectangle {
                                id: actRow
                                required property var modelData
                                width: ListView.view.width
                                height: 28
                                radius: 4
                                color: actMouse.containsMouse ? ThemeManager.surface : "transparent"

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 12
                                    spacing: 12

                                    Text {
                                        text: String(actRow.modelData.fileName || "")
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        elide: Text.ElideRight
                                        Layout.fillWidth: true
                                    }
                                    Text {
                                        text: String(actRow.modelData.action || "")
                                        color: ThemeManager.muted
                                        font.pixelSize: 16
                                    }
                                    Text {
                                        text: DaemonClient.formatBytes(Number(actRow.modelData.sizeBytes || 0))
                                        color: ThemeManager.muted
                                        font.pixelSize: 16
                                        Layout.preferredWidth: 72
                                        horizontalAlignment: Text.AlignRight
                                    }
                                }

                                MouseArea {
                                    id: actMouse
                                    anchors.fill: parent
                                    hoverEnabled: true
                                }
                            }
                        }
                    }

                    // 2. Drive Browser + Search (regular file browser with single-click select, double-click open)
                    ColumnLayout {
                        spacing: 6

                        RowLayout {
                            Layout.fillWidth: true
                            Layout.leftMargin: 12
                            Layout.rightMargin: 12
                            Layout.topMargin: 10
                            spacing: 8

                            FolioButton {
                                text: qsTr("Up")
                                enabled: DaemonClient.connected && DaemonClient.canGoUpBrowser && !DaemonClient.isSearching
                                onClicked: DaemonClient.goUpBrowserDir()
                            }

                            FolioButton {
                                text: qsTr("My Drive")
                                enabled: DaemonClient.connected
                                onClicked: {
                                    searchField.text = ""
                                    DaemonClient.clearSearch()
                                    DaemonClient.loadBrowserDir(2)
                                }
                            }

                            Text {
                                Layout.fillWidth: true
                                text: DaemonClient.isSearching ? qsTr("Search results") : DaemonClient.browserPath
                                color: ThemeManager.muted
                                font.pixelSize: 16
                                elide: Text.ElideMiddle
                            }

                            FolioInput {
                                id: searchField
                                Layout.preferredWidth: 260
                                placeholderText: qsTr("Search… (/)")
                                onAccepted: DaemonClient.search(text)
                                onTextChanged: {
                                    if (text.trim().length === 0 && DaemonClient.isSearching) {
                                        DaemonClient.clearSearch()
                                    }
                                }
                            }

                            FolioButton {
                                text: DaemonClient.isSearching ? qsTr("Clear") : qsTr("Search")
                                enabled: DaemonClient.connected
                                onClicked: {
                                    if (DaemonClient.isSearching) {
                                        searchField.text = ""
                                        DaemonClient.clearSearch()
                                    } else {
                                        DaemonClient.search(searchField.text)
                                    }
                                }
                            }
                        }

                        ListView {
                            id: browserList
                            Layout.fillWidth: true
                            Layout.fillHeight: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            clip: true
                            focus: root.currentTab === 1
                            currentIndex: 0
                            model: DaemonClient.isSearching ? DaemonClient.searchResults : DaemonClient.browserItems

                            Keys.onReturnPressed: {
                                if (browserList.currentIndex >= 0 && browserList.currentIndex < browserList.count) {
                                    const item = DaemonClient.isSearching
                                        ? DaemonClient.searchResults[browserList.currentIndex]
                                        : DaemonClient.browserItems[browserList.currentIndex]
                                    if (DaemonClient.isSearching) {
                                        DaemonClient.openPathInFolio(String(item.relativePath || ""), String(item.accountId || ""))
                                    } else {
                                        DaemonClient.openBrowserItem(item)
                                    }
                                }
                            }
                            Keys.onPressed: function(event) {
                                if (event.key === Qt.Key_Backspace && !DaemonClient.isSearching && DaemonClient.canGoUpBrowser) {
                                    DaemonClient.goUpBrowserDir()
                                    event.accepted = true
                                }
                            }

                            delegate: Rectangle {
                                id: browserRow
                                required property int index
                                required property var modelData
                                width: ListView.view.width
                                height: 34
                                radius: 0
                                color: browserList.currentIndex === browserRow.index
                                    ? Qt.rgba(ThemeManager.accent.r, ThemeManager.accent.g, ThemeManager.accent.b, 0.16)
                                    : (browserMouse.containsMouse ? ThemeManager.surface : "transparent")

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 12
                                    anchors.rightMargin: 10
                                    spacing: 12

                                    Text {
                                        text: Boolean(browserRow.modelData.isFolder) ? "▸ 󰉋" : "  󰈔"
                                        color: Boolean(browserRow.modelData.isFolder) ? ThemeManager.accent : ThemeManager.muted
                                        font.pixelSize: 16
                                    }
                                    Text {
                                        text: String(browserRow.modelData.posixName || "")
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        elide: Text.ElideRight
                                        Layout.fillWidth: true
                                    }
                                    Text {
                                        visible: DaemonClient.isSearching
                                        text: String(browserRow.modelData.relativePath || "")
                                        color: ThemeManager.muted
                                        font.pixelSize: 14
                                        elide: Text.ElideMiddle
                                        Layout.maximumWidth: 260
                                    }
                                    Text {
                                        text: Boolean(browserRow.modelData.isFolder)
                                            ? qsTr("Folder")
                                            : DaemonClient.formatBytes(Number(browserRow.modelData.sizeBytes || 0))
                                        color: ThemeManager.muted
                                        font.pixelSize: 14
                                        Layout.preferredWidth: 100
                                        horizontalAlignment: Text.AlignRight
                                    }
                                    FolioButton {
                                        text: qsTr("Folio")
                                        implicitHeight: 28
                                        onClicked: {
                                            if (DaemonClient.isSearching) {
                                                DaemonClient.openPathInFolio(
                                                    String(browserRow.modelData.relativePath || ""),
                                                    String(browserRow.modelData.accountId || "")
                                                )
                                            } else {
                                                const rel = DaemonClient.browserPath + "/" + String(browserRow.modelData.posixName || "")
                                                DaemonClient.openPathInFolio(rel, DaemonClient.activeAccountId)
                                            }
                                        }
                                    }
                                }

                                MouseArea {
                                    id: browserMouse
                                    anchors.fill: parent
                                    hoverEnabled: true
                                    onClicked: {
                                        browserList.currentIndex = browserRow.index
                                        browserList.forceActiveFocus()
                                    }
                                    onDoubleClicked: {
                                        browserList.currentIndex = browserRow.index
                                        if (DaemonClient.isSearching) {
                                            DaemonClient.openPathInFolio(
                                                String(browserRow.modelData.relativePath || ""),
                                                String(browserRow.modelData.accountId || "")
                                            )
                                        } else {
                                            DaemonClient.openBrowserItem(browserRow.modelData)
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // 3. Sync (Selective Sync + Hybrid Folder Mappings)
                    ColumnLayout {
                        spacing: 6

                        RowLayout {
                            Layout.fillWidth: true
                            Layout.leftMargin: 12
                            Layout.rightMargin: 12
                            Layout.topMargin: 10
                            spacing: 8

                            FolioInput {
                                id: localMirrorField
                                Layout.fillWidth: true
                                placeholderText: qsTr("Local folder path to mirror current Drive folder…")
                            }

                            FolioButton {
                                text: qsTr("Up")
                                enabled: DaemonClient.connected && DaemonClient.canGoUpFolder
                                onClicked: DaemonClient.goUpFolder()
                            }

                            FolioButton {
                                text: qsTr("Root")
                                enabled: DaemonClient.connected && DaemonClient.currentFolderId !== "root"
                                onClicked: DaemonClient.loadFolderTree("root")
                            }

                            FolioButton {
                                primary: true
                                text: qsTr("Add Mapping")
                                enabled: DaemonClient.connected && localMirrorField.text.trim().length > 0
                                onClicked: {
                                    DaemonClient.addHybridMapping(DaemonClient.currentFolderId, localMirrorField.text.trim())
                                    localMirrorField.text = ""
                                }
                            }
                        }

                        Text {
                            visible: DaemonClient.syncRoots.length > 0
                            Layout.leftMargin: 16
                            Layout.topMargin: 4
                            text: qsTr("LOCAL MAPPINGS")
                            color: ThemeManager.muted
                            font.pixelSize: 12
                            font.weight: Font.Medium
                            font.letterSpacing: 0.9
                        }

                        ListView {
                            visible: DaemonClient.syncRoots.length > 0
                            Layout.fillWidth: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            Layout.preferredHeight: Math.min(110, DaemonClient.syncRoots.length * 32)
                            clip: true
                            model: DaemonClient.syncRoots
                            delegate: Rectangle {
                                id: rootRow
                                required property var modelData
                                width: ListView.view.width
                                height: 32
                                radius: 4
                                color: ThemeManager.surface

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 8
                                    spacing: 8

                                    Text {
                                        Layout.fillWidth: true
                                        elide: Text.ElideMiddle
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        text: String(rootRow.modelData.remoteLabel || "")
                                            + "  ⇄  " + String(rootRow.modelData.localDir || "")
                                    }

                                    FolioButton {
                                        text: qsTr("Remove")
                                        enabled: DaemonClient.connected
                                        implicitHeight: 34
                                        onClicked: DaemonClient.removeSyncRoot(Number(rootRow.modelData.id), true)
                                    }
                                }
                            }
                        }

                        Text {
                            Layout.leftMargin: 16
                            Layout.topMargin: 6
                            text: root.initialMirrorPath.length > 0
                                ? qsTr("FOLIO SELECTION: %1").arg(root.initialMirrorPath)
                                : qsTr("REMOTE FOLDERS")
                            color: ThemeManager.muted
                            font.pixelSize: 12
                            font.weight: Font.Medium
                            font.letterSpacing: 0.9
                        }

                        ListView {
                            Layout.fillWidth: true
                            Layout.fillHeight: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            clip: true
                            model: DaemonClient.folderTree
                            delegate: Rectangle {
                                id: folderRow
                                required property var modelData
                                width: ListView.view.width
                                height: 30
                                radius: 4
                                color: folderMouse.containsMouse ? ThemeManager.surface : "transparent"

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 8
                                    spacing: 8

                                    Text {
                                        text: Boolean(folderRow.modelData.hasChildren) ? "▸" : "·"
                                        color: ThemeManager.muted
                                        font.pixelSize: 16
                                    }

                                    Text {
                                        Layout.fillWidth: true
                                        elide: Text.ElideRight
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        text: String(folderRow.modelData.name || "")
                                    }

                                    Text {
                                        color: ThemeManager.muted
                                        font.pixelSize: 16
                                        text: String(folderRow.modelData.itemCount || 0) + " items"
                                    }

                                    Text {
                                        color: ThemeManager.muted
                                        font.pixelSize: 16
                                        Layout.preferredWidth: 68
                                        horizontalAlignment: Text.AlignRight
                                        text: DaemonClient.formatBytes(Number(folderRow.modelData.sizeBytes || 0))
                                    }

                                    FolioButton {
                                        text: qsTr("Open")
                                        implicitHeight: 32
                                        enabled: DaemonClient.connected && Boolean(folderRow.modelData.hasChildren)
                                        onClicked: DaemonClient.loadFolderTree(String(folderRow.modelData.fileId || "root"))
                                    }

                                    FolioButton {
                                        text: qsTr("Include")
                                        implicitHeight: 32
                                        enabled: DaemonClient.connected && DaemonClient.syncRoots.length > 0
                                        onClicked: DaemonClient.setSelectiveSyncRule(
                                            Number(DaemonClient.syncRoots[0].id),
                                            String(folderRow.modelData.fileId || ""),
                                            "include"
                                        )
                                    }

                                    FolioButton {
                                        text: qsTr("Exclude")
                                        implicitHeight: 32
                                        enabled: DaemonClient.connected && DaemonClient.syncRoots.length > 0
                                        onClicked: DaemonClient.setSelectiveSyncRule(
                                            Number(DaemonClient.syncRoots[0].id),
                                            String(folderRow.modelData.fileId || ""),
                                            "exclude"
                                        )
                                    }
                                }

                                MouseArea {
                                    id: folderMouse
                                    anchors.fill: parent
                                    hoverEnabled: true
                                    acceptedButtons: Qt.NoButton
                                }
                            }
                        }
                    }

                    // 4. Backup (Local folders & USB removable media)
                    ColumnLayout {
                        spacing: 8

                        RowLayout {
                            Layout.fillWidth: true
                            Layout.leftMargin: 12
                            Layout.rightMargin: 12
                            Layout.topMargin: 10
                            spacing: 8

                            FolioInput {
                                id: localBackupField
                                Layout.fillWidth: true
                                placeholderText: qsTr("Local folder path to back up to Computers/…")
                            }

                            FolioButton {
                                primary: true
                                text: qsTr("Add Backup")
                                enabled: DaemonClient.connected && localBackupField.text.trim().length > 0
                                onClicked: {
                                    DaemonClient.addLocalBackupRoot(localBackupField.text.trim())
                                    localBackupField.text = ""
                                }
                            }
                        }

                        Text {
                            visible: DaemonClient.usbPrompts.length > 0
                            Layout.leftMargin: 16
                            Layout.topMargin: 6
                            text: qsTr("REMOVABLE DRIVES")
                            color: ThemeManager.muted
                            font.pixelSize: 12
                            font.weight: Font.Medium
                            font.letterSpacing: 1.0
                        }

                        ListView {
                            visible: DaemonClient.usbPrompts.length > 0
                            Layout.fillWidth: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            Layout.preferredHeight: Math.min(140, DaemonClient.usbPrompts.length * 42)
                            clip: true
                            model: DaemonClient.usbPrompts
                            delegate: Rectangle {
                                id: usbPromptRow
                                required property var modelData
                                width: ListView.view.width
                                height: 40
                                radius: 0
                                color: ThemeManager.surface

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 8
                                    spacing: 8

                                    Text {
                                        Layout.fillWidth: true
                                        elide: Text.ElideRight
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        text: String(usbPromptRow.modelData.label || "USB")
                                            + "  (" + String(usbPromptRow.modelData.mountPath || "") + ")"
                                    }

                                    FolioButton {
                                        text: qsTr("Ignore")
                                        implicitHeight: 32
                                        enabled: DaemonClient.connected
                                        onClicked: DaemonClient.respondUsbPrompt(
                                            String(usbPromptRow.modelData.deviceUuid || ""), "ignore"
                                        )
                                    }

                                    FolioButton {
                                        primary: true
                                        text: qsTr("Backup")
                                        implicitHeight: 32
                                        enabled: DaemonClient.connected
                                        onClicked: DaemonClient.respondUsbPrompt(
                                            String(usbPromptRow.modelData.deviceUuid || ""), "backup"
                                        )
                                    }
                                }
                            }
                        }

                        Text {
                            visible: DaemonClient.usbDevices.length > 0
                            Layout.leftMargin: 16
                            Layout.topMargin: 6
                            text: qsTr("TRACKED DEVICES")
                            color: ThemeManager.muted
                            font.pixelSize: 12
                            font.weight: Font.Medium
                            font.letterSpacing: 1.0
                        }

                        ListView {
                            Layout.fillWidth: true
                            Layout.fillHeight: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            clip: true
                            model: DaemonClient.usbDevices
                            delegate: Rectangle {
                                id: usbDevRow
                                required property var modelData
                                width: ListView.view.width
                                height: 36
                                color: "transparent"

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 12
                                    spacing: 10

                                    Text {
                                        Layout.fillWidth: true
                                        elide: Text.ElideRight
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        text: String(usbDevRow.modelData.label || "")
                                            + "  •  " + String(usbDevRow.modelData.mountPath || "")
                                    }
                                    Text {
                                        color: ThemeManager.muted
                                        font.pixelSize: 16
                                        text: String(usbDevRow.modelData.state || "")
                                    }
                                }
                            }
                        }

                        Text {
                            visible: DaemonClient.usbPrompts.length === 0 && DaemonClient.usbDevices.length === 0
                            Layout.leftMargin: 16
                            text: qsTr("No removable drives detected. Add a local folder above to back up to Computers/.")
                            color: ThemeManager.muted
                            font.pixelSize: 16
                        }
                    }

                    // 5. Conflicts
                    ColumnLayout {
                        spacing: 4

                        Text {
                            visible: DaemonClient.conflictCount === 0
                            Layout.leftMargin: 18
                            Layout.topMargin: 16
                            text: qsTr("No unresolved conflicts.")
                            color: ThemeManager.muted
                            font.pixelSize: 16
                        }

                        ListView {
                            Layout.fillWidth: true
                            Layout.fillHeight: true
                            Layout.leftMargin: 8
                            Layout.rightMargin: 8
                            Layout.topMargin: 8
                            clip: true
                            spacing: 4
                            model: DaemonClient.conflicts
                            delegate: Rectangle {
                                id: conflictRow
                                required property var modelData
                                width: ListView.view.width
                                height: 34
                                radius: 4
                                color: ThemeManager.surface

                                RowLayout {
                                    anchors.fill: parent
                                    anchors.leftMargin: 10
                                    anchors.rightMargin: 8
                                    spacing: 8

                                    Text {
                                        Layout.fillWidth: true
                                        elide: Text.ElideRight
                                        color: ThemeManager.foreground
                                        font.pixelSize: 16
                                        text: String(conflictRow.modelData.fileName || "")
                                            + "  (" + String(conflictRow.modelData.conflictType || "") + ")"
                                    }

                                    FolioButton {
                                        text: qsTr("Keep Local")
                                        implicitHeight: 34
                                        onClicked: DaemonClient.resolveConflict(
                                            String(conflictRow.modelData.accountId || ""),
                                            Number(conflictRow.modelData.id),
                                            "keep_local"
                                        )
                                    }

                                    FolioButton {
                                        text: qsTr("Keep Remote")
                                        implicitHeight: 34
                                        onClicked: DaemonClient.resolveConflict(
                                            String(conflictRow.modelData.accountId || ""),
                                            Number(conflictRow.modelData.id),
                                            "keep_remote"
                                        )
                                    }

                                    FolioButton {
                                        primary: true
                                        text: qsTr("Keep Both")
                                        implicitHeight: 34
                                        onClicked: DaemonClient.resolveConflict(
                                            String(conflictRow.modelData.accountId || ""),
                                            Number(conflictRow.modelData.id),
                                            "keep_both"
                                        )
                                    }
                                }
                            }
                        }
                    }

                    // 6. Settings
                    ScrollView {
                        ColumnLayout {
                            width: parent.width
                            spacing: 12

                            Text {
                                Layout.leftMargin: 18
                                Layout.topMargin: 16
                                text: qsTr("BANDWIDTH LIMITS")
                                color: ThemeManager.muted
                                font.pixelSize: 12
                                font.weight: Font.Medium
                                font.letterSpacing: 1.0
                            }

                            RowLayout {
                                Layout.leftMargin: 18
                                spacing: 10

                                Text {
                                    text: qsTr("Upload (KiB/s):")
                                    color: ThemeManager.foreground
                                    font.pixelSize: 16
                                }
                                FolioInput {
                                    id: uploadCapField
                                    Layout.preferredWidth: 110
                                    text: String(DaemonClient.settings.uploadKbps || 0)
                                    validator: IntValidator { bottom: 0 }
                                }
                                Text {
                                    text: qsTr("Download (KiB/s):")
                                    color: ThemeManager.foreground
                                    font.pixelSize: 16
                                }
                                FolioInput {
                                    id: downloadCapField
                                    Layout.preferredWidth: 110
                                    text: String(DaemonClient.settings.downloadKbps || 0)
                                    validator: IntValidator { bottom: 0 }
                                }
                            }

                            Text {
                                Layout.leftMargin: 18
                                Layout.topMargin: 8
                                text: qsTr("PREFERENCES")
                                color: ThemeManager.muted
                                font.pixelSize: 12
                                font.weight: Font.Medium
                                font.letterSpacing: 1.0
                            }

                            CheckBox {
                                id: autostartBox
                                Layout.leftMargin: 18
                                text: qsTr("Launch at login")
                                checked: DaemonClient.settings.autostart !== undefined ? Boolean(DaemonClient.settings.autostart) : true
                            }
                            CheckBox {
                                id: promptUsbBox
                                Layout.leftMargin: 18
                                text: qsTr("Prompt to back up removable USB drives")
                                checked: DaemonClient.settings.promptUsb !== undefined ? Boolean(DaemonClient.settings.promptUsb) : true
                            }
                            CheckBox {
                                id: diffUploadsBox
                                Layout.leftMargin: 18
                                text: qsTr("Use differential resumable uploads")
                                checked: DaemonClient.settings.differentialUploads !== undefined ? Boolean(DaemonClient.settings.differentialUploads) : true
                            }
                            CheckBox {
                                id: ignoreRawBox
                                Layout.leftMargin: 18
                                text: qsTr("Ignore camera RAW photo files")
                                checked: Boolean(DaemonClient.settings.ignoreRawPhotos)
                            }
                            CheckBox {
                                id: folioThumbsBox
                                Layout.leftMargin: 18
                                text: qsTr("Enable Folio thumbnails")
                                checked: DaemonClient.settings.folioThumbnails !== undefined ? Boolean(DaemonClient.settings.folioThumbnails) : true
                            }

                            RowLayout {
                                Layout.leftMargin: 18
                                Layout.topMargin: 8
                                spacing: 10

                                FolioButton {
                                    primary: true
                                    text: qsTr("Save Settings")
                                    enabled: DaemonClient.connected
                                    onClicked: {
                                        var up = Math.max(0, Number(uploadCapField.text) || 0)
                                        var down = Math.max(0, Number(downloadCapField.text) || 0)
                                        DaemonClient.saveSettings({
                                            limitUpload: up > 0,
                                            uploadKbps: up,
                                            limitDownload: down > 0,
                                            downloadKbps: down,
                                            proxyMode: String(DaemonClient.settings.proxyMode || "auto"),
                                            autostart: autostartBox.checked,
                                            promptUsb: promptUsbBox.checked,
                                            differentialUploads: diffUploadsBox.checked,
                                            ignoreRawPhotos: ignoreRawBox.checked,
                                            folioThumbnails: folioThumbsBox.checked,
                                            oauthMode: String(DaemonClient.settings.oauthMode || "byoc"),
                                            byocClientId: String(DaemonClient.settings.byocClientId || "")
                                        })
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Bottom Folio-style action bar (62px, hairline top, sharp right-aligned buttons)
        Rectangle {
            Layout.fillWidth: true
            Layout.preferredHeight: 62
            color: ThemeManager.background

            Rectangle {
                anchors.left: parent.left
                anchors.right: parent.right
                anchors.top: parent.top
                height: 1
                color: ThemeManager.border
                opacity: 0.65
            }

            RowLayout {
                anchors.fill: parent
                anchors.leftMargin: 16
                anchors.rightMargin: 16
                spacing: 8

                Text {
                    text: DaemonClient.connected
                        ? qsTr("%1 account(s)  •  %2 conflict(s)").arg(DaemonClient.accountCount).arg(DaemonClient.conflictCount)
                        : qsTr("Offline")
                    color: ThemeManager.muted
                    font.pixelSize: 14
                    Layout.fillWidth: true
                }

                FolioButton {
                    text: qsTr("Refresh")
                    onClicked: DaemonClient.refresh()
                }

                FolioButton {
                    text: DaemonClient.globalPaused ? qsTr("Resume") : qsTr("Pause")
                    enabled: DaemonClient.connected
                    onClicked: DaemonClient.togglePause()
                }

                FolioButton {
                    primary: true
                    text: qsTr("Add Account")
                    enabled: DaemonClient.connected
                    onClicked: DaemonClient.startLogin()
                }
            }
        }
    }

    Popup {
        id: helpPopup
        anchors.centerIn: parent
        width: 300
        padding: 16
        modal: true

        background: Rectangle {
            radius: 6
            color: ThemeManager.surface
            border.color: ThemeManager.border
            border.width: 1
        }

        ColumnLayout {
            anchors.fill: parent
            spacing: 6

            Text {
                text: qsTr("Keyboard Shortcuts")
                color: ThemeManager.foreground
                font.weight: Font.DemiBold
                font.pixelSize: 16
            }
            Text { text: qsTr("1–6   Switch view"); color: ThemeManager.muted; font.pixelSize: 16 }
            Text { text: qsTr("/     Focus Drive search"); color: ThemeManager.muted; font.pixelSize: 16 }
            Text { text: qsTr("P     Pause / resume sync"); color: ThemeManager.muted; font.pixelSize: 16 }
            Text { text: qsTr("?     Toggle shortcuts help"); color: ThemeManager.muted; font.pixelSize: 16 }
            Text { text: qsTr("Esc   Close dialog / window"); color: ThemeManager.muted; font.pixelSize: 16 }
        }
    }

    Shortcut { sequence: "1"; onActivated: root.currentTab = 0 }
    Shortcut { sequence: "2"; onActivated: root.currentTab = 1 }
    Shortcut { sequence: "3"; onActivated: root.currentTab = 2 }
    Shortcut { sequence: "4"; onActivated: root.currentTab = 3 }
    Shortcut { sequence: "5"; onActivated: root.currentTab = 4 }
    Shortcut { sequence: "6"; onActivated: root.currentTab = 5 }
    Shortcut {
        sequence: "/"
        onActivated: {
            root.currentTab = 1
            searchField.forceActiveFocus()
        }
    }
    Shortcut {
        sequence: "P"
        onActivated: DaemonClient.togglePause()
    }
    Shortcut {
        sequence: "?"
        onActivated: helpPopup.visible ? helpPopup.close() : helpPopup.open()
    }
    Shortcut {
        sequence: "Escape"
        onActivated: helpPopup.visible ? helpPopup.close() : root.close()
    }
}

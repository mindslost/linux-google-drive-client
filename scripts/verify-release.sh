#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

echo "==> Validating JSON manifests"
python3 -m json.tool plugins/folio-gdrive/manifest.json > /dev/null
python3 -m json.tool plugins/folio-gdrive/i18n/en.json > /dev/null
python3 -m json.tool plugins/omarchy-shell-gdrive/manifest.json > /dev/null
python3 -m json.tool packaging/.omarchy/package.json > /dev/null

echo "==> Validating XML MIME definition"
python3 -c "import xml.etree.ElementTree as ET; ET.parse('data/mime/gdrive-stubs.xml')"

echo "==> Running Rust workspace tests (includes <1.5s shutdown & proptest)"
"${CARGO:-$(command -v cargo || echo "$HOME/.cargo/bin/cargo")}" test --workspace --offline

echo "==> Building Qt6 companion app, running qmllint & offscreen ctest"
cmake -B build -G Ninja -DBUILD_TESTING=ON
cmake --build build
cmake --build build --target gdrive-ui_qmllint
ctest --test-dir build --output-on-failure

echo "==> All automated release checks passed."
echo "Note: Run clean-chroot 'makepkg -s' and live FUSE3 'pjdfstest' on target Omarchy 4.6 host."

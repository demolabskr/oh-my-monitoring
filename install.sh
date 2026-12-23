#!/bin/sh
# 외장 공간에서 빌드한 뒤 에이전트를 servers.json의 모든 서버에, 패널을 맥미니에 설치하고 다시 켠다.
#   ./install.sh          둘 다
#   ./install.sh agent    서버 에이전트만
#   ./install.sh panel    맥미니 패널만
set -eu
cd "$(dirname "$0")"
WHAT="${1:-all}"
LABEL=com.dev.oh-my-monitoring
OUT=/Volumes/Backups/insights-video-maker/build/oh-my-monitoring/target
case "$WHAT" in all|agent|panel) ;; *) echo "사용법: ./install.sh [agent|panel]" >&2; exit 2 ;; esac

if [ "$WHAT" != panel ]; then
  ./omm agent
fi

if [ "$WHAT" != agent ]; then
  ./cargo.sh build --release -p omm-panel
  # 실행 파일만 내장에 둔다. launchd는 외장에 있는 실행 파일을 열 때 권한 창에서 멈출 수 있다.
  mkdir -p bin "$HOME/Library/Logs/oh-my-monitoring"
  cp "$OUT/release/omm-panel" bin/omm-panel.new
  # library-cms와 같은 이 맥 전용 인증서로 서명한다. macOS의 외장 접근 허용은 서명 기준으로 기억되므로,
  # 다시 빌드해도 허용이 유지된다.
  SIGN="$HOME/.config/insights-library"
  KC="$HOME/Library/Keychains/insights-signing.keychain-db"
  security unlock-keychain -p "$(cat "$SIGN/keychain-pass")" "$KC"
  codesign -f -s "$(cat "$SIGN/identity")" --keychain "$KC" -i "$LABEL" bin/omm-panel.new
  mv bin/omm-panel.new bin/omm-panel
  cp "$LABEL.plist" "$HOME/Library/LaunchAgents/$LABEL.plist"
fi

# 패널을 다시 켜면 새 에이전트로 다시 접속한다.
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
[ -f "$PLIST" ] || exit 0
launchctl bootout "gui/$(id -u)/$LABEL" 2>/dev/null || true
sleep 1
launchctl bootstrap "gui/$(id -u)" "$PLIST"
echo "패널 실행 중: http://192.168.1.8:8900"

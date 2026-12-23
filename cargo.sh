#!/bin/sh
# 외장 빌드 공간을 쓰는 cargo.  ./cargo.sh test   ./cargo.sh build --release -p omm-panel   ./cargo.sh clean
# 크레이트 내려받기는 library-cms와 같은 폴더를 함께 쓰고, 빌드 결과와 툴체인은 이 프로젝트 전용 폴더에 둔다.
set -eu
BUILD=/Volumes/Backups/insights-video-maker/build
[ -d "$BUILD" ] || { echo "외장 볼륨이 연결되지 않았습니다: $BUILD" >&2; exit 1; }
export CARGO_HOME="$BUILD/cargo-home"
export RUSTUP_HOME="$BUILD/oh-my-monitoring/rustup"
export CARGO_TARGET_DIR="$BUILD/oh-my-monitoring/target"
export PATH="$HOME/.cargo/bin:$PATH"
cd "$(dirname "$0")"
exec cargo "$@"

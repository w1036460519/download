#!/usr/bin/env bash
set -euo pipefail

for target in $TARGETS; do
  case "$target" in
    aarch64-apple-darwin) triplet=arm64-osx ;;
    x86_64-apple-darwin) triplet=x64-osx ;;
    aarch64-apple-ios) triplet=arm64-ios ;;
    aarch64-apple-ios-sim) triplet=arm64-ios-simulator ;;
    x86_64-apple-ios) triplet=x64-ios ;;
    aarch64-linux-android) triplet=arm64-android ;;
    x86_64-linux-android) triplet=x64-android ;;
    aarch64-unknown-linux-gnu) triplet=arm64-linux ;;
    x86_64-unknown-linux-gnu) triplet=x64-linux ;;
    aarch64-pc-windows-msvc) triplet=arm64-windows-static-md ;;
    x86_64-pc-windows-msvc) triplet=x64-windows-static-md ;;
    *) echo "Unknown Cargo target: $target" >&2; exit 1 ;;
  esac
  case "$target" in
    *-linux-android)
      export ANDROID_NDK_HOME="${ANDROID_NDK_LATEST_HOME:-${ANDROID_NDK_HOME:-}}"
      ;;
  esac
  # 清单模式的安装树按目标隔离，避免下一个 triplet 改动上一个的安装计划。
  install_root="vcpkg_installed/$target"
  ".vcpkg/vcpkg" install --triplet "$triplet" --overlay-triplets=scripts/vcpkg-triplets \
    --x-install-root="$install_root"
  if [[ ! -f "$install_root/$triplet/include/libtorrent/version.hpp" ]]; then
    echo "Missing libtorrent headers for $target in $install_root/$triplet" >&2
    exit 1
  fi
done

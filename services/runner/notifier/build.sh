#!/bin/sh
# Builds "CoderHelm Notifier.app" (the runner's macOS notifications) into
# $1 for the target $2 (arm64-apple-macos12 or x86_64-apple-macos12).
# Signs it with $APPLE_SIGNING_IDENTITY (Developer ID, hardened runtime)
# when set, ad hoc otherwise (fine on the machine that built it).
#
# macOS keeps the person's notification choice by bundle id
# (com.coderhelm.notifier), so the bundle id never changes. An ad hoc
# signature's designated requirement is its code hash by default, a new one
# with every build; it names the bundle id instead, so every version of the
# helper is the same app to macOS, not a new one.
set -eu
out=${1:?the folder the app goes in}
target=${2:-$(uname -m)-apple-macos12}
here=$(cd "$(dirname "$0")" && pwd)
app="$out/CoderHelm Notifier.app"
rm -rf "$app"
mkdir -p "$app/Contents/MacOS"
cp "$here/Info.plist" "$app/Contents/Info.plist"
# The runner's version on the bundle: macOS keeps an app's icon by bundle
# id and version, so a bundle that said "1" forever showed the first icon
# it ever saw (a blank one) after every update.
version=${CODERHELM_VERSION:-$(sed -n 's/^version = "\(.*\)"$/\1/p' "$here/../Cargo.toml" | head -n 1)}
case "$version" in
  [0-9]*.[0-9]*.[0-9]*) ;;
  *) echo "build.sh: no runner version (got '$version')" >&2; exit 1 ;;
esac
plutil -replace CFBundleShortVersionString -string "$version" "$app/Contents/Info.plist"
plutil -replace CFBundleVersion -string "$version" "$app/Contents/Info.plist"
# CoderHelm's mark as the app icon (the permission prompt and every
# notification show it): drawn at each size, packed by iconutil.
mkdir -p "$app/Contents/Resources"
icons=$(mktemp -d)
swift "$here/icon.swift" "$icons/AppIcon.iconset"
iconutil -c icns "$icons/AppIcon.iconset" -o "$app/Contents/Resources/AppIcon.icns"
rm -rf "$icons"
swiftc -O -target "$target" -framework AppKit -framework UserNotifications \
  "$here/main.swift" -o "$app/Contents/MacOS/coderhelm-notifier"
if [ -n "${APPLE_SIGNING_IDENTITY:-}" ]; then
  codesign --force --options runtime --timestamp ${APPLE_KEYCHAIN:+--keychain "$APPLE_KEYCHAIN"} \
    --sign "$APPLE_SIGNING_IDENTITY" "$app"
else
  codesign --force --sign - -r='designated => identifier "com.coderhelm.notifier"' "$app"
fi
codesign --verify --strict --verbose=2 "$app"
# A build made on a developer's Mac stays out of Launch Services: one
# registered copy per build output is how a Mac ends up with several apps of
# the same bundle id and the wrong icon. Installs and updates register the
# installed bundle themselves (lsregister -f).
if [ -z "${CI:-}" ]; then
  lsregister=/System/Library/Frameworks/CoreServices.framework/Frameworks/LaunchServices.framework/Support/lsregister
  [ -x "$lsregister" ] && "$lsregister" -u "$app" >/dev/null 2>&1 || true
fi
echo "$app"

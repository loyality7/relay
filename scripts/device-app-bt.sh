#!/bin/bash
# End-to-end test of the Relay app as a full node over Bluetooth (no pairing).
#   1. A -> app (carrier) -> C, A and C (PC CLI nodes) never online together.
#   2. App user sends to C from the chat UI; C fetches it over Bluetooth.
# Needs: phone on adb, Bluetooth on, debug build installed. Run from repo root.
set -e
export MSYS_NO_PATHCONV=1
ROOT=$PWD
R=$ROOT/target/debug/relay.exe
UI="python $(cygpath -m "$ROOT")/scripts/ui.py"
BT=${RELAY_PHONE_BT:-bt:F8:71:0C:69:05:A1}
T=$(mktemp -d); cd "$T"

adb shell cmd bluetooth_manager enable >/dev/null
adb shell am force-stop dev.relay.relay_app
# Fresh identity + DB (debug build only; Xiaomi blocks `pm clear`).
adb shell "run-as dev.relay.relay_app sh -c 'rm -rf files/* shared_prefs/* app_flutter/*'" || true
adb logcat -c
adb shell am start -n dev.relay.relay_app/.MainActivity >/dev/null
sleep 6
# First run asks for Bluetooth permission.
$UI tap "Allow" 2>/dev/null || true
sleep 2
app=$(adb logcat -d | sed -n 's/.*relay contact: \([0-9a-f]*\).*/\1/p' | tail -1)
[ -n "$app" ] || { echo "app contact not found in logcat"; exit 1; }

ida=$(RELAY_HOME=a $R id | sed -n 's/contact: //p')
idc=$(RELAY_HOME=c $R id | sed -n 's/contact: //p')
RELAY_HOME=a $R add "$app" phone >/dev/null; RELAY_HOME=a $R add "$idc" carol >/dev/null
RELAY_HOME=c $R add "$app" phone >/dev/null; RELAY_HOME=c $R add "$ida" alice >/dev/null

add_contact() { # contact label
  $UI tap "Add contact"; sleep 1
  $UI field "Contact string" "$1"
  $UI field "Name" "$2"
  $UI tap "Add"; sleep 1
}
add_contact "$ida" alice
add_contact "$idc" carol

echo "== 1. A -> app -> C"
RELAY_HOME=a $R msg carol "carried by the Relay app" >/dev/null
RELAY_HOME=a $R sync $BT
RELAY_HOME=c $R sync $BT
RELAY_HOME=a $R sync $BT
RELAY_HOME=c $R inbox alice
RELAY_HOME=a $R inbox carol

echo "== 2. app UI -> C"
$UI tap "carol"; sleep 1
$UI field "Message" "hello from the app UI"
$UI tap "Send"; sleep 1
RELAY_HOME=c $R sync $BT
RELAY_HOME=c $R inbox phone
sleep 3
$UI has "delivered" && echo "app shows: delivered" || echo "app status not yet delivered"
adb shell input keyevent KEYCODE_BACK

cd /; rm -rf "$T" 2>/dev/null || true

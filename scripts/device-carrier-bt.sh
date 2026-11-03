#!/bin/bash
# A -> phone (carrier) -> C over Bluetooth RFCOMM. Run from repo root.
export MSYS_NO_PATHCONV=1
R=$PWD/target/debug/relay.exe
T=$(mktemp -d); cd "$T"
H="cd /data/local/tmp && RELAY_HOME=relay-bt2 ./relay"
# Stop any earlier phone node (match our binary only).
adb shell 'for p in $(pidof relay); do kill $p; done' 2>/dev/null
idb=$(adb shell "$H id" | sed -n 's/contact: //p' | tr -d '\r')
ida=$(RELAY_HOME=a $R id | sed -n 's/contact: //p'); idc=$(RELAY_HOME=c $R id | sed -n 's/contact: //p')
adb shell "$H add $ida alice >/dev/null && RELAY_HOME=relay-bt2 ./relay add $idc carol >/dev/null"
RELAY_HOME=a $R add $idb phone >/dev/null; RELAY_HOME=a $R add $idc carol >/dev/null
RELAY_HOME=c $R add $idb phone >/dev/null; RELAY_HOME=c $R add $ida alice >/dev/null
RELAY_HOME=a $R msg carol "over Bluetooth, no pairing" >/dev/null
adb shell "$H serve 127.0.0.1:47001" > phone.log 2>&1 &
adb logcat -c
adb shell am force-stop dev.relay.relay_app
adb shell am start -n dev.relay.relay_app/.MainActivity >/dev/null
sleep 5
S=bt:F8:71:0C:69:05:A1
echo "-- A -> phone"; time RELAY_HOME=a $R sync $S
echo "-- C <- phone"; RELAY_HOME=c $R sync $S; RELAY_HOME=c $R inbox alice
echo "-- A <- receipt"; RELAY_HOME=a $R sync $S; RELAY_HOME=a $R inbox carol
echo "-- phone node"; cat phone.log
echo "-- adapter"; adb logcat -d -s RelayRfcomm | tail -8
adb shell 'for p in $(pidof relay); do kill $p; done' 2>/dev/null
cd /; rm -rf "$T" 2>/dev/null; true

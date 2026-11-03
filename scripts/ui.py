"""Tiny adb UI driver for device tests: tap/type by on-screen text.

usage: python scripts/ui.py tap "<text>" | type "<text>" | has "<text>"
       python scripts/ui.py field "<hint or label>" "<text>"   (tap a field, then type)
"""
import re
import subprocess
import sys
import xml.etree.ElementTree as ET


def adb(*args):
    return subprocess.run(["adb", *args], capture_output=True, text=True, check=True).stdout


def nodes():
    adb("shell", "uiautomator", "dump", "/sdcard/ui.xml")
    xml = adb("exec-out", "cat", "/sdcard/ui.xml")
    return ET.fromstring(xml[xml.index("<"):]).iter("node")


def find(text):
    for n in nodes():
        label = (n.get("text") or "") + " " + (n.get("content-desc") or "") + " " + (n.get("hint") or "")
        if text in label:
            x1, y1, x2, y2 = map(int, re.findall(r"\d+", n.get("bounds")))
            return (x1 + x2) // 2, (y1 + y2) // 2
    return None


def tap(text):
    pos = find(text)
    if pos is None:
        sys.exit(f"not on screen: {text!r}")
    adb("shell", "input", "tap", str(pos[0]), str(pos[1]))


def type_text(text):
    # `input text` needs spaces escaped as %s.
    adb("shell", "input", "text", text.replace(" ", "%s"))


if __name__ == "__main__":
    cmd, *rest = sys.argv[1:]
    if cmd == "tap":
        tap(rest[0])
    elif cmd == "type":
        type_text(rest[0])
    elif cmd == "field":
        tap(rest[0])
        type_text(rest[1])
    elif cmd == "has":
        sys.exit(0 if find(rest[0]) else 1)

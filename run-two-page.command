#!/bin/zsh
# Starts ChatScope, two-page version (Chat room + Network tabs). Double-click this file in Finder, or run ./run-two-page.command in Terminal.
# Compiles Core.java (the networking) with ui/ChatScopeTwoPage.java (the interface), then starts it.
cd "$(dirname "$0")"

# The JavaFX SDK: $JAVAFX_HOME if set, otherwise the newest one in ~/javafx
FX="${JAVAFX_HOME:-$(ls -d ~/javafx/javafx-sdk-* 2>/dev/null | tail -1)}"
if [ ! -d "$FX/lib" ]; then
  echo "JavaFX SDK not found."
  echo "Unpack it into ~/javafx (from https://openjfx.io), or set JAVAFX_HOME to its folder."
  read -r "?Press Enter to close."
  exit 1
fi

OUT="${TMPDIR:-/tmp}/chatscope-ChatScopeTwoPage"
if ! javac -d "$OUT" --module-path "$FX/lib" --add-modules javafx.controls Core.java ui/ChatScopeTwoPage.java; then
  read -r "?Compiling failed. Press Enter to close."
  exit 1
fi
exec java -cp "$OUT" --module-path "$FX/lib" --add-modules javafx.controls --enable-native-access=javafx.graphics ChatScopeTwoPage

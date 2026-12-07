#!/bin/zsh
# ChatScope, two-page version. Double-click, or run ./run2.command
cd "$(dirname "$0")"
FX=$(ls -d ~/javafx/javafx-sdk-* | tail -1)/lib
javac -d /tmp/chatscope2 --module-path $FX --add-modules javafx.controls Core.java ui/ChatScopeTwoPage.java &&
java -cp /tmp/chatscope2 --module-path $FX --add-modules javafx.controls ChatScopeTwoPage

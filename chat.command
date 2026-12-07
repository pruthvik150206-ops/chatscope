#!/bin/zsh
# ChatScope real chat room: host a room, or join one from another computer. Double-click, or run ./chat.command
cd "$(dirname "$0")"
FX=$(ls -d ~/javafx/javafx-sdk-* | tail -1)/lib
javac -d /tmp/chatscope-room --module-path $FX --add-modules javafx.controls Core.java ui/ChatRoom.java &&
java -cp /tmp/chatscope-room --module-path $FX --add-modules javafx.controls ChatRoom

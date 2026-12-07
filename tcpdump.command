#!/bin/zsh
# Shows the real packets of the chat room (port 5000). Double-click, or run ./tcpdump.command
# Asks for your Mac password (capturing packets needs admin rights). Press Ctrl+C to stop.
WIFI=$(route get default 2>/dev/null | awk '/interface:/{print $2}')   # usually en0
sudo -v || exit 1
echo "Watching port 5000.  [wifi] = other laptops (${WIFI:-en0})   [this mac] = your own chat window (lo0)"
echo "Flags: [S] SYN  [S.] SYN-ACK  [.] ACK  [P.] data  [F.] FIN (closing)"
echo
trap 'sudo pkill -f "tcpdump -i .* tcp port 5000"; exit 0' INT TERM
sudo tcpdump -i ${WIFI:-en0} -nn -l -A 'tcp port 5000' 2>/dev/null | awk '{print "[wifi]     " $0; fflush()}' &
sudo tcpdump -i lo0 -nn -l -A 'tcp port 5000' 2>/dev/null | awk '{print "[this mac] " $0; fflush()}' &
wait

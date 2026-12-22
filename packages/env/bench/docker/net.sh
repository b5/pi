#!/bin/sh
# Network conditions of the benchmark topology (up.sh). Run on the host, it applies a command to the routers through
# `docker exec`; inside a router (`--here`), it changes that router.
#
#   net.sh profile <lan|wan|wifi|cellular|none>  shape both routers' wan side
#   net.sh relayed <on|off>                      drop UDP between the two NATs: iroh must go through the relay
#   net.sh rebind                                nat_a takes its other wan address and forgets its mappings
#   net.sh blackhole <seconds>                   nat_a drops everything on its wan side for that long
#   net.sh bytes                                 nat_a's wan rx+tx bytes so far, one integer
#
# Shaping is netem on each router's wan egress, so every direction of a path between client and agent crosses one
# shaped link: per direction half the RTT, half the jitter, the profile's loss and its rate (netem `rate`, with a queue
# of 100 ms at that rate). Between client and relay only the client's egress is shaped: the relay sits mid-path.
set -eu

WAN_A=10.99.0.10
WAN_A2=10.99.0.11
WAN_B=10.99.0.20

if [ "${1:-}" != "--here" ]; then
	command=${1:?usage: net.sh profile|relayed|rebind|blackhole ...}
	case $command in
	profile | relayed) routers="pib_nat_a pib_nat_b" ;;
	rebind | blackhole | bytes) routers="pib_nat_a" ;;
	*) echo "net.sh: unknown command $command" >&2 && exit 2 ;;
	esac
	for router in $routers; do
		docker exec "$router" sh /bench/net.sh --here "$@"
	done
	exit 0
fi
shift

# This router's wan interface and its other side's public addresses.
wan=$(ip -o -4 addr show | awk '/ 10\.99\.0\./ { print $2; exit }')
case $(hostname) in
nat_a) peers="$WAN_B" ;;
*) peers="$WAN_A $WAN_A2" ;;
esac

case $1 in
init)
	# Set up this router (up.sh): only connected networks are reachable, the lan side is NATed, and unsolicited UDP
	# from the wan side is dropped as a home router's stateful filter does. Dropped in mangle, before conntrack
	# confirms it: an entry for a peer's early hole-punching packet would otherwise take the port the lan host's own
	# packet to that peer maps to, and SNAT would pick another port, which no punch then reaches.
	ip route del default 2>/dev/null || true
	iptables -t mangle -A PREROUTING -i "$wan" -p udp -m conntrack --ctstate NEW -j DROP
	if [ "$(hostname)" = nat_a ]; then
		ip addr add "$WAN_A2/24" dev "$wan"
		iptables -t nat -A POSTROUTING -o "$wan" -j SNAT --to-source "$WAN_A"
	else
		iptables -t nat -A POSTROUTING -o "$wan" -j MASQUERADE
		iptables -t nat -A PREROUTING -i "$wan" -p tcp --dport 22 -j DNAT --to-destination 10.98.2.10:22
	fi
	;;
profile)
	# name: RTT ms, jitter ms, loss %, rate mbit (0: unlimited)
	case $2 in
	lan) set -- 1 0 0 0 ;;
	wan) set -- 40 0 0.1 100 ;;
	wifi) set -- 20 5 2 30 ;;
	cellular) set -- 80 15 1 10 ;;
	none)
		tc qdisc del dev "$wan" root 2>/dev/null || true
		exit 0
		;;
	*) echo "net.sh: unknown profile $2" >&2 && exit 2 ;;
	esac
	delay=$(awk "BEGIN { print $1 / 2 }")
	jitter=$(awk "BEGIN { print $2 / 2 }")
	shape="delay ${delay}ms"
	[ "$2" != 0 ] && shape="$shape ${jitter}ms distribution normal"
	[ "$3" != 0 ] && shape="$shape loss $3%"
	limit=1000
	if [ "$4" != 0 ]; then
		shape="$shape rate ${4}mbit"
		# 100 ms of 1500-byte packets at the rate, at least 64.
		limit=$(awk "BEGIN { l = int($4 * 1000000 / 8 / 1500 / 10); print (l < 64 ? 64 : l) }")
	fi
	tc qdisc replace dev "$wan" root netem limit "$limit" $shape
	;;
relayed)
	for peer in $peers; do
		iptables -D FORWARD -p udp -d "$peer" -j DROP 2>/dev/null || true
		iptables -D FORWARD -p udp -s "$peer" -j DROP 2>/dev/null || true
		if [ "$2" = on ]; then
			iptables -I FORWARD -p udp -d "$peer" -j DROP
			iptables -I FORWARD -p udp -s "$peer" -j DROP
		fi
	done
	# Established flows would outlive the rule otherwise.
	conntrack -D -p udp >/dev/null 2>&1 || true
	;;
rebind)
	current=$(iptables -t nat -S POSTROUTING | sed -n 's/.*--to-source \([0-9.]*\).*/\1/p' | head -n 1)
	next=$WAN_A2
	[ "$current" = "$WAN_A2" ] && next=$WAN_A
	iptables -t nat -F POSTROUTING
	iptables -t nat -A POSTROUTING -o "$wan" -j SNAT --to-source "$next"
	conntrack -F >/dev/null 2>&1 || true
	echo "$next"
	;;
bytes)
	echo $(($(cat "/sys/class/net/$wan/statistics/rx_bytes") + $(cat "/sys/class/net/$wan/statistics/tx_bytes")))
	;;
blackhole)
	iptables -I FORWARD -i "$wan" -j DROP
	iptables -I FORWARD -o "$wan" -j DROP
	sleep "$2"
	iptables -D FORWARD -i "$wan" -j DROP
	iptables -D FORWARD -o "$wan" -j DROP
	;;
*)
	echo "net.sh: unknown command $1" >&2
	exit 2
	;;
esac

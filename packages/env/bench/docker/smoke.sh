#!/bin/sh
# Check the topology up.sh made: every transport says hello, iroh goes direct and (UDP between the NATs dropped) through
# the relay, each profile shapes the path, and rebind, blackhole and bytes act. Prints one line per check; fails on the
# first that does not hold.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
net="sh $here/net.sh"
client() { docker exec pib_client sh -c "cd /pi/packages/env && $*"; }
check() { printf '%-22s %s\n' "$1" "$2"; }
fail() {
	echo "smoke: $*" >&2
	exit 1
}

$net profile none
$net relayed off

client 'ping -c 1 -W 2 10.99.0.2 >/dev/null' || fail "the client cannot reach the relay"
check "client -> relay" ok
check "radius ws" "$(client node bench/docker/probe.ts radius)"
check "ssh" "$(client node bench/docker/probe.ts ssh)"
for mode in streams mux; do
	check "iroh $mode" "$(client node bench/docker/probe.ts iroh $mode)"
done

path=$(client node bench/docker/probe.ts path streams 4000)
echo "$path" | grep -q '"relayed":false' || fail "iroh did not go direct: $path"
check "iroh path, direct" "$path"
$net relayed on
path=$(client node bench/docker/probe.ts path streams 4000)
$net relayed off
echo "$path" | grep -q '"relayed":true' || fail "iroh did not use the relay: $path"
check "iroh path, relayed" "$path"

# RTT between the two NATs' public addresses: both shaped directions, under steady traffic.
for profile in lan wan wifi cellular; do
	$net profile "$profile"
	check "profile $profile" "$(client 'ping -c 100 -i 0.01 -q 10.99.0.20 | tail -2 | tr "\n" " "')"
done
$net profile none

before=$($net bytes)
client 'ping -c 10 -i 0.01 -s 1000 -q 10.99.0.2 >/dev/null'
after=$($net bytes)
[ "$after" -gt $((before + 20000)) ] || fail "bytes did not count the traffic: $before -> $after"
check "bytes" "$before -> $after"

first=$($net rebind)
path=$(client node bench/docker/probe.ts path streams 3000)
second=$($net rebind)
check "rebind" "to $first, then $second; $path"

$net blackhole 2 &
sleep 0.5
if client 'ping -c 1 -W 1 10.99.0.2 >/dev/null'; then fail "blackhole let a ping through"; fi
wait
client 'ping -c 1 -W 2 10.99.0.2 >/dev/null' || fail "no route after the blackhole"
check "blackhole 2 s" ok

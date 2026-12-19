#!/usr/bin/env bash
# Network-level fault injection with Linux traffic control (needs root / CAP_NET_ADMIN).
# The exchange's built-in /fault API covers the same cases without root; this
# script reproduces them at the kernel level, as they would happen on a real NIC.
#
#   sudo scripts/netem.sh loss  <dev> <pct>      random packet loss, e.g. loss eth1 5%
#   sudo scripts/netem.sh delay <dev> <ms>       added latency + 10% jitter
#   sudo scripts/netem.sh block <group:port>     drop one multicast line with iptables (line down)
#   sudo scripts/netem.sh unblock <group:port>
#   sudo scripts/netem.sh show  <dev>
#   sudo scripts/netem.sh clear <dev>
set -euo pipefail
cmd=${1:-}; arg1=${2:-}; arg2=${3:-}
case "$cmd" in
  loss)    tc qdisc replace dev "$arg1" root netem loss "$arg2" ;;
  delay)   tc qdisc replace dev "$arg1" root netem delay "${arg2}ms" "$(( ${arg2%.*} / 10 + 1 ))ms" ;;
  block)   iptables -I INPUT -p udp -d "${arg1%:*}" --dport "${arg1#*:}" -j DROP ;;
  unblock) iptables -D INPUT -p udp -d "${arg1%:*}" --dport "${arg1#*:}" -j DROP ;;
  show)    tc -s qdisc show dev "$arg1"; iptables -S INPUT | grep -E 'udp.*DROP' || true ;;
  clear)   tc qdisc del dev "$arg1" root 2>/dev/null || true ;;
  *) sed -n '2,12p' "$0"; exit 1 ;;
esac

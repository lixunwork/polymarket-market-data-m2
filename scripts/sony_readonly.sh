#!/usr/bin/env bash
# Run only on the authorized local Codex host. Does not read credentials or change services.
set -u
ssh -o BatchMode=yes -o ConnectTimeout=8 kk hostname || exit $?
ssh -o BatchMode=yes -o ConnectTimeout=8 kk 'bash -s' <<'REMOTE'
set -u
printf '%s\n' '=== host resources ==='
date -u; hostname; uname -a; lscpu | grep -E '^CPU\(s\):|^Model name:'; free -h; df -h /mnt/data; uptime
printf '%s\n' '=== synchronization observations ==='
timedatectl show -p NTPSynchronized -p NTP 2>&1 || true
if command -v chronyc >/dev/null; then chronyc tracking; fi
printf '%s\n' '=== running service names only ==='
systemctl list-units --type=service --state=running --no-legend --no-pager | awk '{print $1}'
printf '%s\n' '=== M1 directory existence only; no modification ==='
p=/mnt/data/kk/polymarket_arb_bot2/m1-ecc4b34-maxbooks1000-20261208T231313Z
if [ -d "$p" ]; then ls -ld "$p"; else printf 'not found: %s\n' "$p"; fi
printf '%s\n' '=== explicitly direct read-only REST probes ==='
for u in 'https://gamma-api.polymarket.com/markets/keyset?limit=1' 'https://api.binance.com/api/v3/time' 'https://fapi.binance.com/fapi/v1/time'; do
  printf '\n%s\n' "$u"; curl --noproxy '*' --connect-timeout 4 --max-time 8 -sS -o /dev/null -w 'http=%{http_code} bytes=%{size_download} total_s=%{time_total}\n' "$u"; printf 'exit=%s\n' "$?"
done
printf '%s\n' '=== explicit authorization needed for existing proxy route; no config lookup ==='
REMOTE

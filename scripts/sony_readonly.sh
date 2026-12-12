#!/usr/bin/env bash
# Execute on the operator workstation. No sudo, credential reads or service changes.
set -eu
host=$(ssh -o BatchMode=yes -o StrictHostKeyChecking=yes kk-cf hostname)
echo "$host"
test "$host" = kk
ssh -o StrictHostKeyChecking=yes -o BatchMode=yes -o ConnectTimeout=12 kk-cf 'bash -s' <<'REMOTE'
set -u
export LC_ALL=C
date -u; hostname; uname -sr; lscpu | grep -E '^CPU\(s\):|^Model name:'; free -b; uptime
df -B1 "$HOME" /mnt/data; python3 --version
timedatectl show -p NTPSynchronized -p NTP 2>&1 || true
if command -v chronyc >/dev/null; then chronyc tracking; fi
for layer in --system --user; do
  printf 'Service scope %s\n' "$layer"
  systemctl "$layer" list-units --type=service --all --no-legend --no-pager --plain | grep -Ei 'hermes|bot[-_ ]?[12]|polymarket' || echo 'no matches; verify actual unit names'
done
if command -v ip >/dev/null; then ip -br link | awk '{print $1,$2}'; fi
python3 - <<'PY'
import urllib.request,urllib.parse
for scheme,value in urllib.request.getproxies().items():
    target=urllib.parse.urlsplit(value)
    print('configured proxy',scheme,'set' if scheme=='no' else (target.scheme,'host set' if target.hostname else 'unknown'))
PY
for h in gamma-api.polymarket.com clob.polymarket.com ws-subscriptions-clob.polymarket.com stream.binance.com fstream.binance.com api.binance.com fapi.binance.com ws-live-v2.polymarket.com api.dataengine.chain.link; do
  if timeout 5 getent ahosts "$h" >/dev/null; then echo "$h DNS OK"; else echo "$h DNS unavailable"; fi
done
for u in 'https://gamma-api.polymarket.com/markets/keyset?limit=1'; do
  printf '%s ' "$u"; curl --connect-timeout 4 --max-time 8 -sS -o /dev/null -w 'http=%{http_code} bytes=%{size_download} total_s=%{time_total}\n' "$u"
done
for p in /mnt/data/kk/polymarket_arb_bot2/m1-* "$HOME"/polymarket_arb_bot2/m1-*; do
  if [ -d "$p" ]; then
    realpath "$p"; df -B1 "$p"
    find "$p" -maxdepth 5 -type f -name 'seg_*.jsonl.gz' -print -quit
  fi
done
REMOTE

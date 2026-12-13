#!/usr/bin/env bash
# New, private sibling of the existing projects on Sony's data disk.
set -euo pipefail
cd "$(dirname "$0")/.."
remote=(ssh -o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=12 kk-cf)
bash scripts/sony_readonly.sh
dest=$("${remote[@]}" 'set -eu; test "$(hostname)" = kk; umask 077
cd /mnt/data/kk; test "$PWD" = "$(pwd -P)"
test "$(df -B1 --output=avail . | tail -1)" -gt 34359738368
mktemp -d /mnt/data/kk/m2-review.XXXXXXXX')
[[ "$dest" =~ ^/mnt/data/kk/m2-review\.[a-zA-Z0-9]{8}$ ]]
echo "Separate remote directory $dest"
git rev-parse HEAD
git archive HEAD | "${remote[@]}" "cd $dest && tar -xf -"
envcmd=''
if [[ -n "${M2_WHEELS:-}" ]]; then
  (cd "$M2_WHEELS" && COPYFILE_DISABLE=1 tar --no-xattrs -cf - ./*.whl) | "${remote[@]}" "cd $dest && mkdir wheels && tar -C wheels -xf -"
  envcmd='PIP_NO_INDEX=1 PIP_FIND_LINKS=wheels'
fi
"${remote[@]}" "cd $dest && mkdir -m 700 data diagnostics && $envcmd PIP_NO_CACHE_DIR=1 bash scripts/bootstrap.sh"
echo "Prepared only. No recorder or unit started. Directory $dest"

#!/usr/bin/env bash
# Workstation only. The only remote write target is a newly allocated private M2 directory.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/sony_readonly.sh
dest=$(ssh -o BatchMode=yes kk-cf 'set -eu; umask 077; cd "$HOME"; mktemp -d m2-review.XXXXXXXX')
[[ "$dest" =~ ^m2-review\.[a-zA-Z0-9]{8}$ ]]
echo "Separate remote directory ~/$dest"
git archive HEAD | ssh -o BatchMode=yes kk-cf "cd ~/$dest && tar -xf -"
ssh -o BatchMode=yes kk-cf "cd ~/$dest && mkdir -m 700 data diagnostics && bash scripts/bootstrap.sh"
printf 'Prepared only. No recorder or unit started. Directory ~/%s\n' "$dest"

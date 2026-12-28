#!/bin/sh
set -eu
engine_dir="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)/vendor/pms-price-engine"
revision=f7c6ccb33f932273c257991885ff7586e62909a3
if [ ! -d "$engine_dir/.git" ]; then
  mkdir -p "$(dirname "$engine_dir")"
  git clone https://github.com/moradabaz/pms-price-engine.git "$engine_dir"
fi
if [ -n "$(git -C "$engine_dir" status --porcelain)" ]; then
  echo 'The price engine checkout has local changes; refusing to overwrite them.' >&2
  exit 1
fi
git -C "$engine_dir" checkout --detach "$revision"

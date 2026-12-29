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
lock_file="$(dirname "$engine_dir")/../infra/engine/uv.lock"
if [ -e "$engine_dir/uv.lock" ] && ! cmp -s "$lock_file" "$engine_dir/uv.lock"; then
  echo 'The price engine checkout contains a different uv.lock; refusing to overwrite it.' >&2
  exit 1
fi
cp "$lock_file" "$engine_dir/uv.lock"

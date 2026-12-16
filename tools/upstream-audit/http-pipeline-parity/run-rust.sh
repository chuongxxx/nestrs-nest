#!/usr/bin/env bash
# Use a clean two-package workspace without the optional ecosystem repositories.
# Pass a matching macros checkout, then any cargo test arguments.
set -euo pipefail
here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
core="$(cd -- "$here/../../.." && pwd)"
macros="$(cd -- "${1:-$core/../nestrs-nest-macros}" && pwd)"
if (($#)); then shift; fi
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
mkdir -p "$scratch/nestrs-nest/packages" "$scratch/nestrs-nest-macros"
cp -R "$core/packages/core" "$core/packages/common" "$scratch/nestrs-nest/packages/"
# Use the current contents of the macros checkout without copying its Git data
# or build caches; the lock records the supported paired dependency versions.
git -C "$macros" ls-files -z | tar -C "$macros" --null -T - -cf - |
    tar -xf - -C "$scratch/nestrs-nest-macros"
printf '[workspace]\nresolver = "3"\nmembers = ["packages/core", "packages/common"]\n' \
    > "$scratch/nestrs-nest/Cargo.toml"
cp "$here/Cargo.lock" "$scratch/nestrs-nest/Cargo.lock"
cargo +1.90.0 test --manifest-path "$scratch/nestrs-nest/Cargo.toml" --locked --no-fail-fast "$@"

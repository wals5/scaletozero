#!/usr/bin/env bash
# Requires a native x86-64 Linux toolchain, flex, bison, m4, bc and libelf-dev.
set -euo pipefail
cd "$(dirname "$0")/../.."
repo=$PWD
mkdir -p bin/vm
version=6.12.60
digest=a63096b2147411d683cecbf87622bb2ff4885bac2b3641d3d4f10250c89cdcf8
work=${STZ_KERNEL_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/scaletozero/linux-$version}
mkdir -p "$work"
cd "$work"
export LC_ALL=C ARCH=x86_64
export KBUILD_BUILD_USER=builder KBUILD_BUILD_HOST=scaletozero KBUILD_BUILD_VERSION=1
export KBUILD_BUILD_TIMESTAMP='2025-12-01 00:00:00 UTC'
export KCONFIG_ALLCONFIG="$repo/vm/guest/kernel.config"

# Optional tool bootstrap for a Debian 13 build host without root access.
if [[ ${STZ_DEBIAN_TOOLS:-0} == 1 ]]; then
    source "$repo/vm/guest/debian-tools.sh"
fi

archive=linux-$version.tar.xz
if [[ ! -f $archive ]]; then
    curl -fsSL --retry 3 "https://cdn.kernel.org/pub/linux/kernel/v6.x/$archive" -o "$archive.tmp"
    mv "$archive.tmp" "$archive"
fi
echo "$digest  $archive" | sha256sum -c -
if [[ ! -d linux-$version ]]; then
    src=$(mktemp -d)
    trap 'rm -rf "$src"' EXIT
    tar -xJf "$archive" -C "$src"
    mv "$src/linux-$version" .
fi
make -C "linux-$version" O="$PWD/build" allnoconfig
missing=$(comm -23 <(grep '^CONFIG_' "$KCONFIG_ALLCONFIG" | sort) <(sort build/.config))
if [[ -n $missing ]]; then
    printf 'Unsatisfied guest kernel options:\n%s\n' "$missing" >&2
    exit 1
fi
make -C "linux-$version" O="$PWD/build" -j"${JOBS:-4}" bzImage
install -m 0644 build/arch/x86/boot/bzImage "$repo/bin/vm/bzImage.tmp"
mv "$repo/bin/vm/bzImage.tmp" "$repo/bin/vm/bzImage"

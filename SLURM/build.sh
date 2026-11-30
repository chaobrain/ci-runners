#!/usr/bin/env bash
# Build the supplied Slurm release for a private controller installation.
# Usage: bash build.sh --prefix PATH [--jobs N] [--deps-prefix PATH]
# --deps-prefix is optional and contains user-provided headers, libraries and
# tools (for example usr/ from Debian packages extracted with dpkg-deb -x).
# No system packages, services, or configuration files are installed.
set -euo pipefail

here="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
version=26.11.0
archive="$here/slurm-${version}.tar.bz2"
if [[ ! -f "$archive" ]]; then
    archive="$here/../vendor/slurm-${version}.tar.bz2"
fi
prefix=""
deps=""
jobs=8
usage() {
    echo "Usage: bash build.sh --prefix PATH [--jobs N] [--deps-prefix PATH]"
}
while (($#)); do
    case "$1" in
        --prefix) prefix="${2:?Missing --prefix value}"; shift 2 ;;
        --jobs) jobs="${2:?Missing --jobs value}"; shift 2 ;;
        --deps-prefix) deps="${2:?Missing --deps-prefix value}"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done
if [[ -z "$prefix" || ! "$jobs" =~ ^[1-9][0-9]*$ ]]; then
    usage >&2
    exit 2
fi

prefix="$(realpath -m -- "$prefix")"
if [[ -n "$deps" ]]; then
    deps="$(realpath -- "$deps")"
fi
(
    cd "$(dirname -- "$archive")"
    sha256sum -c "$here/SHA256SUMS"
)
mkdir -p -- "$prefix/lib"
work="$(mktemp -d "${TMPDIR:-/tmp}/slurm-${version}-source.XXXXXXXX")"
cleanup() {
    status=$?
    if ((status == 0)); then
        python3 -c 'import shutil, sys; shutil.rmtree(sys.argv[1])' "$work"
    else
        echo "Build failed; source and logs retained at $work" >&2
    fi
}
trap cleanup EXIT
tar -xjf "$archive" -C "$work"
cd "$work/slurm-${version}"

# Slurm needs libjwt 1.x/2.x and json-c for auth/slurm. The caller can
# supply those development files without modifying /usr. Use a fixed RPATH
# in the final installation, never a temporary dependency extraction path.
# Use transitive DT_RPATH so libjwt's user-provided libjansson also resolves
# from the installed prefix (DT_RUNPATH would only cover direct dependencies).
export LDFLAGS="-Wl,--disable-new-dtags -Wl,-rpath,$prefix/lib ${LDFLAGS:-}"
jwt_arg=yes
json_arg=yes
if [[ -n "$deps" ]]; then
    export CPPFLAGS="-I$deps/include ${CPPFLAGS:-}"
    export PATH="$deps/bin:$PATH"
    multiarch="$(cc -print-multiarch)"
    for directory in "$deps/lib" "$deps/lib64" "$deps/lib/$multiarch"; do
        [[ -d "$directory" ]] || continue
        export LDFLAGS="-L$directory $LDFLAGS"
        export LD_LIBRARY_PATH="$directory${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
        if [[ -d "$directory/pkgconfig" ]]; then
            export PKG_CONFIG_PATH="$directory/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
        fi
    done
    # The required user-supplied authentication/JSON runtime libraries are
    # kept in the final prefix. Copy the files and use relative SONAME links
    # so none of them refer to the dependency staging directory.
    for directory in "$deps/lib" "$deps/lib64" "$deps/lib/$multiarch"; do
        [[ -d "$directory" ]] || continue
        for library in "$directory"/libjwt.so.* "$directory"/libjson-c.so.* "$directory"/libjansson.so.*; do
            [[ -f "$library" ]] || continue
            cp -L -- "$library" "$prefix/lib/"
            soname="$(objdump -p "$library" | awk '$1 == "SONAME" {print $2}')"
            if [[ -n "$soname" && "$soname" != "$(basename -- "$library")" ]]; then
                ln -sfn -- "$(basename -- "$library")" "$prefix/lib/$soname"
            fi
        done
    done
    json_arg="$deps"
fi

echo "Configuring Slurm $version in $work (installation: $prefix)"
./configure \
    --prefix="$prefix" --sysconfdir="$prefix/etc" --libdir="$prefix/lib" \
    --without-rpath --with-jwt="$jwt_arg" --with-json="$json_arg" \
    --without-munge --without-nvml --without-pmix --without-mysql_config \
    --without-hdf5 --with-systemdsystemunitdir=no \
    >"$work/configure.log" 2>&1 || { tail -n 60 "$work/configure.log" >&2; exit 1; }

echo "Building (parallel jobs: $jobs); log: $work/build.log"
make -j "$jobs" >"$work/build.log" 2>&1 || { tail -n 60 "$work/build.log" >&2; exit 1; }
echo "Installing into $prefix"
make install >"$work/install.log" 2>&1 || { tail -n 60 "$work/install.log" >&2; exit 1; }

# Check exactly the components used by the private controller and submitter.
required=()
for binary in sbin/slurmctld sbin/sackd bin/sbatch bin/squeue bin/scontrol bin/scancel; do
    [[ -x "$prefix/$binary" ]] || { echo "Missing $binary" >&2; exit 1; }
    required+=("$prefix/$binary")
done
# cred/slurm is supplied by the auth/slurm plugin in this release.
for plugin in auth_slurm serializer_json select_cons_tres gres_gpu; do
    [[ -f "$prefix/lib/slurm/$plugin.so" ]] || { echo "Missing $plugin.so" >&2; exit 1; }
    required+=("$prefix/lib/slurm/$plugin.so")
done
for target in "${required[@]}"; do
    linked="$(env -u LD_LIBRARY_PATH ldd "$target")"
    if [[ "$linked" == *"not found"* || "$linked" == *"$work"* ]] ||
       [[ -n "$deps" && "$linked" == *"$deps"* ]]; then
        echo "Unresolved or staging-directory dependency: $target" >&2
        echo "$linked" >&2
        exit 1
    fi
done
mkdir -p "$prefix/build-logs"
cp "$work/configure.log" "$work/build.log" "$work/install.log" "$prefix/build-logs/"
env -u LD_LIBRARY_PATH "$prefix/bin/scontrol" --version
echo "Build complete: $prefix"

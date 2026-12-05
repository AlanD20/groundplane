#!/bin/sh
set -eu

# Read the full installer before performing any work when piped into sh.
install_cli() {
    if [ "$(uname -s)" != Linux ]; then
        echo "Groundplane CLI is available for Linux." >&2
        return 1
    fi
    case "$(uname -m)" in
        x86_64) arch=amd64 ;;
        aarch64|arm64) arch=arm64 ;;
        *) echo "Unsupported CPU architecture." >&2; return 1 ;;
    esac

    version=0.0.2
    archive="groundplane-cli-$version-linux-$arch.tar.gz"
    url="https://github.com/AlanD20/groundplane/releases/download/cli/v$version/$archive"
    destination="$PWD"
    work=$(mktemp -d)
    trap 'rm -rf -- "$work"' EXIT

    cd "$work"
    curl -fsSL "$url" -o "$archive"
    curl -fsSL "$url.sha256" -o "$archive.sha256"
    read -r checksum filename < "$archive.sha256"
    if [ "$filename" != "$archive" ]; then
        echo "Checksum file does not match the CLI archive." >&2
        return 1
    fi
    printf '%s  %s\n' "$checksum" "$archive" | sha256sum --check --strict
    tar --keep-old-files -xzf "$archive" -C "$destination"
    printf 'Groundplane CLI v%s is ready. Run ./groundplane version.\n' "$version"
}

install_cli

#!/bin/sh
set -eu

latest_version() {
    api="https://api.github.com/repos/AlanD20/groundplane/releases"
    page=1
    while :; do
        curl -fsSL "$api?per_page=100&page=$page" -o releases.json || return 1
        count=$(jq -e 'if type == "array" then length else error("Expected a release list") end' releases.json) || return 1
        jq -r '.[] | select(.draft == false and .prerelease == false)
            | .tag_name | select(test("^cli/v[0-9]+[.][0-9]+[.][0-9]+$"))
            | ltrimstr("cli/v")' releases.json >> versions || return 1
        if [ "$count" -lt 100 ]; then
            break
        fi
        page=$((page + 1))
    done
    sort -V versions | tail -n 1
}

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

    for dependency in jq flock; do
        if ! command -v "$dependency" >/dev/null 2>&1; then
            printf 'Install %s and rerun the Groundplane CLI installer.\n' "$dependency" >&2
            return 1
        fi
    done

    destination="$PWD"
    binary="$destination/groundplane"
    work=$(mktemp -d "$destination/.groundplane-cli.XXXXXXXX")
    trap 'rm -rf -- "$work"' EXIT

    cd "$work"
    version=$(latest_version) || return 1
    if [ -z "$version" ]; then
        echo "No published stable Groundplane CLI release was found." >&2
        return 1
    fi

    # Serialize installers targeting the same directory without a lock file.
    exec 9< "$destination"
    flock 9
    if [ -e "$binary" ] || [ -L "$binary" ]; then
        if [ ! -f "$binary" ] || [ -L "$binary" ] || [ ! -x "$binary" ]; then
            echo "Existing ./groundplane is not a regular executable." >&2
            return 1
        fi
        installed=$("$binary" version) || return 1
        current=$(printf '%s\n' "$installed" | sed -nE 's#^groundplane (controller/|cli/)?v([0-9]+[.][0-9]+[.][0-9]+)$#\2#p')
        if [ -z "$current" ]; then
            echo "Could not identify the version of ./groundplane." >&2
            return 1
        fi
        if [ "$(printf '%s\n' "$current" "$version" | sort -V | tail -n 1)" = "$current" ]; then
            printf 'Groundplane CLI v%s is already up to date.\n' "$current"
            return 0
        fi
        printf 'Upgrading Groundplane CLI from v%s to v%s.\n' "$current" "$version"
    fi

    archive="groundplane-cli-$version-linux-$arch.tar.gz"
    url="https://github.com/AlanD20/groundplane/releases/download/cli/v$version/$archive"
    curl -fsSL "$url" -o "$archive"
    curl -fsSL "$url.sha256" -o "$archive.sha256"
    read -r checksum filename < "$archive.sha256"
    if [ "$filename" != "$archive" ]; then
        echo "Checksum file does not match the CLI archive." >&2
        return 1
    fi
    printf '%s  %s\n' "$checksum" "$archive" | sha256sum --check --strict
    tar -xzf "$archive" groundplane
    test -f groundplane && test ! -L groundplane && test -x groundplane || return 1
    mv -fT -- groundplane "$binary"
    printf 'Groundplane CLI v%s is ready. Run ./groundplane version.\n' "$version"
}

install_cli

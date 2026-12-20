#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
# shellcheck source=scripts/repo-env.sh
source "$script_dir/repo-env.sh"
repo_env_init
cd "$GROUNDPLANE_REPO_ROOT"

usage() {
  printf 'usage: bash scripts/build-mysql84-tools.sh --image REPOSITORY:TAG [--input-dir DIRECTORY]\n' >&2
  printf 'Offline input filenames are mysql-key.asc, shell.rpm, systemd-libs.rpm and locale-en.rpm.\n' >&2
}

image=
input_dir=
while (($#)); do
  case "$1" in
    --image) [[ $# -ge 2 && -z "$image" ]] || { usage; exit 2; }; image=$2; shift 2 ;;
    --input-dir) [[ $# -ge 2 && -z "$input_dir" ]] || { usage; exit 2; }; input_dir=$2; shift 2 ;;
    *) usage; exit 2 ;;
  esac
done
[[ "$image" =~ ^[a-z0-9][a-z0-9._:/-]*:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ && "$image" != *@* ]] || { usage; exit 2; }
case "$(uname -sm)" in
  'Linux x86_64') arch=amd64; rpm_arch=x86_64 ;;
  'Linux aarch64') arch=arm64; rpm_arch=aarch64 ;;
  *) printf 'build the toolbox natively on Linux amd64 or arm64\n' >&2; exit 2 ;;
esac

build_context=$(mktemp -d "$GROUNDPLANE_REPO_ROOT/.tmp/mysql84-tools-build.XXXXXXXX")
trap 'rm -rf -- "$build_context"' EXIT
if [[ -n "$input_dir" ]]; then
  for name in mysql-key.asc shell.rpm systemd-libs.rpm locale-en.rpm; do
    install -m 600 -- "$input_dir/$name" "$build_context/$name"
  done
else
  curl_options=(--fail --silent --show-error --location --proto '=https' --proto-redir '=https' --retry 2 --max-time 240)
  curl "${curl_options[@]}" --output "$build_context/mysql-key.asc" 'https://repo.mysql.com/RPM-GPG-KEY-mysql-2025'
  curl "${curl_options[@]}" --output "$build_context/shell.rpm" \
    "https://repo.mysql.com/yum/mysql-tools-8.4-community/el/9/$rpm_arch/mysql-shell-8.4.10-1.el9.$rpm_arch.rpm"
  curl "${curl_options[@]}" --output "$build_context/systemd-libs.rpm" \
    "https://yum.oracle.com/repo/OracleLinux/OL9/baseos/latest/$rpm_arch/getPackage/systemd-libs-252-79.0.1.el9_9.1.$rpm_arch.rpm"
  curl "${curl_options[@]}" --output "$build_context/locale-en.rpm" \
    "https://yum.oracle.com/repo/OracleLinux/OL9/baseos/latest/$rpm_arch/getPackage/glibc-langpack-en-2.34-290.0.1.el9_9.$rpm_arch.rpm"
fi

docker build --platform "linux/$arch" --network none --file "$GROUNDPLANE_REPO_ROOT/Dockerfile.mysql84-tools" \
  --build-arg "TARGETARCH=$arch" --tag "$image" "$build_context"
docker run --rm --network none --read-only --cap-drop ALL --security-opt no-new-privileges \
  --tmpfs /run/gp-mysql:rw,noexec,nosuid,nodev,size=16m,mode=0700,uid=65532,gid=65532 \
  --env HOME=/run/gp-mysql --env MYSQLSH_USER_CONFIG_HOME=/run/gp-mysql --env TMPDIR=/run/gp-mysql \
  "$image" --no-defaults --version | grep -E '^(/usr/bin/)?mysqlsh[[:space:]]+Ver[[:space:]]+8\.4\.10([[:space:]]|$)'
docker image inspect --format '{{.Id}}' "$image"

#!/usr/bin/env bash
# Install only the fixed report generator, after checking the release asset SHA-256.
set -euo pipefail
umask 077
version=2.34.1
digest=df13c5883429edd5041a24d6d072a8944e65274d1d76a441fd45d2585511349a
project=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
tools_dir="$project/.runs/tools"
destination="$tools_dir/allure-$version"
mkdir -p "$tools_dir"
if [[ -e "$destination" || -L "$destination" ]]; then
    printf 'Allure destination already exists: %s\n' "$destination" >&2
    exit 1
fi
temporary=$(mktemp -d "$tools_dir/.install-XXXXXX")
trap 'rm -rf -- "$temporary"' EXIT
archive="$temporary/allure-$version.tgz"
curl --fail --silent --show-error --location --max-time 180 \
    "https://github.com/allure-framework/allure2/releases/download/$version/allure-$version.tgz" \
    -o "$archive"
python3.12 - "$archive" "$digest" <<'PY'
import hashlib
import sys

with open(sys.argv[1], "rb") as archive:
    actual = hashlib.file_digest(archive, "sha256").hexdigest()
if actual != sys.argv[2]:
    raise SystemExit("allure_archive_digest_mismatch")
PY
tar -xzf "$archive" -C "$temporary"
mv -- "$temporary/allure-$version" "$destination"
printf 'allure=%s; sha256=%s\n' "$version" "$digest"

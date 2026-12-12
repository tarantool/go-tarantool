#!/usr/bin/env bash
# Keep the Tarantool installed by Homebrew or supplied as a build artifact.
set -euo pipefail

version=$(tarantool --version)
version=${version%%$'\n'*}
echo "$version"
case "$RUNNER_OS/$RUNNER_ARCH/$version" in
    Linux/X64/"Tarantool "[12].*)
        archive=tt-2.16.0-linux-amd64.tar.gz
        sha256=8595019fad12bd0c88542c91b56d1b1754f69d1349ce2fe79c4ac9833894eeac
        ;;
    Linux/X64/"Tarantool 3."*)
        archive=tt-3.0.0-linux-amd64.tar.gz
        sha256=5412b9fb1ceeafed478c90d0f877518366c4e149de762f0438adde0e59eae675
        ;;
    macOS/ARM64/"Tarantool 3."*)
        archive=tt-3.0.0-darwin-arm64.tar.gz
        sha256=d801440e758a16e1075ec5fea6e8eb725a6763063494daf4ffd1e392f9961415
        ;;
    *)
        echo "No tt archive for $RUNNER_OS/$RUNNER_ARCH and $version" >&2
        exit 1
        ;;
esac

dir=$(mktemp -d "$RUNNER_TEMP/tt.XXXXXXXX")
cd "$dir"
release=${archive#tt-}
curl -fsSL --retry 3 -o "$archive" \
    "https://github.com/tarantool/tt/releases/download/v${release%%-*}/$archive"
echo "$sha256  $archive" | shasum -a 256 -c -
tar -xzf "$archive" tt
./tt version
echo "$PWD" >> "$GITHUB_PATH"

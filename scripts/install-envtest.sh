#!/bin/sh
set -e

# The envtest version and SHAs can be found here: https://raw.githubusercontent.com/kubernetes-sigs/controller-tools/HEAD/envtest-releases.yaml

ENVTEST_VERSION=v1.38.0
ENVTEST_SUM_linux_amd64=ee813fab60c2e8bcfbabf09a725f7078738fcacecefb1fb2e2e5a50799631311ee17503830f502033fc345098023c7d492420332898d573667e68417073a17c9
ENVTEST_SUM_linux_arm64=ca9ed43ac0d1d8eac0cb7f88b582c0fcc5580845c6ae64b23dd5a04e20e588950182c902f004a2a23d52e55c2948962f36cd2b898b1ae7c00cd9489c8c8f7721
ENVTEST_SUM_darwin_amd64=ff557edce4d782b0abdff6537c2f236be762ee28c2c7b61c8db45567f16556e5a1d3caaf37769be8c9d23d7d98e29e91d85d7b346d3640f203d9639034cb3083
ENVTEST_SUM_darwin_arm64=5b44d798b84c05793e8bf805876dbbe959de8a2ce843b1ff42e6ae1f0dd756d3e41abd84838f94f83d28f1a95f353ac4ad4ac399116abd0ab7308e05a7cbb31b

CLIENT_GO_MINOR=$(go mod graph | grep ' k8s.io/client-go@' | head -n1 | cut -d@ -f2 | cut -d '.' -f 2)
ENVTEST_MINOR=$(echo "$ENVTEST_VERSION" | cut -d '.' -f 2)

if [ "$CLIENT_GO_MINOR" != "$ENVTEST_MINOR" ]; then
    echo "k8s.io/client-go minor version ($CLIENT_GO_MINOR) does not match envtest minor version ($ENVTEST_MINOR)" >&2
    exit 1
fi

OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m | sed -e 's/x86_64/amd64/' -e 's/aarch64/arm64/')

eval "ENVTEST_SUM=\$ENVTEST_SUM_${OS}_${ARCH}"

if [ -z "$ENVTEST_SUM" ]; then
    echo "Unsupported platform: ${OS}-${ARCH}" >&2
    exit 1
fi

TARBALL="envtest-${ENVTEST_VERSION}-${OS}-${ARCH}.tar.gz"
URL="https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-${ENVTEST_VERSION}/${TARBALL}"
DEST="/tmp/${TARBALL}"

SEMVER=${ENVTEST_VERSION#v}

if ! go tool -modfile gotools/setup-envtest/go.mod setup-envtest list -i | grep -q "v${SEMVER}"; then
    curl -sL -o "$DEST" "$URL"

    if command -v sha512sum >/dev/null 2>&1; then
        ACTUAL_SUM=$(sha512sum "$DEST" | awk '{print $1}')
    elif command -v shasum >/dev/null 2>&1; then
        ACTUAL_SUM=$(shasum -a 512 "$DEST" | awk '{print $1}')
    else
        echo "No SHA-512 checksum tool found (need sha512sum or shasum)" >&2
        exit 1
    fi

    if [ "$ACTUAL_SUM" != "$ENVTEST_SUM" ]; then
        echo "Checksum verification failed for ${DEST}" >&2
        exit 1
    fi

    cat "$DEST" | go tool -modfile gotools/setup-envtest/go.mod setup-envtest sideload "${SEMVER}" > /dev/null
fi

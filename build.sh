
#!/usr/bin/env bash

set -euo pipefail

RELEASE_MODE="DEV"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --release-mode)
            if [[ $# -lt 2 ]]; then
                echo "Error: --release-mode requires DEV or RELEASE"
                exit 1
            fi
            RELEASE_MODE="${2^^}"
            shift 2
            ;;
        --help|-h)
            echo "Usage: $0 [--release-mode DEV|RELEASE]"
            exit 0
            ;;
        *)
            echo "Unknown argument: $1"
            echo "Usage: $0 [--release-mode DEV|RELEASE]"
            exit 1
            ;;
    esac
done

case "$RELEASE_MODE" in
    DEV)
        PRESET="local"
        ;;
    RELEASE)
        PRESET="release"
        ;;
    *)
        echo "Error: Invalid release mode '$RELEASE_MODE'. Use DEV or RELEASE."
        exit 1
        ;;
esac

echo ".............................."
echo "Build mode: $RELEASE_MODE"
echo "CMake preset: $PRESET"
echo ".............................."
echo ""

rm -rf build

cmake --preset "$PRESET"
cmake --build --preset "$PRESET"

echo "Build completed successfully!"

#!/usr/bin/env bash
# opus2webm.sh - Wrap an Opus audio file in a WebM container with a solid
# black 1280x720 video track, ready for YouTube upload.
#
# Usage: ./opus2webm.sh input.opus [output.webm]

set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: $0 input.opus [output.webm]" >&2
    exit 1
fi

input="$1"
output="${2:-${input%.*}.webm}"

if ! command -v ffmpeg >/dev/null 2>&1; then
    echo "Error: ffmpeg is not installed or not in PATH." >&2
    exit 1
fi

if [[ ! -f "$input" ]]; then
    echo "Error: input file '$input' not found." >&2
    exit 1
fi

# Low frame rate keeps the file tiny; the picture never changes anyway.
fps=5

ffmpeg -hide_banner -y \
    -f lavfi -i "color=c=black:s=1280x720:r=${fps}" \
    -i "$input" \
    -map 0:v -map 1:a \
    -c:v libvpx-vp9 -b:v 0 -crf 45 -pix_fmt yuv420p -g $((fps * 2)) \
    -row-mt 1 -deadline good -cpu-used 4 \
    -c:a copy \
    -shortest \
    "$output"

echo "Done: $output"

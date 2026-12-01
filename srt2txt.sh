#!/usr/bin/env bash
# srt2txt.sh - convert one or more .srt subtitle files into plain .txt
# Usage: ./srt2txt.sh file1.srt file2.srt ...
# Tip: type "./srt2txt.sh " in the terminal, then drag & drop your .srt files
#      into the terminal window and press Enter.

if [ "$#" -eq 0 ]; then
  echo "Drag and drop one or more .srt files onto this window after the script name."
  exit 1
fi

for f in "$@"; do
  if [[ "${f,,}" != *.srt ]]; then
    echo "Skipping (not an .srt file): $f"
    continue
  fi

  out="${f%.*}.txt"

  # Remove Windows line endings, drop the number + timestamp lines of each
  # subtitle block, strip HTML tags like <i>, and keep only the spoken text.
  tr -d '\r' < "$f" \
    | awk 'BEGIN { RS=""; FS="\n" } { for (i = 3; i <= NF; i++) print $i }' \
    | sed 's/<[^>]*>//g' \
    > "$out"

  echo "Created: $out"
done

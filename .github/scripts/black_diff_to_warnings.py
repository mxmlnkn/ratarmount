#!/usr/bin/env python3
import re
import sys
from pathlib import Path

currentFile = None
for line in Path(sys.argv[1]).read_text(encoding='utf-8', errors='replace').splitlines():
    if line.startswith('+++ '):
        currentFile = line[4:].split('\t', 1)[0]
        continue
    match = re.match(r'^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@', line)
    if match and currentFile:
        print(f"{currentFile}:{match.group(1)}: Black would reformat this hunk")

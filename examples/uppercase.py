"""Stream binary stdin to stdout, uppercasing ASCII letters."""

import sys

while chunk := sys.stdin.buffer.read(64 * 1024):
    sys.stdout.buffer.write(chunk.upper())

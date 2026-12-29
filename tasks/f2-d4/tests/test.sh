#!/usr/bin/env bash
# Grade a submission or the bundled reference with the local grader image.
exec "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/../../../grader/grade" --task F2-D4 "$@"

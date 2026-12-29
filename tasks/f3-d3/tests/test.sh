#!/usr/bin/env bash
# Grade a submission or the bundled reference with the pinned image by default.
exec "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)/../../../grader/grade" --task F3-D3 "$@"

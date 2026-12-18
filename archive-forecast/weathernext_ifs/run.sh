#!/bin/bash
# Copyright (c) 2026 INFISYS INC

# [config_path] [weights_path]
# ./run.sh "/root/_git/FEWS-Archive/archive-forecast/weathernext_ifs/config/posix.xml" "/root/_git/FEWS-Archive/archive-forecast/weathernext_ifs/weights"

set -e

d=$( dirname "$0" )

if [ ! -f "$d/.installed" ]; then
    "$d/python/bin/python" -m pip install --no-warn-script-location --root-user-action ignore --no-build-isolation --only-binary=:all: setuptools
    "$d/python/bin/python" -m pip install --no-warn-script-location --root-user-action ignore --no-build-isolation --only-binary=:all: -r "$d/requirements.txt"
    touch "$d/.installed"
fi

export XLA_PYTHON_CLIENT_PREALLOCATE=false
export XLA_PYTHON_CLIENT_ALLOCATOR=platform

export ECCODES_DIR="$( cd "$d" && pwd )/eccodes"
export ECCODES_DEFINITION_PATH="$ECCODES_DIR/share/eccodes/definitions"
export ECCODES_SAMPLES_PATH="$ECCODES_DIR/share/eccodes/samples"
export FINDLIBS_DISABLE_PACKAGE=yes

"$d/python/bin/python" -m weathernext_ifs --config_path "$1" --weights_path "$2"

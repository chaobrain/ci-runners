#!/bin/sh
# The arguments are the executor's Python interpreter, program and manifest.
# Keep the worker and its command within Slurm's allocation.
exec "$@"

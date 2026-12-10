"""Suite-wide test setup."""

from __future__ import annotations

import os

# CI sets FORCE_COLOR (for readable logs); Rich would then put ANSI codes into the CLI output
# that tests match on, in-process and in the `orx` subprocesses they start.
for _var in ("FORCE_COLOR", "TTY_COMPATIBLE", "TTY_INTERACTIVE"):
    os.environ.pop(_var, None)

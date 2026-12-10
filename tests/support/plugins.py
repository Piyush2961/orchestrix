"""Misbehaving plugins for executor/worker tests, loaded via ``ORX_EXTRA_PLUGINS``."""

from __future__ import annotations

import os
import signal
import sys
import time

from pydantic import BaseModel

from orchestrix.plugins.base import BasePlugin, PluginOutcome


class Empty(BaseModel):
    pass


class HangPlugin(BasePlugin[Empty]):
    """Hangs in Python code, ignoring its timeout: only the executor can stop it."""

    name = "test_hang"
    ParamsModel = Empty

    def run(self, params: Empty) -> PluginOutcome:
        print("about to hang", flush=True)
        time.sleep(3600)
        return PluginOutcome(status="passed")


class ExitPlugin(BasePlugin[Empty]):
    """Kills its own process without writing a result (simulates a hard crash)."""

    name = "test_exit"
    ParamsModel = Empty

    def run(self, params: Empty) -> PluginOutcome:
        print("crashing now", flush=True)
        os._exit(3)


class SignalPlugin(BasePlugin[Empty]):
    """Dies from SIGKILL, like an OOM kill (POSIX only)."""

    name = "test_signal"
    ParamsModel = Empty

    def run(self, params: Empty) -> PluginOutcome:
        if sys.platform != "win32":
            os.kill(os.getpid(), signal.SIGKILL)
        os._exit(9)


class PidPlugin(BasePlugin[Empty]):
    """Passes and reports which process ran it."""

    name = "test_pid"
    ParamsModel = Empty

    def run(self, params: Empty) -> PluginOutcome:
        return PluginOutcome(status="passed", metrics={"pid": float(os.getpid())})


EXTRA_PLUGINS = [
    f"{__name__}:{cls.__name__}" for cls in (HangPlugin, ExitPlugin, SignalPlugin, PidPlugin)
]

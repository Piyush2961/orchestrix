"""Tags describing what this machine can run, for ``orx worker --auto-tags``.

With ``sharding: by_tag`` a task goes to the stream of its first tag, and only workers started
with that tag read it. Auto-tags let a worker advertise itself without hand-written ``-t`` flags:

* the OS: ``windows``, ``linux`` or ``macos``;
* an accelerator ONNX Runtime can use here: ``directml``, ``cuda``, ``coreml``, ``qnn``,
  ``openvino``, ``rocm``, ``tensorrt`` (only with the ``onnx`` extra installed).

So a Windows machine with a DirectX 12 GPU and ``onnxruntime-directml`` consumes the
``windows`` and ``directml`` streams on top of the shared one.
"""

from __future__ import annotations

import platform

from orchestrix.plugins.onnx_benchmark import SHORT_NAMES

OS_TAGS = {"Windows": "windows", "Linux": "linux", "Darwin": "macos"}
#: Providers that are always there (CPU) or aren't a local accelerator (Azure) don't make tags.
NOT_ACCELERATORS = {"CPUExecutionProvider", "AzureExecutionProvider"}


def os_tag(system: str | None = None) -> str:
    system = system or platform.system()
    return OS_TAGS.get(system, system.lower())


def accelerator_tags(providers: list[str] | None = None) -> list[str]:
    if providers is None:
        try:
            import onnxruntime as ort
        except ImportError:
            return []
        providers = list(ort.get_available_providers())
    return [SHORT_NAMES[p] for p in providers if p in SHORT_NAMES and p not in NOT_ACCELERATORS]


def capability_tags() -> list[str]:
    return [os_tag(), *accelerator_tags()]

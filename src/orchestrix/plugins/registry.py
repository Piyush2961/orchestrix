"""Plugin registry + factory.

Plugins are discovered through the ``orchestrix.plugins`` entry-point group, so any installed
package can contribute one by declaring, in its own ``pyproject.toml``::

    [project.entry-points."orchestrix.plugins"]
    my_plugin = "my_pkg.plugins:MyPlugin"
"""

from __future__ import annotations

from importlib.metadata import entry_points
from typing import Any

from pydantic import ValidationError

from orchestrix.plugins.base import BasePlugin, PluginContext

ENTRY_POINT_GROUP = "orchestrix.plugins"

PluginClass = type[BasePlugin[Any]]


class UnknownPluginError(KeyError):
    def __init__(self, name: str, available: list[str]) -> None:
        super().__init__(name)
        self.name = name
        self.available = available

    def __str__(self) -> str:
        return f"unknown plugin {self.name!r}; available: {', '.join(self.available) or 'none'}"


class PluginRegistry:
    def __init__(self) -> None:
        self._plugins: dict[str, PluginClass] = {}
        self.load_errors: dict[str, str] = {}

    @classmethod
    def from_entry_points(cls) -> PluginRegistry:
        reg = cls()
        reg.load()
        return reg

    def load(self) -> None:
        """Import every plugin advertised under the entry-point group.

        A broken third-party plugin must not take down the whole worker, so import errors are
        recorded in ``load_errors`` instead of raised.
        """
        for ep in entry_points(group=ENTRY_POINT_GROUP):
            try:
                obj = ep.load()
                self.register(obj, name=ep.name)
            except Exception as exc:
                self.load_errors[ep.name] = f"{type(exc).__name__}: {exc}"

    def register(self, plugin_cls: object, *, name: str | None = None) -> None:
        if not (isinstance(plugin_cls, type) and issubclass(plugin_cls, BasePlugin)):
            raise TypeError(f"{plugin_cls!r} is not a BasePlugin subclass")
        key = name or plugin_cls.name
        existing = self._plugins.get(key)
        if existing is not None and existing is not plugin_cls:
            raise ValueError(f"plugin name {key!r} already registered by {existing.__qualname__}")
        self._plugins[key] = plugin_cls

    def names(self) -> list[str]:
        return sorted(self._plugins)

    def get(self, name: str) -> PluginClass:
        try:
            return self._plugins[name]
        except KeyError:
            raise UnknownPluginError(name, self.names()) from None

    def create(self, name: str, ctx: PluginContext) -> BasePlugin[Any]:
        return self.get(name)(ctx)

    def validate_params(self, name: str, params: dict[str, Any]) -> str | None:
        """Return an error message if ``params`` are invalid for plugin ``name``, else None."""
        try:
            self.get(name).parse_params(params)
        except UnknownPluginError as exc:
            return str(exc)
        except ValidationError as exc:
            return f"{name}: {exc}"
        return None

    def __contains__(self, name: object) -> bool:
        return name in self._plugins

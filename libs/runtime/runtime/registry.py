from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any

from config.settings import AppSettings
from langgraph.checkpoint.base import BaseCheckpointSaver

from runtime.errors import GraphNotFoundError, InvalidGraphFactoryError

GraphFactory = Callable[[BaseCheckpointSaver[Any]], Any]


def _load_factory(import_spec: str) -> GraphFactory:
    if ":" not in import_spec:
        raise InvalidGraphFactoryError(
            f"Invalid graph factory spec {import_spec!r}; expected 'module.path:factory_fn'"
        )
    module_path, attr_name = import_spec.split(":", 1)
    if not module_path.strip() or not attr_name.strip():
        raise InvalidGraphFactoryError(
            f"Invalid graph factory spec {import_spec!r}; module and attribute must be non-empty"
        )
    try:
        module = importlib.import_module(module_path)
    except Exception as exc:
        raise InvalidGraphFactoryError(
            f"Could not import module {module_path!r} for graph factory: {exc}"
        ) from exc

    factory = getattr(module, attr_name, None)
    if factory is None or not callable(factory):
        raise InvalidGraphFactoryError(
            f"Attribute {attr_name!r} in {module_path!r} is missing or not callable"
        )
    return factory  # type: ignore[no-any-return]


class GraphRegistry:
    """Registry mapping graph names to LangGraph compiled-graph factories."""

    def __init__(self) -> None:
        self._factories: dict[str, GraphFactory] = {}

    def register(
        self,
        name: str,
        factory: GraphFactory,
        *,
        overwrite: bool = False,
    ) -> None:
        key = name.strip()
        if not key or ":" in key:
            raise ValueError(
                "graph name must be a non-empty string without ':' characters"
            )
        if not callable(factory):
            raise TypeError("graph factory must be callable")
        if key in self._factories and not overwrite:
            raise ValueError(f"graph {key!r} is already registered")
        self._factories[key] = factory

    @classmethod
    def from_settings(cls, settings: AppSettings) -> GraphRegistry:
        registry = cls()
        for name, import_spec in settings.runtime.graphs.items():
            registry.register(name, _load_factory(import_spec))
        return registry

    def compile(self, name: str, checkpointer: BaseCheckpointSaver[Any]) -> Any:
        factory = self._factories.get(name)
        if factory is None:
            raise GraphNotFoundError(
                f"Graph {name!r} is not registered (available: {sorted(self._factories)})"
            )
        return factory(checkpointer)

    def names(self) -> tuple[str, ...]:
        return tuple(self._factories.keys())

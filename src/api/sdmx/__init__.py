"""SDMX REST API tools — structure, data, and vector data."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ...util.registry import ToolRegistry

__all__ = ["register_sdmx_tools"]


def register_sdmx_tools(registry: "ToolRegistry") -> None:
    """Load MCP tool definitions only when the server registers them."""
    from .sdmx_tools import register_sdmx_tools as register

    register(registry)

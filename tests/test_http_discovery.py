"""Contract tests for hosted discovery and retired export links."""

from collections.abc import Iterator
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

from src import server
from src.util.registry import ToolRegistry


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    """Drive the production HTTP app without binding a socket."""
    monkeypatch.setattr(server, "registry", ToolRegistry())
    monkeypatch.setenv("RENDER_BASE_URL", "https://mcp-statcan.com")
    with patch("uvicorn.run") as run:
        server._run_http("127.0.0.1", 8000)
        app = run.call_args.args[0]
    with TestClient(app, follow_redirects=False) as http:
        yield http


@pytest.mark.parametrize(
    "path", ["/files/sdmx/18100004.csv", "/files/sdmx/18100004/export.csv"]
)
def test_retired_export_points_to_mcp(client: TestClient, path: str) -> None:
    """Old one-part and nested URLs report permanent removal and a replacement."""
    response = client.get(path)

    assert response.status_code == 410
    assert response.headers["content-type"] == "application/json"
    payload = response.json()
    assert payload["endpoint"] == "/mcp/"
    assert "get_sdmx_data" in payload["error"]
    assert "query_sdmx" in payload["error"]


def test_favicon_redirects_to_the_existing_icon(client: TestClient) -> None:
    """The well-known favicon path points at the existing SVG."""
    response = client.get("/favicon.ico")

    assert response.status_code == 302
    assert response.headers["location"] == (
        "https://raw.githubusercontent.com/Aryan-Jhaveri/mcp-statcan/main/assets/logo.svg"
    )


def test_llms_txt_documents_the_hosted_route_and_tools(client: TestClient) -> None:
    """Discovery text gives crawlers the default tools and how to use them."""
    response = client.get("/llms.txt")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "https://mcp-statcan.com/mcp/" in response.text
    assert "claude mcp add" in response.text
    assert "uvx statcan-mcp-server" in response.text
    assert "key_template" in response.text
    assert "lastNObservations" in response.text
    assert "vectorIds" in response.text
    for tool in (
        "search_cubes_by_title",
        "get_sdmx_structure",
        "get_sdmx_data",
        "get_series_info",
        "get_changes",
    ):
        assert tool in response.text


def test_robots_txt_allows_llms_txt(client: TestClient) -> None:
    """Crawlers can read the new discovery route."""
    response = client.get("/robots.txt")

    assert response.status_code == 200
    assert "Allow: /llms.txt" in response.text.splitlines()


def test_existing_discovery_routes_remain_available(client: TestClient) -> None:
    """Health and MCP metadata still use the existing hosted contract."""
    assert client.get("/health").json() == {"status": "ok"}
    response = client.get("/.well-known/mcp.json")

    assert response.status_code == 200
    assert response.json()["endpointUrl"] == "https://mcp-statcan.com/mcp/"

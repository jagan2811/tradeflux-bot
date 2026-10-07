"""
The API serves the dashboard page and the files it loads relative to itself
(the symbol picker's coin list, coin icons) -- in the cloud the page comes
from here, not from disk, and without them the picker shows no coins.
"""
import gzip

import httpx

import apps.api.api_server as api_server
from apps.api.api_server import app


async def _get(path: str, headers=None) -> httpx.Response:
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        return await c.get(path, headers=headers)


async def test_the_built_page_is_served_when_present(tmp_path, monkeypatch):
    (tmp_path / "index.html").write_text("<html>built</html>", encoding="utf-8")
    monkeypatch.setattr(api_server, "_DASHBOARD_DIST", tmp_path)
    r = await _get("/")
    assert r.status_code == 200
    assert r.text == "<html>built</html>"
    assert r.headers["cache-control"] == "no-cache"


async def test_the_source_page_is_served_without_a_build(tmp_path, monkeypatch):
    monkeypatch.setattr(api_server, "_DASHBOARD_DIST", tmp_path / "missing")
    r = await _get("/")
    assert r.status_code == 200
    assert '<script type="text/babel">' in r.text


async def test_the_page_is_sent_compressed(tmp_path, monkeypatch):
    monkeypatch.setattr(api_server, "_DASHBOARD_DIST", tmp_path / "missing")
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        async with c.stream("GET", "/", headers={"Accept-Encoding": "gzip"}) as r:
            raw = b"".join([chunk async for chunk in r.aiter_raw()])
    assert r.headers["content-encoding"] == "gzip"
    assert len(raw) < len(gzip.decompress(raw)) / 3


async def test_page_and_its_coin_scripts_are_served():
    page = await _get("/")
    assert page.status_code == 200
    assert 'src="assets/coins/categories.js"' in page.text

    for path in ("/assets/coins/categories.js", "/assets/coins/manifest.js"):
        r = await _get(path)
        assert r.status_code == 200, path
        assert r.text.strip(), path


async def test_files_outside_the_assets_folder_are_not_served():
    r = await _get("/assets/../../api/api_server.py")
    assert r.status_code == 404

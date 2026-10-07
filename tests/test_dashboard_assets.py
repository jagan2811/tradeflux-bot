"""
The API serves the dashboard page and the files it loads relative to itself
(the symbol picker's coin list, coin icons) -- in the cloud the page comes
from here, not from disk, and without them the picker shows no coins.
"""
import httpx

from apps.api.api_server import app


async def _get(path: str) -> httpx.Response:
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        return await c.get(path)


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

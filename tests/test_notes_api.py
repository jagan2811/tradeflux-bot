"""
Notes API with titles: notes need a title and a message; notes written
before titles existed come back with title None (the page shows their
first line).
"""
import httpx
import pytest
from sqlalchemy import text


@pytest.fixture
async def client(db_session, monkeypatch):
    from apps.api.api_server import app
    from core.config.settings import settings
    monkeypatch.setattr(settings, "INTERNAL_API_KEY", "test-key")
    created = []
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-API-Key": "test-key"}) as c:
        yield c, created
    if created:
        await db_session.execute(text("DELETE FROM notes WHERE id = ANY(:ids)"), {"ids": created})
        await db_session.commit()


async def test_a_note_keeps_its_title_and_message_through_an_edit(client):
    c, created = client
    note = (await c.post("/api/notes", json={"title": "  Market analysis — BTC ", "content": "Line one\n\nLine two"})).json()
    created.append(note["id"])
    assert note["title"] == "Market analysis — BTC" and note["content"] == "Line one\n\nLine two"
    edited = (await c.put(f"/api/notes/{note['id']}", json={"title": "BTC, revised", "content": "New text"})).json()
    assert edited["id"] == note["id"] and edited["title"] == "BTC, revised" and edited["content"] == "New text"
    listed = [n for n in (await c.get("/api/notes")).json() if n["id"] == note["id"]]
    assert len(listed) == 1 and listed[0]["title"] == "BTC, revised"


@pytest.mark.parametrize("body", [
    {"title": "", "content": "text"},
    {"title": "   ", "content": "text"},
    {"title": "Title", "content": "  \n "},
    {"content": "no title"},
    {"title": "x" * 201, "content": "text"},
])
async def test_a_note_needs_a_title_and_a_message(client, body):
    c, _ = client
    assert (await c.post("/api/notes", json=body)).status_code == 422


async def test_older_notes_without_a_title_still_list(client, db_session):
    c, created = client
    note_id = (await db_session.execute(text(
        "INSERT INTO notes (content, created_at, updated_at) VALUES ('first line\nrest', NOW(), NOW()) RETURNING id"
    ))).scalar()
    await db_session.commit()
    created.append(note_id)
    listed = {n["id"]: n for n in (await c.get("/api/notes")).json()}
    assert listed[note_id]["title"] is None and listed[note_id]["content"] == "first line\nrest"


async def test_changes_need_the_api_key(client):
    c, _ = client
    response = await c.post("/api/notes", json={"title": "t", "content": "m"}, headers={"X-API-Key": "wrong"})
    assert response.status_code == 401

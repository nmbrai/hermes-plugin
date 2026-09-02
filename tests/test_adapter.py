import asyncio, json, os, sys, pathlib, time
from datetime import datetime
import httpx, pytest, yaml
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import adapter as A


def test_plugin_yaml_is_valid_and_matches_register():
    y = yaml.safe_load(open(pathlib.Path(__file__).resolve().parents[1] / "plugin.yaml"))
    assert y["name"] == "nmbr" and y["kind"] == "platform"
    assert [e["name"] for e in y["requires_env"]] == ["NMBR_AGENT_TOKEN"]
    names = {e["name"] for e in y["optional_env"]}
    assert {"NMBR_BASE_URL", "NMBR_ALLOWED_USERS", "NMBR_ALLOW_ALL_USERS", "NMBR_HOME_CHANNEL"} <= names

def test_helpers():
    assert A.normalize_nmbr("nmbr:123456789") == "123-456-789"
    assert A.normalize_nmbr("12-34") is None
    assert A._target("123-456-789") == {"to": "123-456-789"}
    assert A._target("conv-abc") == {"conversationId": "conv-abc"}
    assert A.describe_message({"type": "text", "content": " hi "}) == "hi"
    assert A.describe_message({"type": "voice", "transcript": "call me"}) == "[voice note] call me"
    assert A.describe_message({"type": "document", "document": {"name": "a.pdf"}}) == "[document: a.pdf]"

def test_register_kwargs(monkeypatch):
    seen = {}
    class Ctx:
        def register_platform(self, **kw): seen.update(kw)
    A.register(Ctx())
    assert seen["name"] == "nmbr" and seen["required_env"] == ["NMBR_AGENT_TOKEN"]
    assert seen["allowed_users_env"] == "NMBR_ALLOWED_USERS" and seen["cron_deliver_env_var"] == "NMBR_HOME_CHANNEL"
    assert seen["max_message_length"] == 10000 and callable(seen["standalone_sender_fn"]) and callable(seen["env_enablement_fn"])
    monkeypatch.setenv("NMBR_AGENT_TOKEN", "agent:x"); monkeypatch.setenv("NMBR_HOME_CHANNEL", "123456789")
    assert seen["env_enablement_fn"]() == {"token": "agent:x", "base_url": "https://nmbr.ai/api", "home_channel": {"chat_id": "123-456-789", "name": "123456789"}}
    assert seen["check_fn"]() is True
    monkeypatch.delenv("NMBR_AGENT_TOKEN"); assert seen["env_enablement_fn"]() is None

class FakeApi:
    """Scripted nmbr Agent API behind httpx.MockTransport."""
    def __init__(self):
        self.calls = []; self.events = []; self.polls = 0; self.me_status = 200; self.actions_status = 201; self.action_no = 0
    def handler(self, req: httpx.Request) -> httpx.Response:
        self.calls.append((req.method, req.url.path, dict(req.url.params), req.content.decode() if req.content else "", req.headers.get("authorization")))
        p = req.url.path
        if p == "/api/agent/v1/me":
            return httpx.Response(self.me_status, json={"id": "a", "nmbr": "800-000-001", "displayName": "Bot"} if self.me_status == 200 else {"error": {"code": "token_revoked", "message": "revoked"}})
        if p == "/api/agent/v1/updates/cursor":
            return httpx.Response(200, json={"seq": 10})
        if p == "/api/agent/v1/updates":
            self.polls += 1
            batch, self.events = self.events, []
            return httpx.Response(200, json={"events": batch, "nextSeq": max([10] + [e["seq"] for e in batch])})
        if p == "/api/agent/v1/messages":
            return httpx.Response(201, json={"message": {"id": "out-1"}, "conversationId": "conv-1"})
        if p == "/api/agent/v1/actions":
            if self.actions_status != 201:
                return httpx.Response(self.actions_status, json={"error": {"code": "too_many_pending", "message": "10 pending"}})
            self.action_no += 1
            body = json.loads(req.content)
            return httpx.Response(201, json={"action": {"id": f"act-{self.action_no}", "conversationId": "conv-1", "kind": body["kind"], "state": "pending"}, "message": {"id": f"card-{self.action_no}"}, "conversationId": "conv-1"})
        if p.endswith("/typing"):
            return httpx.Response(200, json={"ok": True})
        return httpx.Response(404, json={"error": {"code": "not_found", "message": "?"}})

@pytest.fixture
def api(monkeypatch):
    fake = FakeApi()
    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **kw: real(transport=httpx.MockTransport(fake.handler), timeout=kw.get("timeout")))
    return fake

def make_adapter(PlatformConfigCls, **extra):
    return A.NmbrAdapter(PlatformConfigCls(enabled=True, extra={"token": "agent:tok", "base_url": "http://x/api", **extra}))

async def test_connect_polls_and_dispatches(api, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    api.events = [
        {"id": "e1", "seq": 11, "type": "contact.added", "payload": {"user": {"nmbr": "123-456-789"}}},
        {"id": "e2", "seq": 12, "type": "message.received", "payload": {"conversationId": "conv-1", "from": {"nmbr": "123-456-789", "displayName": "Ahmad"}, "message": {"id": "m1", "type": "text", "content": "deploy it", "replyToId": None, "createdAt": "2026-08-30T10:00:00Z"}}},
        {"id": "e3", "seq": 13, "type": "message.received", "payload": {"conversationId": "conv-1", "from": {"nmbr": "123-456-789"}, "message": {"id": "m1", "type": "text", "content": "dup"}}},
    ]
    assert await ad.connect() is True
    assert ad._running and ad.wired and ad._seq == 10
    for _ in range(50):
        if ad.handled: break
        await asyncio.sleep(0.01)
    assert len(ad.handled) == 1
    ev = ad.handled[0]
    assert ev.text == "deploy it" and ev.message_id == "m1" and ev.source.chat_id == "conv-1" and ev.source.user_id == "123-456-789" and ev.source.user_name == "Ahmad" and ev.source.chat_type == "dm"
    assert ad._seq == 13
    assert api.calls[0][4] == "Bearer agent:tok" and api.calls[0][1] == "/api/agent/v1/me"
    poll = next(c for c in api.calls if c[1] == "/api/agent/v1/updates")
    assert poll[2] == {"afterSeq": "10", "wait": "25", "limit": "100"}
    await ad.disconnect()
    assert not ad._running and ad._client is None

async def test_voice_note_waits_for_transcript(api, PlatformConfigCls, monkeypatch):
    monkeypatch.setattr(A, "TRANSCRIPT_WAIT_SECONDS", 0.05)
    ad = make_adapter(PlatformConfigCls)
    frm = {"nmbr": "123-456-789", "displayName": "Ahmad"}
    api.events = [
        {"id": "e1", "seq": 11, "type": "message.received", "payload": {"conversationId": "conv-1", "from": frm, "message": {"id": "v1", "type": "voice", "content": "", "audio": {"data": "/objects/a", "duration": "3"}, "createdAt": "2026-08-30T10:00:00Z"}}},
        {"id": "e2", "seq": 12, "type": "message.transcript", "payload": {"conversationId": "conv-1", "messageId": "v1", "from": frm, "transcript": "call me back"}},
        {"id": "e3", "seq": 13, "type": "message.received", "payload": {"conversationId": "conv-1", "from": frm, "message": {"id": "v2", "type": "voice", "content": "", "createdAt": "2026-08-30T10:00:01Z"}}},
        {"id": "e4", "seq": 14, "type": "message.transcript", "payload": {"conversationId": "conv-1", "messageId": "v9", "from": frm, "transcript": None}},
    ]
    assert await ad.connect() is True
    for _ in range(100):
        if len(ad.handled) >= 2: break
        await asyncio.sleep(0.01)
    assert [e.text for e in ad.handled] == ["[voice note] call me back", "[voice note — no transcript]"]
    assert ad.handled[0].message_id == "v1" and ad.handled[1].message_id == "v2"
    assert not ad._held_voice
    await ad.disconnect()

async def test_send_and_typing(api, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    r = await ad.send("conv-1", "hello", reply_to="m1")
    assert r.success and r.message_id == "out-1"
    body = json.loads(next(c for c in api.calls if c[1] == "/api/agent/v1/messages")[3])
    assert body == {"conversationId": "conv-1", "type": "text", "content": "hello", "replyToId": "m1"}
    r2 = await ad.send("123-456-789", "hi there")
    assert json.loads([c for c in api.calls if c[1] == "/api/agent/v1/messages"][-1][3])["to"] == "123-456-789"
    await ad.send_typing("conv-1"); await ad.send_typing("conv-1"); await ad.send_typing("123-456-789")
    assert len([c for c in api.calls if c[1].endswith("/typing")]) == 1  # throttled + nmbr-addressed skipped
    await ad.disconnect()

async def test_reply_to_latest_message_goes_top_level(api, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    ad._last_inbound["conv-1"] = "m2"  # the newest inbound message in conv-1
    await ad.send("conv-1", "answer", reply_to="m2")
    body = json.loads([c for c in api.calls if c[1] == "/api/agent/v1/messages"][-1][3])
    assert "replyToId" not in body  # answering the latest → plain message, no thread
    await ad.send("conv-1", "late answer", reply_to="m1")
    body2 = json.loads([c for c in api.calls if c[1] == "/api/agent/v1/messages"][-1][3])
    assert body2["replyToId"] == "m1"  # answering an OLDER message → quote disambiguates
    await ad.disconnect()

async def test_revoked_token_is_fatal(api, PlatformConfigCls):
    api.me_status = 401
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect() is False
    assert ad.fatal and ad.fatal[0] == "nmbr_unauthorized" and ad.fatal[2] is False

async def test_missing_token_does_not_connect(PlatformConfigCls, monkeypatch):
    monkeypatch.delenv("NMBR_AGENT_TOKEN", raising=False)
    ad = A.NmbrAdapter(PlatformConfigCls(enabled=True, extra={}))
    assert await ad.connect() is False
    assert A.validate_config(PlatformConfigCls(extra={})) is False and A.validate_config(PlatformConfigCls(extra={"token": "agent:x"})) is True

async def test_standalone_send(api, PlatformConfigCls):
    res = await A._standalone_send(PlatformConfigCls(extra={"token": "agent:tok", "base_url": "http://x/api"}), "123-456-789", "cron says hi")
    assert res == {"success": True, "platform": "nmbr", "chat_id": "conv-1", "message_id": "out-1"}
    assert api.calls[-1][4] == "Bearer agent:tok"


# -- v0.2: native exec-approval cards ------------------------------------------

def _messages(api):
    return [json.loads(c[3]) for c in api.calls if c[1] == "/api/agent/v1/messages"]

async def _wait(pred, n=100):
    for _ in range(n):
        if pred(): return True
        await asyncio.sleep(0.01)
    return False

def test_exec_approval_helpers(approvals):
    assert A.hermes_approval_timeout() == 60 and A.exec_approval_ttl_seconds() == 65
    approvals.timeout = 300; assert A.exec_approval_ttl_seconds() == 305
    assert A.exec_approval_ttl_seconds(10) == 60  # never under nmbr's minimum
    d = A.exec_approval_description("rm -rf build", "recursive delete", allow_permanent=True, smart_denied=False)
    assert d.startswith("rm -rf build\n\nReason: recursive delete") and '"always"' in d and '"session"' in d
    assert '"always"' not in A.exec_approval_description("x", "r", allow_permanent=False, smart_denied=False)
    assert "Smart DENY" in A.exec_approval_description("x", "r", allow_permanent=True, smart_denied=True)
    assert len(A.exec_approval_description("y" * 5000, "r", allow_permanent=True, smart_denied=False)) <= 2000
    sc = A.exec_scope_from_action
    assert sc({}, allow_permanent=True, smart_denied=False) == "once"
    assert sc({"editedPayload": {"scope": "Always "}}, allow_permanent=True, smart_denied=False) == "always"
    assert sc({"editedPayload": {"scope": "always"}}, allow_permanent=False, smart_denied=False) == "session"
    assert sc({"editedPayload": {"scope": "session"}}, allow_permanent=True, smart_denied=True) == "once"
    assert sc({"editedPayload": {"scope": "yolo"}}, allow_permanent=True, smart_denied=False) == "once"
    assert sc({"editedPayload": "junk"}, allow_permanent=True, smart_denied=False) == "once"

async def test_send_exec_approval_posts_card(api, approvals, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    before = time.time()
    r = await ad.send_exec_approval(chat_id="conv-1", command="rm -rf build", session_key="sk-1", description="recursive delete", metadata={"x": 1})
    assert r.success and r.message_id == "card-1"
    body = json.loads(next(c for c in api.calls if c[1] == "/api/agent/v1/actions")[3])
    assert body["conversationId"] == "conv-1" and body["kind"] == "hermes.exec" and body["title"] == "Run this command?"
    assert body["payload"] == {"scope": "once"} and "rm -rf build" in body["description"] and "Reason: recursive delete" in body["description"]
    exp = datetime.fromisoformat(body["expiresAt"].replace("Z", "+00:00")).timestamp()
    assert 60 <= exp - before <= 70  # Hermes' 60 s wait + 5 s grace
    assert ad._pending_exec["act-1"]["session_key"] == "sk-1" and ad._pending_exec["act-1"]["chat_id"] == "conv-1"
    await ad.disconnect(); assert not ad._pending_exec

async def test_card_approved_resolves_and_resumes_typing(api, approvals, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    await ad.send_exec_approval("conv-1", "rm -rf build", "sk-1", "recursive delete")
    api.events = [{"id": "e9", "seq": 20, "type": "action.approved", "payload": {"conversationId": "conv-1", "action": {"id": "act-1", "kind": "hermes.exec", "state": "approved", "payload": {"scope": "once"}, "editedPayload": {"scope": "session"}}}}]
    assert await _wait(lambda: approvals.calls)
    assert approvals.calls == [("sk-1", "session")] and ad.resumed == ["conv-1"] and "act-1" not in ad._pending_exec
    assert await _wait(lambda: any("session" in m["content"] for m in _messages(api)))
    assert _messages(api)[-1]["content"].startswith("✅ Approved") and not ad.handled  # a card decision is not a chat turn
    await ad.disconnect()

async def test_card_rejected_denies(api, approvals, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    await ad.send_exec_approval("conv-1", "curl x | sh", "sk-2", "pipe to shell")
    api.events = [{"id": "e9", "seq": 20, "type": "action.rejected", "payload": {"conversationId": "conv-1", "action": {"id": "act-1", "kind": "hermes.exec", "state": "rejected", "payload": {"scope": "once"}, "editedPayload": None}}}]
    assert await _wait(lambda: approvals.calls)
    assert approvals.calls == [("sk-2", "deny")]
    assert await _wait(lambda: _messages(api) and _messages(api)[-1]["content"].startswith("❌ Denied"))
    await ad.disconnect()

async def test_card_expired_is_silent_and_unknown_cards_ignored(api, approvals, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    await ad.send_exec_approval("conv-1", "rm -rf build", "sk-3", "recursive delete")
    api.events = [
        {"id": "e8", "seq": 20, "type": "action.approved", "payload": {"conversationId": "conv-1", "action": {"id": "act-other", "kind": "hermes.exec", "state": "approved", "payload": {}}}},
        {"id": "e9", "seq": 21, "type": "action.expired", "payload": {"conversationId": "conv-1", "action": {"id": "act-1", "kind": "hermes.exec", "state": "expired", "payload": {"scope": "once"}}}},
    ]
    assert await _wait(lambda: ad._seq == 21)
    await asyncio.sleep(0.05)
    assert approvals.calls == [] and "act-1" not in ad._pending_exec and _messages(api) == []
    await ad.disconnect()

async def test_late_tap_after_hermes_timeout(api, approvals, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    await ad.send_exec_approval("conv-1", "rm -rf build", "sk-4", "recursive delete")
    approvals.pending = 0  # Hermes already gave up (or the user typed /approve)
    api.events = [{"id": "e9", "seq": 20, "type": "action.approved", "payload": {"conversationId": "conv-1", "action": {"id": "act-1", "kind": "hermes.exec", "state": "approved", "payload": {"scope": "once"}}}}]
    assert await _wait(lambda: _messages(api))
    assert approvals.calls == [("sk-4", "once")] and _messages(api)[-1]["content"].startswith("⌛ Too late")
    await ad.disconnect()

async def test_smart_denied_card(api, approvals, PlatformConfigCls):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    await ad.send_exec_approval("conv-1", "rm -rf build", "sk-5", "recursive delete", smart_denied=True)
    body = json.loads(next(c for c in api.calls if c[1] == "/api/agent/v1/actions")[3])
    assert body["title"].startswith("Smart DENY") and "Smart DENY" in body["description"] and "edit scope" not in body["description"]
    api.events = [{"id": "e9", "seq": 20, "type": "action.approved", "payload": {"conversationId": "conv-1", "action": {"id": "act-1", "kind": "hermes.exec", "state": "approved", "payload": {"scope": "once"}, "editedPayload": {"scope": "always"}}}}]
    assert await _wait(lambda: approvals.calls)
    assert approvals.calls == [("sk-5", "once")]  # override never widens
    await ad.disconnect()

async def test_card_failure_falls_back_to_text(api, approvals, PlatformConfigCls, monkeypatch):
    ad = make_adapter(PlatformConfigCls)
    assert await ad.connect()
    api.actions_status = 409
    r = await ad.send_exec_approval("conv-1", "rm -rf build", "sk-6", "recursive delete")
    assert r.success is False and "too_many_pending" in r.error and not ad._pending_exec
    api.actions_status = 201
    monkeypatch.setattr(A, "_resolve_gateway_approval", None)  # no Hermes approval registry → let the gateway use text
    r2 = await ad.send_exec_approval("conv-1", "rm -rf build", "sk-6", "recursive delete")
    assert r2.success is False
    assert len([c for c in api.calls if c[1] == "/api/agent/v1/actions"]) == 1  # the second attempt never hit the API
    await ad.disconnect()

# Stand-ins for the Hermes runtime so adapter.py imports outside a Hermes
# checkout. Only the surface the adapter touches is modelled; shapes follow
# gateway/platforms/base.py and gateway/config.py (hermes-agent 0.20.x).
import sys, types, asyncio
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional, List
import pytest

gateway = types.ModuleType("gateway"); platforms = types.ModuleType("gateway.platforms")
base = types.ModuleType("gateway.platforms.base"); config = types.ModuleType("gateway.config")
agent = types.ModuleType("agent"); secret_scope = types.ModuleType("agent.secret_scope")
tools = types.ModuleType("tools"); approval = types.ModuleType("tools.approval")

class Platform(Enum):
    LOCAL = "local"
    @classmethod
    def _missing_(cls, value):
        m = object.__new__(cls); m._name_ = str(value).upper(); m._value_ = value
        cls._value2member_map_[value] = m; return m

@dataclass
class PlatformConfig:
    enabled: bool = False
    token: Optional[str] = None
    extra: dict = field(default_factory=dict)

class MessageType(Enum):
    TEXT = "text"; VOICE = "voice"; PHOTO = "photo"

@dataclass
class SessionSource:
    chat_id: str; chat_name: Optional[str] = None; chat_type: str = "dm"
    user_id: Optional[str] = None; user_name: Optional[str] = None; message_id: Optional[str] = None

@dataclass
class MessageEvent:
    text: str; message_type: MessageType = MessageType.TEXT; source: Any = None; raw_message: Any = None
    message_id: Optional[str] = None; reply_to_message_id: Optional[str] = None; timestamp: Any = None
    channel_prompt: Optional[str] = None  # since Hermes 0.19: said to the model with this turn, never kept
    # As gateway/platforms/event.py has them: a synthetic event no person wrote; whether it may be a command;
    # whether an answer is expected (False lets "nothing to say" stand).
    internal: bool = False; allow_gateway_control: bool = True; reply_expected: Optional[bool] = None

@dataclass
class SendResult:
    success: bool; message_id: Optional[str] = None; error: Optional[str] = None; raw_response: Any = None

class BasePlatformAdapter:
    def __init__(self, config, platform):
        self.config = config; self.platform = platform; self.name = platform.value; self._running = False
        self.handled: List[MessageEvent] = []; self.fatal = None; self.wired = False
    def _mark_connected(self): self._running = True
    def _mark_disconnected(self): self._running = False
    def _set_fatal_error(self, code, message, *, retryable): self._running = False; self.fatal = (code, message, retryable)
    def _wire_plugin_handlers(self, native=None): self.wired = True
    def resume_typing_for_chat(self, chat_id): self.resumed = getattr(self, "resumed", []) + [chat_id]
    def build_source(self, chat_id, chat_name=None, chat_type="dm", user_id=None, user_name=None, message_id=None, **kw):
        return SessionSource(chat_id, chat_name, chat_type, user_id, user_name, message_id)
    async def handle_message(self, event): self.handled.append(event)
    # A turn's answer is handed over through here (gateway/platforms/base.py); everything else Hermes says goes straight to send().
    async def _send_with_retry(self, chat_id, content, reply_to=None, metadata=None, **kw): return await self.send(chat_id=chat_id, content=content, reply_to=reply_to, metadata=metadata)
    async def send_typing(self, chat_id, metadata=None): pass
    async def get_chat_info(self, chat_id): return {}

# tools.approval stand-in: records resolve calls; `pending` is how many waiters exist.
class ApprovalRegistry:
    def __init__(self): self.calls = []; self.pending = 1; self.timeout = 60
    def resolve_gateway_approval(self, session_key, choice, resolve_all=False, reason=None):
        self.calls.append((session_key, choice)); n = self.pending; self.pending = 0; return n
    def _get_approval_timeout(self): return self.timeout
APPROVALS = ApprovalRegistry()
approval.resolve_gateway_approval = APPROVALS.resolve_gateway_approval
approval.request_tool_approval = lambda *a, **k: {"approved": True, "message": None}
approval.is_current_session_yolo_enabled = lambda: SESSION.get("yolo", False)
# gateway.session_context stand-in: the chat a tool call belongs to.
SESSION = {}
session_context = types.ModuleType("gateway.session_context")
session_context.get_session_env = lambda name, default="": SESSION.get(name, default)
approval._get_approval_timeout = APPROVALS._get_approval_timeout

class UnscopedSecretError(Exception): pass
def get_secret(name, default=None):
    import os; return os.getenv(name, default)

base.BasePlatformAdapter = BasePlatformAdapter; base.MessageEvent = MessageEvent; base.MessageType = MessageType; base.SendResult = SendResult
config.Platform = Platform; config.PlatformConfig = PlatformConfig
secret_scope.UnscopedSecretError = UnscopedSecretError; secret_scope.get_secret = get_secret
sys.modules.update({"gateway": gateway, "gateway.platforms": platforms, "gateway.platforms.base": base, "gateway.config": config, "agent": agent, "agent.secret_scope": secret_scope, "tools": tools, "tools.approval": approval, "gateway.session_context": session_context})

@pytest.fixture(autouse=True)
def _session():
    """Each test starts outside any chat, with the plugin's tool hook in place (as after register())."""
    import adapter
    SESSION.clear(); adapter._TOOL_RULE_REGISTERED = True
    yield SESSION
    SESSION.clear()

@pytest.fixture
def approvals():
    APPROVALS.calls.clear(); APPROVALS.pending = 1; APPROVALS.timeout = 60
    return APPROVALS

@pytest.fixture
def PlatformConfigCls(): return PlatformConfig

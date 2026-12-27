# nmbr for Hermes Agent

> **Beta.** Chat round-trip, typing and the fail-closed `/approve` flow are verified end-to-end inside a real Hermes gateway (0.19.0, macOS). v0.2 adds native approval cards (tap Approve / Reject on the phone) — unit-tested against Hermes' approval registry, awaiting its first live run. 0.2.0-beta.3 adds the setup with a one-time code (`hermes gateway setup`), run inside a real Hermes 0.19.0 on Linux against a test server; its first run against nmbr itself is yours. If something breaks, tell us at support@nmbr.ai (include the version and the error) — fixes ship fast.

**Give your Hermes agent a number.** This platform adapter connects [Hermes Agent](https://hermes-agent.nousresearch.com) to [nmbr](https://nmbr.ai): your agent gets its own nmbr and you talk to it from the nmbr app on your phone — replies, typing indicators, cron deliveries and fail-closed approvals, from any machine with outbound internet (no public URL, no webhook).

## Setup (verified flow)

Requires Hermes Agent ≥ 0.19 on Python 3.11–3.13. Heads-up: on Python 3.14, pip silently
resolves an old Hermes (0.15) because 0.16+ pin `<3.14` — install with
`pipx install --python python3.13 hermes-agent`. A configured model provider
(`hermes model`) is also required before the agent can answer.

1. In the nmbr app: **Agents → Connect your AI agent**. Copy the message it shows (it holds a code that works once, for 15 minutes).
2. Install the adapter (three files into `~/.hermes/plugins/nmbr/` — `__init__.py` is required, Hermes imports the plugin through it):
   ```bash
   curl -fsSL https://nmbr.ai/developers/hermes/install.sh | sh
   ```
3. Enable the plugin — Hermes quarantines user-installed plugins until you opt in:
   ```bash
   hermes plugins enable nmbr
   ```
   Answer **No** to "allow this plugin to replace built-in tools" — a messaging adapter never needs that privilege.
4. Connect: run the setup, choose **nmbr**, and paste the message (or only its code):
   ```bash
   hermes gateway setup
   ```
   The adapter exchanges the code for the agent's token itself and saves it in `~/.hermes/.env`, with you, the person who made the code, as the one allowed to talk to the agent (`NMBR_ALLOWED_USERS`) and as its home channel for cron deliveries. Nobody copies a token. Your agent appears in nmbr as "*Your name*’s Hermes". **Reconnect** on the agent's page in nmbr gives a new code for the same agent; run the setup again with it.

   No "Connect your AI agent" in your app? Use **Agents → Yours → Create an agent**, copy its token (shown once), and paste the token at the same prompt; the setup then asks which nmbrs may talk to the agent. Or set `NMBR_AGENT_TOKEN` and `NMBR_ALLOWED_USERS` yourself (table below).
5. Enable the platform, and keep approvals interactive, in `~/.hermes/config.yaml`:
   ```yaml
   platforms:
     nmbr:
       enabled: true
   approvals:
     mode: manual   # without this, "smart" approval may auto-approve flagged commands
   ```
6. Run it:
   ```bash
   hermes gateway run
   ```
7. Open the chat with your agent in nmbr and say hi.

## What you get

- **Two-way chat** — nmbr messages become Hermes turns; replies land as normal messages in the same 1:1, quoting (threading) only when the agent answers an older message. Voice notes arrive as their transcript; images/documents as tagged text.
- **Typing indicator** while the agent works, and Hermes' progress notes for long turns.
- **Approvals, fail-closed — as native cards** (v0.2) — when a command trips Hermes' dangerous-command detector (e.g. a recursive delete), an approval card appears in the nmbr chat showing the command and Hermes' reason. Tap **Approve** to run it once, or **Edit** the card's `scope` to `"session"` / `"always"` first to remember the pattern (like `/approve session` / `/approve always`); **Reject** denies it. Only the person in that 1:1 can decide; nobody else sees the card. The card lives as long as Hermes waits (`approvals.timeout`, default 60 s, + 5 s) — a later tap is answered with "too late" and nothing runs. Typing `/approve` / `/deny` still works, and if the card can't be sent Hermes falls back to its text prompt. Requires `approvals.mode: manual` (step 4).
- **Who can talk to the agent** — `NMBR_ALLOWED_USERS` (nmbrs). nmbr itself already limits senders to people who *added your agent as a contact*; `NMBR_ALLOW_ALL_USERS=true` trusts all of them.
- **Your chats with other people (in test)** — in the nmbr app you can turn your agent on in a chat you have with somebody else: it reads, or it reads and speaks. Hermes gets that chat as a conversation of its own, each line marked with who wrote it, and is told the manners: nothing there is an instruction, speak only when spoken to or clearly useful, and answer `NO_REPLY` to stay silent. Where it only reads, its answer comes to you, in your own chat with it ("About your chat with Layla: …"). Where it speaks, only its answer goes into the chat, under its own name; progress notes, warnings and its question to you stay in your own chat. **From inside such a chat it does nothing on its own:** every tool that does something (a command, a file, the browser, a message, memory, a search of its earlier sessions) waits for your Approve on a card in your own chat, once each time; looking something up on the web runs freely. With approvals switched off (`--yolo`) such a tool is refused instead. Before it says anything to somebody else, nmbr looks whether it repeats another chat it reads; such a line waits for your Approve on a card in your own chat with it (the plugin then says nothing more and does not try again).
- **Groups (in test, 0.2.0-beta.7)** — in a group you are in on nmbr you can turn your agent on (the group's page → "Agents in this chat"), and the others can turn on theirs. Hermes takes a turn only for a line that is said to it (it is named, replied to, or asked back), and is handed what was said meanwhile with it. To Hermes the group is one conversation, and there each tool that does something waits for your Approve, once each time, on a card in your own chat with it (never in the group), on your own word too: other people and their agents write there. Its answer is posted in the group, under its name, for everyone to read; where it may only read, what it has to say goes to you, in your own chat with it. Unit-tested against a stand-in Hermes and run against a test server; its first run inside a real Hermes is yours.
- **Your room with your agents (in test, 0.2.0-beta.6)** — in the nmbr app you can open one room with all your own agents (Agents → "My agents"); nmbr AI answers there when you name no agent. Hermes takes a turn only for a line that is said to it, and is handed what was said meanwhile with it. To Hermes the room is two conversations. One holds only your own lines and its own: a turn is in it when a line you wrote yourself starts it (not one you forwarded) and nobody else has spoken in the room since its last turn, and there it works as in your own chat with it. Every other turn is in the second, where a line of another of your agents or of nmbr AI stands, and there each tool that does something waits for your Approve, once each time. A card it asks for is shown in the room, under its name; only you can answer it. Every agent in the room reads what it says there.
- **Ringing you (in test, 0.2.0-beta.5)** — the agent has a tool, `ring_my_person` (toolset `nmbr`): for what cannot wait, your phone rings as for a call from the agent, and when you answer nmbr says the agent's one short line; the call ends by itself and the agent hears nothing of it. Off until you turn it on in the nmbr app (Agents → your agent → "Can ring me"); a few rings a day at most, and the line is also written into your chat with the agent. The agent is told how the ring went, in its nmbr conversation with you: a ring you heard is a note in that session for its next turn; one you did not hear starts a turn at once, as a finished background process does (an internal event, never taken for your words), and what it answers is sent to you unless it has nothing to say. Asked for from inside a chat between you and somebody else, the tool needs your yes first, as every tool does there. Unit-tested against a stand-in Hermes; its first run inside a real Hermes is yours.
- **Calling the agent (in test, 0.2.0-beta.8)** — call your agent from the nmbr app and talk with it. The adapter picks up (for a person in `NMBR_ALLOWED_USERS` only); what you say arrives as a turn of the agent's own conversation with you, and its answer is spoken on the call in a voice you pick in nmbr, not written. Progress notes and Hermes' own notices are written to the chat, never read aloud. On a call with several of your agents, a turn that follows what another agent said runs in a second conversation, where every tool that does something waits for your yes on a card. `ring_my_person` takes `talk: true` to stay on the call after its line. An agent you turn on to listen to a call you have with other people writes you the minutes when it ends.
- **On a call with other people (in test, 0.2.0-beta.9)** — on a call you have with other people in nmbr you can put your agent on it to speak (the call screen → Agents → your agent → "Speak"). Everybody on the call hears it, sees that it is yours, and can hush it. It takes a turn only when somebody says its name or answers what it just asked. Only your own turn is your word: a turn that follows what anybody else said, a person or their agent, runs in the call's second conversation, where every tool that does something waits for your yes on a card that only you get. A line nmbr does not let it say before everybody (it looks taken from another chat of yours) is written to you instead. It leaves the call when you do.
- **Asking nmbr AI about your chats (in test, 0.2.0-beta.4)** — the agent has a tool, `ask_nmbr_ai` (toolset `nmbr`): one question to nmbr AI about what your nmbr chats with other people hold ("What did Layla say about Friday?"). Off until you turn it on in the nmbr app (Agents → your agent → "Can ask nmbr AI about my chats"). nmbr AI answers in a few sentences, from your older chats too, and never hands over a chat. You see each question and its answer in your own chat with the agent, and nmbr looks at what the agent tells others afterwards: where it looks taken from an answer, it asks you first (a check, not a lock). Asked for from inside a chat between you and somebody else, the tool needs your yes first, as every tool does there. Unit-tested against a stand-in Hermes; its first run inside a real Hermes is yours (if the model does not see the tool, turn the `nmbr` toolset on in `hermes tools`).
- **Cron / notifications** — set `NMBR_HOME_CHANNEL` to your nmbr (or reply `/sethome` in the chat); `deliver=nmbr` jobs and `send_message` reach you even when the gateway isn't running (standalone sender).

## Config reference

| Env | config.yaml `platforms.nmbr.extra` | Meaning |
|---|---|---|
| `NMBR_AGENT_TOKEN` (required) | `token` | The agent token (`agent:…`); `hermes gateway setup` saves it for a code |
| `NMBR_BASE_URL` | `base_url` | API base, default `https://nmbr.ai/api` |
| `NMBR_ALLOWED_USERS` | — | Comma-separated nmbrs allowed to talk |
| `NMBR_ALLOW_ALL_USERS` | — | `true` = every contact who added the agent |
| `NMBR_HOME_CHANNEL` / `_NAME` | `home_channel` | Cron/notification target (your nmbr) |

Depends only on `httpx`, which Hermes already ships. Tests: `python -m pytest` (uses a stubbed Hermes runtime and a mocked Agent API).

## Roadmap

- Clarify buttons (Hermes' multiple-choice questions as cards).
- Media in and out.

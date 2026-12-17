// Courier demo client: REST for state, one WebSocket for live traffic.
"use strict";

const $ = (id) => document.getElementById(id);
const state = { token: localStorage.getItem("courier.token"), me: null, rooms: [], room: null,
  users: new Map(), ws: null, retry: 0, oldest: null, registering: false };

async function api(path, opts = {}) {
  const res = await fetch("/api/v1" + path, {
    ...opts,
    headers: { "Content-Type": "application/json", ...(state.token ? { Authorization: "Bearer " + state.token } : {}) },
    body: opts.body ? JSON.stringify(opts.body) : undefined,
  });
  if (res.status === 401 && state.token) { logout(); throw new Error("session expired"); }
  if (res.status === 204) return null;
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || res.statusText);
  return data;
}

// ---------- auth ----------
$("auth-toggle").onclick = () => {
  state.registering = !state.registering;
  $("email").hidden = !state.registering;
  $("email").required = state.registering;
  $("login").placeholder = state.registering ? "username" : "username or email";
  $("auth-submit").textContent = state.registering ? "Register" : "Log in";
  $("auth-toggle").textContent = state.registering ? "Have an account? Log in" : "Need an account? Register";
};

$("auth-form").onsubmit = async (e) => {
  e.preventDefault();
  $("auth-error").textContent = "";
  try {
    const res = state.registering
      ? await api("/auth/register", { method: "POST", body: { username: $("login").value, email: $("email").value, password: $("password").value } })
      : await api("/auth/login", { method: "POST", body: { login: $("login").value, password: $("password").value } });
    state.token = res.access_token;
    localStorage.setItem("courier.token", state.token);
    await start();
  } catch (err) { $("auth-error").textContent = err.message; }
};

$("logout").onclick = async () => { try { await api("/auth/logout", { method: "POST" }); } catch {} logout(); };

function logout() {
  localStorage.removeItem("courier.token");
  state.token = null;
  if (state.ws) { state.ws.onclose = null; state.ws.close(); }
  $("app").hidden = true; $("auth").hidden = false;
}

// ---------- rooms ----------
async function loadRooms() {
  const { rooms } = await api("/rooms?include_public=true");
  state.rooms = rooms;
  const mine = rooms.filter((r) => r.member_ids.includes(state.me.id));
  const others = rooms.filter((r) => !r.member_ids.includes(state.me.id));
  renderRoomList($("rooms"), mine, openRoom);
  renderRoomList($("public-rooms"), others, async (r) => { await api(`/rooms/${r.id}/join`, { method: "POST" }); await loadRooms(); openRoom(r); });
}

function renderRoomList(ul, rooms, onClick) {
  ul.replaceChildren(...rooms.map((r) => {
    const li = document.createElement("li");
    li.textContent = (r.is_private ? "🔒 " : "# ") + r.name;
    const count = document.createElement("span"); count.className = "muted"; count.textContent = r.member_ids.length;
    li.append(count);
    if (state.room && state.room.id === r.id) li.classList.add("active");
    li.onclick = () => onClick(r);
    return li;
  }));
}

$("new-room").onsubmit = async (e) => {
  e.preventDefault();
  const members = $("room-members").value.split(",").map((s) => s.trim()).filter(Boolean);
  try {
    const { room } = await api("/rooms", { method: "POST", body: { name: $("room-name").value, members, is_private: $("room-private").checked } });
    e.target.reset();
    await loadRooms();
    openRoom(room);
  } catch (err) { alert(err.message); }
};

async function openRoom(room) {
  state.room = room; state.oldest = null;
  $("room-title").textContent = (room.is_private ? "🔒 " : "# ") + room.name;
  $("messages").replaceChildren();
  $("body").disabled = $("send").disabled = false;
  $("body").focus();
  await loadRooms();
  await loadOlder();
}

async function loadOlder() {
  const q = state.oldest ? `&before=${state.oldest}` : "";
  const { messages, has_more } = await api(`/rooms/${state.room.id}/messages?limit=50${q}`);
  await resolveUsers(messages.map((m) => m.sender_id));
  const list = $("messages");
  const atBottom = !state.oldest;
  for (const m of messages) list.prepend(renderMessage(m));
  if (messages.length) state.oldest = messages[messages.length - 1].id;
  $("older").hidden = !has_more;
  if (atBottom) list.scrollTop = list.scrollHeight;
}
$("older").onclick = loadOlder;

async function resolveUsers(ids) {
  const missing = [...new Set(ids)].filter((id) => !state.users.has(id));
  if (!missing.length) return;
  const { users } = await api(`/users?ids=${missing.join(",")}`);
  for (const u of users) state.users.set(u.id, u);
}

function renderMessage(m, pending = false) {
  const li = document.createElement("li");
  li.dataset.id = m.id || ""; li.dataset.client = m.client_msg_id || "";
  if (m.sender_id === state.me.id) li.classList.add("mine");
  if (pending) li.classList.add("pending");
  const meta = document.createElement("div"); meta.className = "meta";
  const who = state.users.get(m.sender_id);
  meta.textContent = `${who ? who.display_name : "…"} · ${m.created_at ? new Date(m.created_at).toLocaleTimeString() : "sending"}`;
  const body = document.createElement("div");
  for (const part of m.body.split(/(@[a-z0-9_]{3,32})/i)) {
    if (part.startsWith("@")) { const s = document.createElement("span"); s.className = "mention"; s.textContent = part; body.append(s); }
    else body.append(document.createTextNode(part));
  }
  li.append(meta, body);
  return li;
}

// ---------- live ----------
function connect() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws?token=${encodeURIComponent(state.token)}`);
  state.ws = ws;
  ws.onopen = () => { state.retry = 0; setStatus(true); };
  ws.onclose = () => {
    setStatus(false);
    const delay = Math.min(1000 * 2 ** state.retry++, 15000);
    setTimeout(() => state.token && connect(), delay);
  };
  ws.onmessage = async (ev) => {
    const f = JSON.parse(ev.data);
    if (f.type === "message") await onMessage(f.data);
    else if (f.type === "ack") onAck(f);
    else if (f.type === "notification") { await refreshUnread(); flash(f.data.preview); }
    else if (f.type === "error") onSendError(f);
  };
}

function setStatus(on) { $("status").textContent = on ? "live" : "reconnecting…"; $("status").classList.toggle("online", on); }

async function onMessage(m) {
  if (!state.room || m.room_id !== state.room.id) { await loadRooms(); return; }
  const list = $("messages");
  if (list.querySelector(`[data-id="${m.id}"]`)) return;
  const pending = m.client_msg_id && list.querySelector(`[data-client="${CSS.escape(m.client_msg_id)}"]`);
  await resolveUsers([m.sender_id]);
  const li = renderMessage(m);
  if (pending) pending.replaceWith(li); else list.append(li);
  list.scrollTop = list.scrollHeight;
}

function onAck(f) {
  const li = $("messages").querySelector(`[data-client="${CSS.escape(f.client_msg_id)}"]`);
  if (li && f.data) li.replaceWith(renderMessage(f.data));
}

function onSendError(f) {
  const li = f.client_msg_id && $("messages").querySelector(`[data-client="${CSS.escape(f.client_msg_id)}"]`);
  if (li) { li.classList.remove("pending"); li.querySelector(".meta").textContent = "⚠ " + f.error; }
  else flash(f.error);
}

$("composer").onsubmit = (e) => {
  e.preventDefault();
  const body = $("body").value.trim();
  if (!body || !state.room || !state.ws || state.ws.readyState !== WebSocket.OPEN) return;
  const client_msg_id = crypto.randomUUID();
  $("messages").append(renderMessage({ body, sender_id: state.me.id, client_msg_id }, true));
  state.ws.send(JSON.stringify({ type: "send", room_id: state.room.id, body, client_msg_id }));
  $("body").value = "";
};

// ---------- notifications ----------
async function refreshUnread() { const { count } = await api("/notifications/unread-count"); $("unread").textContent = count; }

$("bell").onclick = async () => {
  const panel = $("notifications");
  panel.hidden = !panel.hidden;
  if (panel.hidden) return;
  const { notifications } = await api("/notifications?limit=30");
  panel.replaceChildren(...(notifications.length ? notifications.map((n) => {
    const d = document.createElement("div");
    d.className = n.read ? "" : "unread";
    d.textContent = (n.kind === "NOTIFICATION_KIND_MENTION" ? "@ " : "✉ ") + n.preview;
    d.onclick = () => { const r = state.rooms.find((x) => x.id === n.room_id); if (r) openRoom(r); panel.hidden = true; };
    return d;
  }) : [Object.assign(document.createElement("div"), { textContent: "Nothing yet." })]));
  await api("/notifications/read", { method: "POST", body: { all: true } });
  await refreshUnread();
};

function flash(text) { const t = document.title; document.title = "● " + t.replace(/^● /, ""); setTimeout(() => (document.title = t.replace(/^● /, "")), 3000); console.info(text); }

// ---------- boot ----------
async function start() {
  const { user } = await api("/me");
  state.me = user; state.users.set(user.id, user);
  $("me").textContent = "@" + user.username;
  $("auth").hidden = true; $("app").hidden = false;
  await Promise.all([loadRooms(), refreshUnread()]);
  connect();
}

if (state.token) start().catch(logout);

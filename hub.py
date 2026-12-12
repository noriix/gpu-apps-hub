"""GPU Apps Hub: local reverse proxy + FIFO GPU coordinator for Strata, ComfyUI, and ACE Music."""
from __future__ import annotations

import argparse
import asyncio
from collections import deque
from dataclasses import dataclass, field
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any
import uuid

import aiohttp
from aiohttp import web

LOG = logging.getLogger("gpu_hub")
ROOT = Path(__file__).resolve().parent
DEFAULT_CONFIG = ROOT / "config.json"

HOP_BY_HOP = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade",
})

STRATA_GPU_PATHS = frozenset({
    "/v1/chat/completions", "/v1/messages", "/v1/responses",
    "/completion", "/v1/images/generations", "/load", "/v1/load",
})
COMFYUI_GPU_PATHS = frozenset({"/prompt", "/api/prompt"})
ACEMUSIC_TERMINAL_STATES = frozenset({
    "done", "completed", "complete", "finished", "failed", "error",
    "stopped", "cancelled", "canceled", "idle", "paused",
})
APP_PROC_MARKERS: dict[str, tuple[str, ...]] = {
    "strata": ("serve.server", "strata"),
    "comfyui": ("comfyui", "main.py"),
    "acemusic": ("acemusic", "ace_music", "vllm"),
}

DASHBOARD_HTML = """<!doctype html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>GPU Apps Hub</title>
<style>
  :root { color-scheme: dark; --bg:#0f1117; --card:#181c26; --bd:#2a3142; --fg:#e6edf3; --muted:#8b949e; --ok:#3fb950; --warn:#d29922; --err:#f85149; --acc:#58a6ff; }
  * { box-sizing: border-box; }
  body { margin: 0; font: 14px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; background: var(--bg); color: var(--fg); padding: 20px; max-width: 920px; margin-inline: auto; }
  header { display: flex; flex-wrap: wrap; gap: 12px; align-items: center; justify-content: space-between; margin-bottom: 16px; }
  h1 { margin: 0; font-size: 20px; }
  .pill { display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 12px; font-weight: 600; border: 1px solid var(--bd); }
  .ok { color: var(--ok); border-color: #238636; background: #23863622; }
  .warn { color: var(--warn); border-color: #9e6a03; background: #9e6a0322; }
  .err { color: var(--err); border-color: #da3633; background: #da363322; }
  .muted { color: var(--muted); }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 14px; }
  .card { background: var(--card); border: 1px solid var(--bd); border-radius: 10px; padding: 14px; display: flex; flex-direction: column; gap: 10px; }
  .card.active { border-color: var(--acc); box-shadow: 0 0 0 1px #58a6ff55; }
  .row { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  a { color: var(--acc); text-decoration: none; }
  a:hover { text-decoration: underline; }
  .btns { display: flex; flex-wrap: wrap; gap: 6px; margin-top: auto; }
  button { cursor: pointer; background: #212634; color: var(--fg); border: 1px solid var(--bd); border-radius: 6px; padding: 6px 10px; font-size: 12px; font-weight: 600; }
  button:hover:not(:disabled) { border-color: var(--acc); }
  button.danger { border-color: #8b2c2a; color: #ff9492; }
  button.danger:hover:not(:disabled) { background: #da363333; border-color: var(--err); }
  button:disabled { opacity: 0.45; cursor: wait; }
  #log { margin-top: 16px; background: var(--card); border: 1px solid var(--bd); border-radius: 8px; padding: 10px 12px; font-family: ui-monospace, Consolas, monospace; font-size: 12px; color: var(--muted); white-space: pre-wrap; min-height: 40px; }
</style>
</head>
<body>
<header>
  <div>
    <h1>GPU Apps Hub</h1>
    <div id="summary" class="muted">読み込み中...</div>
  </div>
  <div class="btns">
    <button onclick="refresh()">更新</button>
    <button onclick="act('/release',{app:'all'},'全アプリのリソース解放を実行しますか？')">全リソース解放</button>
    <button class="danger" onclick="act('/stop',{app:'all',force:false},'全アプリを安全停止しますか？')">全アプリ安全停止</button>
  </div>
</header>
<div id="grid" class="grid"></div>
<div id="log">Ready.</div>
<script>
let busyAction = false;
function badge(info) {
  if (info.starting) return ['起動中...', 'warn'];
  if (!info.reachable) return ['停止中', 'muted'];
  if (info.busy) return ['処理中', 'warn'];
  if (info.loaded === false) return ['待機 (Unload済)', 'muted'];
  return ['稼働中', 'ok'];
}
function esc(s) { return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
async function refresh() {
  try {
    const r = await fetch('/status?probe=1');
    const d = await r.json();
    const q = d.queue_len ? ` / キュー待ち: ${d.queue.join(', ')}` : '';
    const sw = d.switching ? ' [切替中]' : '';
    document.getElementById('summary').innerHTML =
      `GPU利用中: <b>${esc(d.active_app || 'なし')}</b>${esc(sw)}${esc(q)}`;
    const grid = document.getElementById('grid');
    grid.innerHTML = Object.entries(d.apps).map(([name, info]) => {
      const [label, cls] = badge(info);
      const isActive = d.active_app === name;
      const front = `http://127.0.0.1:${info.front_port}`;
      const detail = info.detail ? `<div class="muted" style="font-size:12px">${esc(info.detail)}</div>` : '';
      const errHtml = info.last_error ? `<div style="font-size:12px;color:var(--err)">${esc(info.last_error)}</div>` : '';
      const canStart = !info.starting && (!info.reachable || info.loaded === false);
      return `<div class="card ${isActive ? 'active' : ''}">
        <div class="row"><strong>${esc(name)}</strong><span class="pill ${cls}">${label}</span></div>
        <div class="muted" style="font-size:12px">表: <a href="${front}" target="_blank" rel="noopener">${front}</a> → 裏: :${info.backend_port}</div>
        <div class="muted" style="font-size:12px">解放方式: ${esc(info.release_mode)} / in-flight: ${info.inflight}</div>
        ${detail}${errHtml}
        <div class="btns">
          <button ${(busyAction||!canStart)?'disabled':''} onclick="act('/start',{app:'${name}'})">起動</button>
          <button ${busyAction?'disabled':''} onclick="act('/release',{app:'${name}'})">リソース解放</button>
          <button class="danger" ${busyAction?'disabled':''} onclick="act('/stop',{app:'${name}',force:false},'${name} を安全停止しますか？')">安全停止</button>
          <button class="danger" ${busyAction?'disabled':''} onclick="act('/stop',{app:'${name}',force:true},'${name} を強制停止します（実行中の処理は破棄されます）。よろしいですか？')">強制停止</button>
        </div>
      </div>`;
    }).join('');
  } catch (e) {
    document.getElementById('log').textContent = 'ステータス取得エラー: ' + e;
  }
}
async function act(path, body, confirmMsg) {
  if (confirmMsg && !confirm(confirmMsg)) return;
  busyAction = true;
  document.getElementById('log').textContent = `${path} ${JSON.stringify(body)} 実行中...`;
  await refresh();
  try {
    const r = await fetch(path, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(body) });
    const txt = await r.text();
    document.getElementById('log').textContent = `[${r.status}] ${txt}`;
  } catch (e) {
    document.getElementById('log').textContent = 'エラー: ' + e;
  } finally {
    busyAction = false;
    await refresh();
  }
}
refresh();
setInterval(() => { if (!busyAction) refresh(); }, 3000);
</script>
</body>
</html>
"""


def matches_app_marker(app: str, name: str, cmdline: str) -> bool:
    markers = APP_PROC_MARKERS.get(app, ())
    hay = f"{name} {cmdline}".lower()
    return any(m in hay for m in markers)


def load_config(path: Path = DEFAULT_CONFIG) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def normalize_path(path: str) -> str:
    clean = path.split("?", 1)[0].rstrip("/")
    if clean.startswith("/v1/v1/"):
        clean = clean[3:]
    return clean


def acemusic_ps_is_busy(data: Any) -> bool:
    """Check active generation or loading in `acemusic ps --json`."""
    if not isinstance(data, dict) or data.get("running") is False:
        return False
    readiness = data.get("readiness")
    if isinstance(readiness, str) and readiness.lower() not in ("", "ready"):
        return True
    for key in ("busy", "generating", "is_busy", "is_generating", "running_task"):
        if data.get(key) is True:
            return True
    for key in ("active_tasks", "running_tasks", "queued", "queue_len", "in_flight"):
        val = data.get(key)
        if isinstance(val, int) and not isinstance(val, bool) and val > 0:
            return True
    for key in ("generating", "tasks", "jobs", "active", "queue"):
        items = data.get(key)
        if isinstance(items, list):
            for item in items:
                if isinstance(item, dict):
                    st = str(item.get("status") or item.get("state") or "").lower()
                    if st not in ACEMUSIC_TERMINAL_STATES:
                        return True
                elif item:
                    return True
    return False


@dataclass
class _Waiter:
    app: str
    start_if_down: bool = True
    event: asyncio.Event = field(default_factory=asyncio.Event)
    progress: asyncio.Queue[dict[str, Any] | None] | None = None
    error: Exception | None = None
    cancelled: bool = False

    def emit(self, event: str, message: str, **extra: Any) -> None:
        if self.progress is not None:
            self.progress.put_nowait({"event": event, "message": message, **extra})


class GpuCoordinator:
    def __init__(self, config: dict[str, Any], session: aiohttp.ClientSession):
        self.cfg = config
        self.host: str = config.get("host", "127.0.0.1")
        self.apps: dict[str, dict[str, Any]] = config["apps"]
        self.poll_s: float = float(config.get("poll_interval_s", 0.5))
        self.release_timeout_s: float = float(config.get("release_timeout_s", 300.0))
        self.startup_timeout_s: float = float(config.get("startup_timeout_s", 180.0))
        self.comfy_grace_s: float = float(config.get("comfyui_prompt_grace_s", 1.5))
        self.session = session

        self.active_app: str | None = None
        self.switching: bool = False
        self.inflight: dict[str, int] = {name: 0 for name in self.apps}
        self.leases: dict[str, str] = {}
        self.waiters: deque[_Waiter] = deque()
        self.comfy_last_prompt_at: float = 0.0
        self.comfy_dirty: bool = True
        self._start_locks: dict[str, asyncio.Lock] = {name: asyncio.Lock() for name in self.apps}
        self._procs: dict[str, subprocess.Popen[Any]] = {}
        self._starting: set[str] = set()
        self._start_errors: dict[str, str] = {}
        self._start_tasks: dict[str, asyncio.Task[None]] = {}
        self._wake = asyncio.Event()
        self._sched_task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._sched_task is None:
            self._sched_task = asyncio.create_task(self._scheduler_loop(), name="gpu-scheduler")

    async def close(self) -> None:
        for task in list(self._start_tasks.values()):
            task.cancel()
        if self._start_tasks:
            await asyncio.gather(*self._start_tasks.values(), return_exceptions=True)
            self._start_tasks.clear()
        if self._sched_task is not None:
            self._sched_task.cancel()
            try:
                await self._sched_task
            except asyncio.CancelledError:
                pass
            self._sched_task = None

    def backend_url(self, app: str) -> str:
        return f"http://{self.host}:{self.apps[app]['backend_port']}"

    def front_url(self, app: str) -> str:
        return f"http://{self.host}:{self.apps[app]['front_port']}"

    async def is_port_open(self, app: str, timeout: float = 0.5) -> bool:
        port = int(self.apps[app]["backend_port"])
        try:
            _, writer = await asyncio.wait_for(asyncio.open_connection(self.host, port), timeout=timeout)
            writer.close()
            await writer.wait_closed()
            return True
        except OSError:
            return False
        except asyncio.TimeoutError:
            return False

    async def _run_cmd(self, cmd: list[str], env: dict[str, str] | None = None,
                       cwd: str | None = None, timeout: float = 60.0) -> tuple[int, str, str]:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=cwd,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            raise TimeoutError(f"command timed out after {timeout}s: {' '.join(cmd)}")
        return proc.returncode or 0, out.decode("utf-8", "replace"), err.decode("utf-8", "replace")

    async def is_backend_busy(self, app: str) -> bool:
        if self.inflight.get(app, 0) > 0:
            return True
        mode = self.apps[app]["release_mode"]
        url = self.backend_url(app)
        if mode == "strata_unload":
            try:
                async with self.session.get(f"{url}/status", timeout=aiohttp.ClientTimeout(total=2.0)) as r:
                    if r.status == 200:
                        data = await r.json()
                        return bool(data.get("busy")) or int(data.get("queued") or 0) > 0
            except Exception:
                return False
            return False
        if mode == "comfyui_free":
            if time.monotonic() - self.comfy_last_prompt_at < self.comfy_grace_s:
                return True
            try:
                async with self.session.get(f"{url}/queue", timeout=aiohttp.ClientTimeout(total=2.0)) as r:
                    if r.status == 200:
                        data = await r.json()
                        busy = bool(data.get("queue_running") or data.get("queue_pending"))
                        if busy:
                            self.comfy_dirty = True
                        return busy
            except Exception:
                return False
            return False
        if mode == "acemusic_stop":
            if not await self.is_port_open(app):
                return False
            # Optional custom HTTP status endpoint for tests or direct probes
            status_path = self.apps[app].get("status_path")
            if status_path:
                try:
                    async with self.session.get(f"{url}{status_path}", timeout=aiohttp.ClientTimeout(total=2.0)) as r:
                        if r.status == 200:
                            return acemusic_ps_is_busy(await r.json())
                except Exception:
                    return False
            exe = self.apps[app].get("exe")
            if not exe:
                return False
            env = {**os.environ, "ACEMUSIC_HOST": url}
            try:
                rc, out, _ = await self._run_cmd([exe, "ps", "--json"], env=env, timeout=10.0)
                if rc == 0 and out.strip():
                    return acemusic_ps_is_busy(json.loads(out))
            except Exception as exc:
                LOG.warning("acemusic ps failed: %s", exc)
            return False
        return False

    async def wait_until_idle(self, app: str, notify_waiters: list[_Waiter] | None = None) -> None:
        deadline = time.monotonic() + self.release_timeout_s
        notified = False
        while await self.is_backend_busy(app):
            if not notified:
                notified = True
                LOG.info("Waiting for %s to become idle before releasing GPU...", app)
                for w in notify_waiters or ():
                    w.emit("waiting_idle", f"{app} の処理完了を待機中...", blocking_app=app)
            if time.monotonic() >= deadline:
                raise TimeoutError(f"timed out waiting for {app} to finish after {self.release_timeout_s:.0f}s")
            await asyncio.sleep(self.poll_s)

    async def release_app(self, app: str, notify_waiters: list[_Waiter] | None = None) -> str:
        await self.wait_until_idle(app, notify_waiters)
        mode = self.apps[app]["release_mode"]
        url = self.backend_url(app)
        if not await self.is_port_open(app):
            if self.active_app == app:
                self.active_app = None
            return "not_running"

        if mode == "strata_unload":
            # Skip /unload if already unloaded
            try:
                async with self.session.get(f"{url}/health", timeout=aiohttp.ClientTimeout(total=2.0)) as r:
                    if r.status == 200:
                        health = await r.json()
                        if health.get("loaded") is False:
                            if self.active_app == app:
                                self.active_app = None
                            return "already_unloaded"
            except Exception:
                pass
            for w in notify_waiters or ():
                w.emit("releasing", "strata のモデルをアンロード中...", target_app=app)
            LOG.info("Unloading Strata model (keeping server process)...")
            deadline = time.monotonic() + self.release_timeout_s
            while True:
                wait_left = max(1, int(deadline - time.monotonic()))
                async with self.session.post(
                    f"{url}/unload?wait={wait_left}",
                    headers={"Content-Type": "application/json"},
                    data=b"{}",
                    timeout=aiohttp.ClientTimeout(total=wait_left + 15),
                ) as r:
                    if r.status == 200:
                        data = await r.json()
                        if self.active_app == app:
                            self.active_app = None
                        return str(data.get("status", "unloaded"))
                    if r.status == 409 and time.monotonic() < deadline:
                        await asyncio.sleep(self.poll_s)
                        continue
                    text = await r.text()
                    raise RuntimeError(f"Strata /unload failed ({r.status}): {text[:200]}")

        if mode == "comfyui_free":
            if not self.comfy_dirty:
                if self.active_app == app:
                    self.active_app = None
                return "already_freed"
            for w in notify_waiters or ():
                w.emit("releasing", "ComfyUI の VRAM/RAM を解放中 (/free)...", target_app=app)
            LOG.info("Freeing ComfyUI models and memory via POST /free...")
            async with self.session.post(
                f"{url}/free",
                json={"unload_models": True, "free_memory": True},
                timeout=aiohttp.ClientTimeout(total=30.0),
            ) as r:
                if r.status >= 400:
                    text = await r.text()
                    raise RuntimeError(f"ComfyUI /free failed ({r.status}): {text[:200]}")
            self.comfy_dirty = False
            if self.active_app == app:
                self.active_app = None
            return "freed"

        if mode == "acemusic_stop":
            for w in notify_waiters or ():
                w.emit("releasing", "ACE Music サービスを停止してリソース解放中...", target_app=app)
            LOG.info("Stopping ACE Music service on %s...", url)
            stop_cmd = self.apps[app].get("stop_cmd")
            if stop_cmd:
                rc, _, err = await self._run_cmd(list(stop_cmd), timeout=60.0)
                if rc != 0:
                    raise RuntimeError(f"ACE Music stop_cmd failed ({rc}): {err.strip()[:200]}")
            else:
                exe = self.apps[app]["exe"]
                env = {**os.environ, "ACEMUSIC_HOST": url}
                rc, _, err = await self._run_cmd([exe, "service", "stop"], env=env, timeout=60.0)
                if rc != 0 and await self.is_port_open(app):
                    raise RuntimeError(f"acemusic service stop failed ({rc}): {err.strip()[:200]}")
            deadline = time.monotonic() + 30.0
            while await self.is_port_open(app) and time.monotonic() < deadline:
                await asyncio.sleep(0.25)
            if self.active_app == app:
                self.active_app = None
            return "stopped"

        return "unsupported"

    async def ensure_backend_started(self, app: str, notify_waiters: list[_Waiter] | None = None) -> None:
        if await self.is_port_open(app):
            return
        async with self._start_locks[app]:
            if await self.is_port_open(app):
                return
            cfg = self.apps[app]
            mode = cfg["release_mode"]
            url = self.backend_url(app)

            if mode == "acemusic_stop":
                for w in notify_waiters or ():
                    w.emit("starting", "ACE Music サービスを起動中...", target_app=app)
                LOG.info("Starting ACE Music service on %s...", url)
                start_cmd = cfg.get("start_cmd")
                if start_cmd:
                    rc, _, err = await self._run_cmd(list(start_cmd), timeout=self.startup_timeout_s)
                else:
                    exe = cfg["exe"]
                    env = {**os.environ, "ACEMUSIC_HOST": url}
                    rc, _, err = await self._run_cmd(
                        [exe, "service", "start", "--port", str(cfg["backend_port"])],
                        env=env,
                        timeout=self.startup_timeout_s,
                    )
                if rc != 0:
                    raise RuntimeError(f"ACE Music start failed ({rc}): {err.strip()[:300]}")
            else:
                cmd = cfg.get("auto_start_cmd")
                if not cmd:
                    raise RuntimeError(
                        f"{app} backend is not running on {url}. Start {app} on port {cfg['backend_port']} first."
                    )
                for w in notify_waiters or ():
                    w.emit("starting", f"{app} をバックエンド起動中...", target_app=app)
                LOG.info("Spawning %s backend: %s", app, cmd)
                log_dir = ROOT / "logs"
                log_dir.mkdir(parents=True, exist_ok=True)
                log_file = open(log_dir / f"{app}.log", "ab")
                kwargs: dict[str, Any] = {
                    "cwd": cfg.get("cwd"),
                    "stdout": log_file,
                    "stderr": subprocess.STDOUT,
                    "stdin": subprocess.DEVNULL,
                }
                if os.name == "nt":
                    kwargs["creationflags"] = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
                proc = subprocess.Popen(cmd, **kwargs)
                log_file.close()
                self._procs[app] = proc

            deadline = time.monotonic() + self.startup_timeout_s
            while time.monotonic() < deadline:
                if await self.is_port_open(app):
                    return
                proc = self._procs.get(app)
                if proc is not None and proc.poll() is not None:
                    raise RuntimeError(f"{app} exited during startup (code {proc.returncode}); check logs/{app}.log")
                await asyncio.sleep(self.poll_s)
            raise TimeoutError(f"{app} did not open port {cfg['backend_port']} within {self.startup_timeout_s:.0f}s")

    async def acquire(
        self,
        app: str,
        *,
        start_if_down: bool = True,
        progress: asyncio.Queue[dict[str, Any] | None] | None = None,
    ) -> None:
        if app not in self.apps:
            raise ValueError(f"unknown app: {app}")
        # Fast path: same app active, nobody waiting, backend alive
        if not self.switching and not self.waiters and self.active_app == app:
            if not start_if_down or await self.is_port_open(app):
                self.inflight[app] += 1
                return

        waiter = _Waiter(app=app, start_if_down=start_if_down, progress=progress)
        self.waiters.append(waiter)
        pos = len(self.waiters)
        if self.active_app and self.active_app != app:
            waiter.emit(
                "queued",
                f"{self.active_app} が使用中のためキュー登録しました (待ち位置: {pos})",
                active_app=self.active_app,
                position=pos,
            )
        elif self.switching or pos > 1:
            waiter.emit("queued", f"GPU 切替待機中 (待ち位置: {pos})", position=pos)
        self._wake.set()
        try:
            await waiter.event.wait()
        except asyncio.CancelledError:
            waiter.cancelled = True
            raise
        if waiter.error is not None:
            raise waiter.error

    def release_inflight(self, app: str) -> None:
        self.inflight[app] = max(0, self.inflight.get(app, 0) - 1)
        self._wake.set()

    def create_lease(self, app: str) -> str:
        lease_id = uuid.uuid4().hex
        self.leases[lease_id] = app
        return lease_id

    def drop_lease(self, lease_id: str) -> bool:
        app = self.leases.pop(lease_id, None)
        if app is None:
            return False
        self.release_inflight(app)
        return True

    async def _scheduler_loop(self) -> None:
        while True:
            while not self.waiters:
                self._wake.clear()
                await self._wake.wait()
            while self.waiters and self.waiters[0].cancelled:
                self.waiters.popleft()
            if not self.waiters:
                continue

            head = self.waiters[0]
            target = head.app
            # Collect consecutive waiters at head for the same app (preserves strict FIFO across apps)
            batch: list[_Waiter] = []
            for w in self.waiters:
                if w.cancelled:
                    continue
                if w.app == target:
                    batch.append(w)
                else:
                    break

            self.switching = True
            err: Exception | None = None
            try:
                need_switch = self.active_app != target
                if need_switch:
                    for other in self.apps:
                        if other == target:
                            continue
                        await self.release_app(other, notify_waiters=batch)
                if any(w.start_if_down for w in batch):
                    await self.ensure_backend_started(target, notify_waiters=batch)
                if self.apps[target]["release_mode"] == "comfyui_free":
                    self.comfy_dirty = True
                self.active_app = target
            except Exception as exc:
                LOG.exception("GPU switch to %s failed", target)
                err = exc
            finally:
                self.switching = False

            # Drain the batch from front of deque
            admitted = 0
            while self.waiters and (self.waiters[0].cancelled or self.waiters[0].app == target):
                w = self.waiters.popleft()
                if w.cancelled:
                    continue
                if err is not None:
                    w.error = err
                else:
                    self.inflight[target] += 1
                    admitted += 1
                w.event.set()
            if err is None and admitted == 0:
                # All waiters in batch cancelled before admission
                pass

    async def _find_port_pids(self, port: int) -> list[tuple[int, str, str]]:
        """Return [(pid, name, cmdline)] listening on local TCP `port`."""
        if os.name != "nt":
            return []
        rc, out, _ = await self._run_cmd(["netstat", "-ano", "-p", "TCP"], timeout=5.0)
        if rc != 0:
            return []
        pids: set[int] = set()
        suffix = f":{port}"
        for line in out.splitlines():
            parts = line.split()
            if len(parts) >= 5 and parts[0].upper() == "TCP" and parts[3].upper() == "LISTENING":
                if parts[1].endswith(suffix) and parts[4].isdigit():
                    pid = int(parts[4])
                    if pid > 0 and pid != os.getpid():
                        pids.add(pid)
        if not pids:
            return []
        filt = " OR ".join(f"ProcessId={p}" for p in sorted(pids))
        ps = (
            f"Get-CimInstance Win32_Process -Filter \"{filt}\" "
            "| Select-Object ProcessId, Name, CommandLine | ConvertTo-Json -Compress"
        )
        rc2, out2, _ = await self._run_cmd(["powershell", "-NoProfile", "-Command", ps], timeout=8.0)
        if rc2 != 0 or not out2.strip():
            return []
        raw = json.loads(out2)
        rows = raw if isinstance(raw, list) else [raw]
        return [
            (int(r["ProcessId"]), str(r.get("Name") or ""), str(r.get("CommandLine") or ""))
            for r in rows if isinstance(r, dict) and r.get("ProcessId") is not None
        ]

    async def _terminate_pid_tree(self, app: str, pid: int, force: bool) -> bool:
        if os.name == "nt":
            if not force:
                await self._run_cmd(["taskkill", "/PID", str(pid), "/T"], timeout=10.0)
                deadline = time.monotonic() + 5.0
                while await self.is_port_open(app) and time.monotonic() < deadline:
                    await asyncio.sleep(0.25)
                if not await self.is_port_open(app):
                    return True
            await self._run_cmd(["taskkill", "/PID", str(pid), "/T", "/F"], timeout=10.0)
            deadline = time.monotonic() + 5.0
            while await self.is_port_open(app) and time.monotonic() < deadline:
                await asyncio.sleep(0.25)
            return not await self.is_port_open(app)
        return False

    async def stop_app(self, app: str, force: bool = False) -> str:
        """Safely stop an app's backend process (graceful first, then forced if needed)."""
        cfg = self.apps[app]
        mode = cfg["release_mode"]
        url = self.backend_url(app)
        port = int(cfg["backend_port"])
        up = await self.is_port_open(app)

        if not up and app not in self._procs:
            if self.active_app == app:
                self.active_app = None
            return "not_running"

        LOG.info("Kill switch invoked for %s (force=%s)", app, force)
        if up:
            if mode == "strata_unload":
                if not force:
                    try:
                        async with self.session.post(
                            f"{url}/unload?wait=10",
                            headers={"Content-Type": "application/json"},
                            data=b"{}",
                            timeout=aiohttp.ClientTimeout(total=12.0),
                        ):
                            pass
                    except Exception:
                        pass
                exe = cfg.get("exe")
                if exe and os.path.exists(exe):
                    cmd = ["cmd.exe", "/c", exe, "launch", "--stop"] if os.name == "nt" else [exe, "launch", "--stop"]
                    try:
                        await self._run_cmd(cmd, timeout=15.0)
                    except Exception:
                        pass
            elif mode == "comfyui_free":
                try:
                    async with self.session.post(f"{url}/interrupt", json={}, timeout=aiohttp.ClientTimeout(total=3.0)):
                        pass
                except Exception:
                    pass
                if not force:
                    try:
                        async with self.session.post(
                            f"{url}/free",
                            json={"unload_models": True, "free_memory": True},
                            timeout=aiohttp.ClientTimeout(total=5.0),
                        ):
                            pass
                    except Exception:
                        pass
            elif mode == "acemusic_stop":
                stop_cmd = cfg.get("stop_cmd")
                if stop_cmd:
                    try:
                        await self._run_cmd(list(stop_cmd), timeout=20.0)
                    except Exception:
                        pass
                elif cfg.get("exe"):
                    env = {**os.environ, "ACEMUSIC_HOST": url}
                    try:
                        await self._run_cmd([cfg["exe"], "service", "stop"], env=env, timeout=20.0)
                    except Exception:
                        pass

        # Stop tracked subprocess if we spawned it
        proc = self._procs.pop(app, None)
        if proc is not None and proc.poll() is None:
            await self._terminate_pid_tree(app, proc.pid, force=force)

        # Verify backend port closed; if still open, terminate verified owning PIDs
        stopped_pids: list[int] = []
        skipped_pids: list[int] = []
        if await self.is_port_open(app):
            for pid, name, cmdline in await self._find_port_pids(port):
                if matches_app_marker(app, name, cmdline):
                    await self._terminate_pid_tree(app, pid, force=force)
                    stopped_pids.append(pid)
                else:
                    LOG.warning("Refusing to kill unmatched PID %s (%s) on port %s", pid, name, port)
                    skipped_pids.append(pid)

        if mode == "comfyui_free":
            self.comfy_dirty = False
        if self.active_app == app:
            self.active_app = None
        still_open = await self.is_port_open(app)
        if still_open and skipped_pids:
            return f"refused_unmatched_pid:{skipped_pids}"
        return "stopped" if not still_open else "stop_incomplete"

    async def start_app_async(self, app: str) -> str:
        """Start an app (or reload unloaded Strata) in a background task so HTTP callers don't time out."""
        if app in self._starting:
            return "already_starting"
        up = await self.is_port_open(app)
        reload_strata = False
        if up:
            if self.apps[app]["release_mode"] == "strata_unload":
                try:
                    async with self.session.get(
                        f"{self.backend_url(app)}/health", timeout=aiohttp.ClientTimeout(total=2.0)
                    ) as r:
                        if r.status == 200 and (await r.json()).get("loaded") is False:
                            reload_strata = True
                except Exception:
                    pass
            if not reload_strata:
                return "already_running"

        self._starting.add(app)
        self._start_errors.pop(app, None)

        async def _worker() -> None:
            acquired = False
            try:
                if app == "comfyui":
                    await self.ensure_backend_started("comfyui")
                else:
                    await self.acquire(app, start_if_down=not reload_strata)
                    acquired = True
                    if reload_strata:
                        async with self.session.post(
                            f"{self.backend_url(app)}/load",
                            headers={"Content-Type": "application/json"},
                            data=b"{}",
                            timeout=aiohttp.ClientTimeout(total=self.startup_timeout_s),
                        ) as r:
                            if r.status >= 400:
                                raise RuntimeError(f"Strata /load failed ({r.status}): {(await r.text())[:200]}")
            except Exception as exc:
                LOG.warning("Background start for %s failed: %s", app, exc)
                self._start_errors[app] = str(exc)
            finally:
                if acquired:
                    self.release_inflight(app)
                self._starting.discard(app)
                self._start_tasks.pop(app, None)

        self._start_tasks[app] = asyncio.create_task(_worker(), name=f"start-{app}")
        return "starting"

    async def status_snapshot(self, probe: bool = False) -> dict[str, Any]:
        apps_info: dict[str, Any] = {}
        for name, cfg in self.apps.items():
            entry: dict[str, Any] = {
                "front_port": cfg["front_port"],
                "backend_port": cfg["backend_port"],
                "inflight": self.inflight.get(name, 0),
                "release_mode": cfg["release_mode"],
                "starting": name in self._starting,
            }
            if name in self._start_errors:
                entry["last_error"] = self._start_errors[name]
            if probe:
                up = await self.is_port_open(name)
                entry["reachable"] = up
                entry["busy"] = await self.is_backend_busy(name) if up else False
                if up:
                    url = self.backend_url(name)
                    mode = cfg["release_mode"]
                    if mode == "strata_unload":
                        try:
                            async with self.session.get(f"{url}/health", timeout=aiohttp.ClientTimeout(total=1.5)) as r:
                                if r.status == 200:
                                    h = await r.json()
                                    entry["loaded"] = bool(h.get("loaded", True))
                                    if h.get("model"):
                                        entry["detail"] = f"model: {h['model']}"
                        except Exception:
                            pass
                    elif mode == "comfyui_free":
                        try:
                            async with self.session.get(f"{url}/queue", timeout=aiohttp.ClientTimeout(total=1.5)) as r:
                                if r.status == 200:
                                    q = await r.json()
                                    entry["detail"] = f"running: {len(q.get('queue_running') or [])}, pending: {len(q.get('queue_pending') or [])}"
                        except Exception:
                            pass
            apps_info[name] = entry
        return {
            "active_app": self.active_app,
            "switching": self.switching,
            "queue_len": sum(1 for w in self.waiters if not w.cancelled),
            "queue": [w.app for w in self.waiters if not w.cancelled],
            "leases": len(self.leases),
            "apps": apps_info,
        }


def _needs_gpu(app: str, method: str, path: str) -> bool:
    norm = normalize_path(path)
    if app == "strata":
        return method == "POST" and norm in STRATA_GPU_PATHS
    if app == "comfyui":
        return method == "POST" and norm in COMFYUI_GPU_PATHS
    if app == "acemusic":
        return method not in ("OPTIONS", "HEAD")
    return True


def _filter_headers(headers: Any) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in headers.items():
        if k.lower() not in HOP_BY_HOP:
            out[k] = v
    return out


class AppProxy:
    def __init__(self, app_name: str, coord: GpuCoordinator):
        self.app_name = app_name
        self.coord = coord

    async def _proxy_ws(self, request: web.Request, target_url: str) -> web.StreamResponse:
        ws_client = web.WebSocketResponse(autoping=True)
        await ws_client.prepare(request)
        headers = {
            k: v for k, v in request.headers.items()
            if k.lower() not in HOP_BY_HOP
            and not k.lower().startswith("sec-websocket-")
            and k.lower() != "host"
        }
        try:
            async with self.coord.session.ws_connect(target_url, headers=headers, autoping=True) as ws_up:
                async def c2u() -> None:
                    async for msg in ws_client:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await ws_up.send_str(msg.data)
                        elif msg.type == aiohttp.WSMsgType.BINARY:
                            await ws_up.send_bytes(msg.data)
                        elif msg.type == aiohttp.WSMsgType.CLOSE:
                            await ws_up.close(code=msg.data or 1000)
                            break

                async def u2c() -> None:
                    async for msg in ws_up:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await ws_client.send_str(msg.data)
                        elif msg.type == aiohttp.WSMsgType.BINARY:
                            await ws_client.send_bytes(msg.data)
                        elif msg.type == aiohttp.WSMsgType.CLOSE:
                            await ws_client.close(code=msg.data or 1000)
                            break

                t1 = asyncio.create_task(c2u())
                t2 = asyncio.create_task(u2c())
                done, pending = await asyncio.wait({t1, t2}, return_when=asyncio.FIRST_COMPLETED)
                for p in pending:
                    p.cancel()
                for d in done:
                    d.exception() if not d.cancelled() else None
        except Exception as exc:
            LOG.debug("[%s] ws proxy ended: %s", self.app_name, exc)
            if not ws_client.closed:
                await ws_client.close(code=1011, message=b"upstream closed")
        return ws_client

    async def handle(self, request: web.Request) -> web.StreamResponse:
        app = self.app_name
        is_ws = request.headers.get("Upgrade", "").lower() == "websocket"
        needs_gpu = _needs_gpu(app, request.method, request.path)
        acquired = False

        # For ACE Music: even GET / (WebUI) needs GPU if backend is stopped (startup loads models),
        # but if backend is already up, read-only GETs pass straight through without queueing.
        if app == "acemusic" and request.method == "GET" and await self.coord.is_port_open(app):
            needs_gpu = False

        try:
            if needs_gpu:
                await self.coord.acquire(app, start_if_down=True)
                acquired = True
            elif app == "comfyui" and not await self.coord.is_port_open(app):
                # Start ComfyUI server on demand for WebUI / /object_info without evicting active GPU app
                await self.coord.ensure_backend_started(app)

            target_url = f"{self.coord.backend_url(app)}{request.raw_path}"
            if is_ws:
                return await self._proxy_ws(request, target_url)

            body = await request.read()
            fwd_headers = _filter_headers(request.headers)
            # Remove Content-Length so aiohttp recalculates accurately
            for k in list(fwd_headers):
                if k.lower() == "content-length":
                    fwd_headers.pop(k)

            timeout = aiohttp.ClientTimeout(total=None, connect=15.0, sock_connect=15.0, sock_read=None)
            async with self.coord.session.request(
                request.method,
                target_url,
                headers=fwd_headers,
                data=body if body else None,
                allow_redirects=False,
                timeout=timeout,
            ) as upstream:
                if app == "comfyui" and needs_gpu and 200 <= upstream.status < 300:
                    self.coord.comfy_last_prompt_at = time.monotonic()

                resp_headers = _filter_headers(upstream.headers)
                for k in list(resp_headers):
                    if k.lower() == "content-length":
                        resp_headers.pop(k)
                resp = web.StreamResponse(status=upstream.status, headers=resp_headers)
                await resp.prepare(request)
                async for chunk in upstream.content.iter_any():
                    if chunk:
                        await resp.write(chunk)
                await resp.write_eof()
                return resp
        except aiohttp.ClientError as exc:
            return web.json_response(
                {"error": {"type": "upstream_error", "message": f"[{app}] backend unreachable: {exc}"}},
                status=502,
            )
        except Exception as exc:
            LOG.warning("[%s] proxy error: %s", app, exc)
            return web.json_response(
                {"error": {"type": "hub_error", "message": str(exc)}},
                status=503,
            )
        finally:
            if acquired:
                self.coord.release_inflight(app)


def build_control_app(coord: GpuCoordinator) -> web.Application:
    app = web.Application()
    ctl_port = int(coord.cfg["control_port"])
    allowed_origins = {
        f"http://{coord.host}:{ctl_port}",
        f"http://127.0.0.1:{ctl_port}",
        f"http://localhost:{ctl_port}",
    }

    def check_origin(request: web.Request) -> web.Response | None:
        origin = (request.headers.get("Origin") or "").rstrip("/")
        if origin and origin.lower() not in allowed_origins:
            return web.json_response({"error": f"forbidden origin: {origin}"}, status=403)
        return None

    async def handle_dashboard(_: web.Request) -> web.Response:
        return web.Response(text=DASHBOARD_HTML, content_type="text/html", charset="utf-8")

    async def handle_status(request: web.Request) -> web.Response:
        probe = request.query.get("probe", "0").lower() in ("1", "true", "yes")
        return web.json_response(await coord.status_snapshot(probe=probe))

    async def handle_acquire(request: web.Request) -> web.StreamResponse:
        denied = check_origin(request)
        if denied is not None:
            return denied
        data = await request.json() if request.can_read_body else {}
        target = str(data.get("app") or "").strip().lower()
        if target not in coord.apps:
            return web.json_response({"error": f"unknown app: {target!r}"}, status=400)
        want_lease = bool(data.get("lease", True))
        start_if_down = bool(data.get("start", True))

        resp = web.StreamResponse(status=200, headers={"Content-Type": "application/x-ndjson"})
        await resp.prepare(request)
        q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
        created_lease: list[str] = []
        ready_sent = False

        async def do_acquire() -> None:
            try:
                await coord.acquire(target, start_if_down=start_if_down, progress=q)
                lease_id = coord.create_lease(target) if want_lease else None
                if lease_id is not None:
                    created_lease.append(lease_id)
                if not want_lease:
                    coord.release_inflight(target)
                await q.put({
                    "event": "ready",
                    "app": target,
                    "lease_id": lease_id,
                    "front_url": coord.front_url(target),
                    "backend_url": coord.backend_url(target),
                })
            except Exception as exc:
                await q.put({"event": "error", "message": str(exc)})
            finally:
                await q.put(None)

        task = asyncio.create_task(do_acquire())
        try:
            while True:
                item = await q.get()
                if item is None:
                    break
                await resp.write((json.dumps(item, ensure_ascii=False) + "\n").encode("utf-8"))
                if item.get("event") == "ready":
                    ready_sent = True
        except (ConnectionResetError, asyncio.CancelledError):
            task.cancel()
            raise
        finally:
            if not task.done():
                task.cancel()
            if not ready_sent and created_lease:
                coord.drop_lease(created_lease[0])
        await resp.write_eof()
        return resp

    async def handle_release_lease(request: web.Request) -> web.Response:
        denied = check_origin(request)
        if denied is not None:
            return denied
        data = await request.json() if request.can_read_body else {}
        lease_id = str(data.get("lease_id") or "")
        ok = coord.drop_lease(lease_id)
        return web.json_response({"released": ok})

    async def handle_release(request: web.Request) -> web.Response:
        denied = check_origin(request)
        if denied is not None:
            return denied
        data = await request.json() if request.can_read_body else {}
        target = str(data.get("app") or "all").strip().lower()
        targets = list(coord.apps) if target == "all" else [target]
        if any(t not in coord.apps for t in targets):
            return web.json_response({"error": f"unknown app: {target!r}"}, status=400)
        results: dict[str, str] = {}
        for name in targets:
            results[name] = await coord.release_app(name)
        return web.json_response({"results": results})

    async def handle_start(request: web.Request) -> web.Response:
        denied = check_origin(request)
        if denied is not None:
            return denied
        data = await request.json() if request.can_read_body else {}
        target = str(data.get("app") or "").strip().lower()
        if target not in coord.apps:
            return web.json_response({"error": f"unknown app: {target!r}"}, status=400)
        state = await coord.start_app_async(target)
        code = 202 if state in ("starting", "already_starting") else 200
        return web.json_response({"app": target, "status": state}, status=code)

    async def handle_stop(request: web.Request) -> web.Response:
        denied = check_origin(request)
        if denied is not None:
            return denied
        data = await request.json() if request.can_read_body else {}
        target = str(data.get("app") or "all").strip().lower()
        force = bool(data.get("force", False))
        targets = list(coord.apps) if target == "all" else [target]
        if any(t not in coord.apps for t in targets):
            return web.json_response({"error": f"unknown app: {target!r}"}, status=400)
        results: dict[str, str] = {}
        for name in targets:
            results[name] = await coord.stop_app(name, force=force)
        return web.json_response({"results": results})

    app.router.add_get("/", handle_dashboard)
    app.router.add_get("/status", handle_status)
    app.router.add_post("/acquire", handle_acquire)
    app.router.add_post("/release_lease", handle_release_lease)
    app.router.add_post("/release", handle_release)
    app.router.add_post("/start", handle_start)
    app.router.add_post("/stop", handle_stop)
    return app


def build_proxy_app(app_name: str, coord: GpuCoordinator) -> web.Application:
    proxy = AppProxy(app_name, coord)
    app = web.Application(client_max_size=0)
    app.router.add_route("*", "/{tail:.*}", proxy.handle)
    return app


class HubServer:
    def __init__(self, config: dict[str, Any]):
        self.cfg = config
        self.session: aiohttp.ClientSession | None = None
        self.coord: GpuCoordinator | None = None
        self._runners: list[web.AppRunner] = []

    async def start(self) -> None:
        connector = aiohttp.TCPConnector(limit=0, force_close=False)
        self.session = aiohttp.ClientSession(connector=connector, auto_decompress=False)
        self.coord = GpuCoordinator(self.cfg, self.session)
        self.coord.start()
        host = self.cfg.get("host", "127.0.0.1")

        # Start control server
        ctl_runner = web.AppRunner(build_control_app(self.coord), access_log=None)
        await ctl_runner.setup()
        self._runners.append(ctl_runner)
        ctl_site = web.TCPSite(ctl_runner, host, int(self.cfg["control_port"]))
        await ctl_site.start()
        LOG.info("Control API listening on http://%s:%s", host, self.cfg["control_port"])

        # Start one reverse proxy listener per app
        for name, app_cfg in self.cfg["apps"].items():
            runner = web.AppRunner(build_proxy_app(name, self.coord), access_log=None)
            await runner.setup()
            self._runners.append(runner)
            site = web.TCPSite(runner, host, int(app_cfg["front_port"]))
            await site.start()
            LOG.info(
                "Proxy [%s] http://%s:%s -> http://%s:%s",
                name, host, app_cfg["front_port"], host, app_cfg["backend_port"],
            )

    async def stop(self) -> None:
        if self.coord is not None:
            await self.coord.close()
        for runner in reversed(self._runners):
            await runner.cleanup()
        self._runners.clear()
        if self.session is not None:
            await self.session.close()
            self.session = None


async def run_forever(config_path: Path) -> None:
    cfg = load_config(config_path)
    server = HubServer(cfg)
    await server.start()
    stop_event = asyncio.Event()
    try:
        await stop_event.wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        LOG.info("Shutting down GPU Apps Hub...")
        await server.stop()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="GPU Apps Hub reverse proxy & coordinator")
    ap.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    ap.add_argument("--log-file", type=Path, default=None)
    ap.add_argument("--debug", action="store_true")
    args = ap.parse_args(argv)
    handlers: list[logging.Handler] = []
    if sys.stderr is not None:
        handlers.append(logging.StreamHandler(sys.stderr))
    log_file = args.log_file or (ROOT / "logs" / "hub.log" if sys.stderr is None else None)
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(RotatingFileHandler(log_file, maxBytes=2 * 1024 * 1024, backupCount=2, encoding="utf-8"))
    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=handlers or None,
    )
    try:
        asyncio.run(run_forever(args.config))
    except KeyboardInterrupt:
        return 0
    except Exception:
        LOG.exception("Fatal error in GPU Apps Hub")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

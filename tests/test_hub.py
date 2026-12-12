"""End-to-end tests for GPU Apps Hub using mock HTTP/SSE/WebSocket backends."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import socket
import sys
import unittest

import aiohttp
from aiohttp import web

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import hub  # noqa: E402
import hub_cli  # noqa: E402


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class MockStrata:
    def __init__(self, port: int):
        self.port = port
        self.loaded = True
        self.busy = False
        self.unload_calls = 0
        self.chat_calls = 0
        self.hold_chat = asyncio.Event()
        self.hold_chat.set()
        self.chat_started = asyncio.Event()
        self._runner: web.AppRunner | None = None

    async def start(self) -> None:
        app = web.Application()

        async def health(_: web.Request) -> web.Response:
            return web.json_response({"status": "ok", "loaded": self.loaded})

        async def status(_: web.Request) -> web.Response:
            return web.json_response({"busy": self.busy, "queued": 0})

        async def models(_: web.Request) -> web.Response:
            return web.json_response({"object": "list", "data": [{"id": "mock-llm"}]})

        async def unload(request: web.Request) -> web.Response:
            if not request.headers.get("Content-Type", "").startswith("application/json"):
                return web.json_response({"error": "send application/json"}, status=415)
            if self.busy:
                return web.json_response({"status": "busy"}, status=409)
            self.loaded = False
            self.unload_calls += 1
            return web.json_response({"status": "unloaded"})

        async def load(request: web.Request) -> web.Response:
            if not request.headers.get("Content-Type", "").startswith("application/json"):
                return web.json_response({"error": "send application/json"}, status=415)
            self.loaded = True
            return web.json_response({"status": "loaded"})

        async def chat(request: web.Request) -> web.StreamResponse:
            body = await request.json()
            self.loaded = True
            self.busy = True
            self.chat_calls += 1
            self.chat_started.set()
            try:
                if body.get("stream"):
                    resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream"})
                    await resp.prepare(request)
                    await resp.write(b'data: {"delta":"hi"}\n\n')
                    await self.hold_chat.wait()
                    await resp.write(b'data: [DONE]\n\n')
                    await resp.write_eof()
                    return resp
                await self.hold_chat.wait()
                return web.json_response({"choices": [{"message": {"content": "ok"}}]})
            finally:
                self.busy = False

        app.router.add_get("/health", health)
        app.router.add_get("/status", status)
        app.router.add_get("/v1/models", models)
        app.router.add_post("/unload", unload)
        app.router.add_post("/load", load)
        app.router.add_post("/v1/chat/completions", chat)
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        await web.TCPSite(self._runner, "127.0.0.1", self.port).start()

    async def stop(self) -> None:
        if self._runner:
            await self._runner.cleanup()


class MockComfyUI:
    def __init__(self, port: int):
        self.port = port
        self.running_jobs: list[str] = []
        self.free_calls: list[dict] = []
        self.prompt_calls = 0
        self._runner: web.AppRunner | None = None

    async def start(self) -> None:
        app = web.Application()

        async def queue(_: web.Request) -> web.Response:
            return web.json_response({"queue_running": list(self.running_jobs), "queue_pending": []})

        async def obj_info(_: web.Request) -> web.Response:
            return web.json_response({"CheckpointLoaderSimple": {}})

        async def prompt(_: web.Request) -> web.Response:
            self.prompt_calls += 1
            job_id = f"job-{self.prompt_calls}"
            self.running_jobs.append(job_id)

            async def finish_later() -> None:
                await asyncio.sleep(0.25)
                if job_id in self.running_jobs:
                    self.running_jobs.remove(job_id)

            asyncio.create_task(finish_later())
            return web.json_response({"prompt_id": job_id})

        async def free(request: web.Request) -> web.Response:
            data = await request.json()
            self.free_calls.append(data)
            return web.Response(status=200)

        async def interrupt(_: web.Request) -> web.Response:
            self.running_jobs.clear()
            return web.Response(status=200)

        async def ws_handler(request: web.Request) -> web.WebSocketResponse:
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    await ws.send_str(f"echo:{msg.data}")
            return ws

        app.router.add_get("/queue", queue)
        app.router.add_get("/object_info", obj_info)
        app.router.add_post("/prompt", prompt)
        app.router.add_post("/free", free)
        app.router.add_post("/interrupt", interrupt)
        app.router.add_get("/ws", ws_handler)
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        await web.TCPSite(self._runner, "127.0.0.1", self.port).start()

    async def stop(self) -> None:
        if self._runner:
            await self._runner.cleanup()


class MockAceMusic:
    def __init__(self, port: int):
        self.port = port
        self.busy = False
        self.start_count = 0
        self.stop_count = 0
        self._runner: web.AppRunner | None = None

    async def start(self) -> None:
        if self._runner is not None:
            return
        app = web.Application()

        async def root(_: web.Request) -> web.Response:
            return web.Response(text="ACE Music WebUI")

        async def ps(_: web.Request) -> web.Response:
            return web.json_response({"running": True, "busy": self.busy})

        async def generate(_: web.Request) -> web.Response:
            return web.json_response({"song": "track-1"})

        app.router.add_get("/", root)
        app.router.add_get("/ps", ps)
        app.router.add_post("/api/run", generate)
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        await web.TCPSite(self._runner, "127.0.0.1", self.port).start()
        self.start_count += 1

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
            self.stop_count += 1


class HubIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.ctl_port = free_port()
        self.strata_front, self.strata_back = free_port(), free_port()
        self.comfy_front, self.comfy_back = free_port(), free_port()
        self.ace_front, self.ace_back = free_port(), free_port()

        self.strata = MockStrata(self.strata_back)
        self.comfy = MockComfyUI(self.comfy_back)
        self.ace = MockAceMusic(self.ace_back)
        await self.strata.start()
        await self.comfy.start()

        self.cfg = {
            "host": "127.0.0.1",
            "control_port": self.ctl_port,
            "poll_interval_s": 0.05,
            "release_timeout_s": 10.0,
            "startup_timeout_s": 10.0,
            "comfyui_prompt_grace_s": 0.1,
            "apps": {
                "strata": {
                    "front_port": self.strata_front,
                    "backend_port": self.strata_back,
                    "release_mode": "strata_unload",
                },
                "comfyui": {
                    "front_port": self.comfy_front,
                    "backend_port": self.comfy_back,
                    "release_mode": "comfyui_free",
                },
                "acemusic": {
                    "front_port": self.ace_front,
                    "backend_port": self.ace_back,
                    "status_path": "/ps",
                    "release_mode": "acemusic_stop",
                },
            },
        }
        self.server = hub.HubServer(self.cfg)
        await self.server.start()

        # Patch ACE Music start/stop in coordinator to toggle in-process MockAceMusic
        coord = self.server.coord
        assert coord is not None
        orig_release = coord.release_app
        orig_start = coord.ensure_backend_started

        async def fake_release(app: str, notify_waiters=None) -> str:
            if app == "acemusic":
                await coord.wait_until_idle("acemusic", notify_waiters)
                if not await coord.is_port_open("acemusic"):
                    if coord.active_app == "acemusic":
                        coord.active_app = None
                    return "not_running"
                for w in notify_waiters or ():
                    w.emit("releasing", "ACE Music サービスを停止してリソース解放中...", target_app="acemusic")
                await self.ace.stop()
                if coord.active_app == "acemusic":
                    coord.active_app = None
                return "stopped"
            return await orig_release(app, notify_waiters)

        async def fake_start(app: str, notify_waiters=None) -> None:
            if app == "acemusic":
                if not await coord.is_port_open("acemusic"):
                    for w in notify_waiters or ():
                        w.emit("starting", "ACE Music サービスを起動中...", target_app="acemusic")
                    await self.ace.start()
                return
            await orig_start(app, notify_waiters)

        coord.release_app = fake_release  # type: ignore[method-assign]
        coord.ensure_backend_started = fake_start  # type: ignore[method-assign]

        self.client = aiohttp.ClientSession()

    async def asyncTearDown(self) -> None:
        await self.client.close()
        await self.server.stop()
        await self.ace.stop()
        await self.comfy.stop()
        await self.strata.stop()

    async def test_readonly_requests_and_ws_do_not_evict(self) -> None:
        # Activate Strata
        async with self.client.post(
            f"http://127.0.0.1:{self.strata_front}/v1/chat/completions", json={"messages": []}
        ) as r:
            self.assertEqual(r.status, 200)
        self.assertEqual(self.server.coord.active_app, "strata")

        # ComfyUI read-only GET and WebSocket must NOT unload Strata
        async with self.client.get(f"http://127.0.0.1:{self.comfy_front}/object_info") as r:
            self.assertEqual(r.status, 200)
        async with self.client.ws_connect(f"http://127.0.0.1:{self.comfy_front}/ws") as ws:
            await ws.send_str("ping")
            reply = await ws.receive_str()
            self.assertEqual(reply, "echo:ping")

        self.assertEqual(self.strata.unload_calls, 0)
        self.assertTrue(self.strata.loaded)
        self.assertEqual(self.server.coord.active_app, "strata")

    async def test_switch_cycle_strata_comfyui_acemusic_strata(self) -> None:
        # 1. Strata -> ComfyUI (cold start frees pre-existing ComfyUI once, then ComfyUI unloads Strata)
        async with self.client.post(
            f"http://127.0.0.1:{self.strata_front}/v1/chat/completions", json={"messages": []}
        ) as r:
            self.assertEqual(r.status, 200)
        self.assertTrue(self.strata.loaded)
        self.assertEqual(len(self.comfy.free_calls), 1)

        async with self.client.post(f"http://127.0.0.1:{self.comfy_front}/prompt", json={"prompt": {}}) as r:
            self.assertEqual(r.status, 200)
        self.assertEqual(self.strata.unload_calls, 1)
        self.assertFalse(self.strata.loaded)
        self.assertEqual(self.server.coord.active_app, "comfyui")

        # 2. ComfyUI (still busy for ~0.25s) -> ACE Music WebUI (must wait for /queue empty, call /free, start ACE)
        async with self.client.get(f"http://127.0.0.1:{self.ace_front}/") as r:
            self.assertEqual(r.status, 200)
            self.assertEqual(await r.text(), "ACE Music WebUI")
        self.assertEqual(self.comfy.running_jobs, [])
        self.assertEqual(len(self.comfy.free_calls), 2)
        self.assertEqual(self.comfy.free_calls[-1], {"unload_models": True, "free_memory": True})
        self.assertEqual(self.ace.start_count, 1)
        self.assertEqual(self.server.coord.active_app, "acemusic")

        # 3. ACE Music -> Strata (must stop ACE Music, reload Strata, and NOT redundantly /free ComfyUI)
        async with self.client.post(
            f"http://127.0.0.1:{self.strata_front}/v1/chat/completions", json={"messages": []}
        ) as r:
            self.assertEqual(r.status, 200)
        self.assertEqual(self.ace.stop_count, 1)
        self.assertEqual(len(self.comfy.free_calls), 2)
        self.assertTrue(self.strata.loaded)
        self.assertEqual(self.server.coord.active_app, "strata")

    async def test_busy_wait_sse_and_acquire_progress_events(self) -> None:
        # Hold Strata SSE stream open
        self.strata.hold_chat.clear()

        async def run_sse() -> bytes:
            async with self.client.post(
                f"http://127.0.0.1:{self.strata_front}/v1/chat/completions",
                json={"messages": [], "stream": True},
            ) as r:
                return await r.read()

        sse_task = asyncio.create_task(run_sse())
        await asyncio.wait_for(self.strata.chat_started.wait(), timeout=3.0)

        # Call /acquire for acemusic while Strata SSE is running
        events: list[dict] = []

        async def run_acquire() -> None:
            async with self.client.post(
                f"http://127.0.0.1:{self.ctl_port}/acquire",
                json={"app": "acemusic", "lease": True, "start": True},
            ) as r:
                async for line in r.content:
                    if line.strip():
                        events.append(json.loads(line.decode("utf-8")))

        acq_task = asyncio.create_task(run_acquire())
        await asyncio.sleep(0.15)
        # Strata must NOT have been unloaded yet while busy
        self.assertEqual(self.strata.unload_calls, 0)

        # Release Strata SSE -> should finish, unload Strata, start ACE Music, emit ready
        self.strata.hold_chat.set()
        sse_body = await sse_task
        self.assertIn(b"data: [DONE]", sse_body)
        await asyncio.wait_for(acq_task, timeout=5.0)

        kinds = [e["event"] for e in events]
        self.assertIn("queued", kinds)
        self.assertIn("releasing", kinds)
        self.assertIn("starting", kinds)
        self.assertEqual(kinds[-1], "ready")
        lease_id = events[-1]["lease_id"]
        self.assertTrue(lease_id)

        # Drop lease via hub_cli helper
        await asyncio.to_thread(hub_cli.hub_release_lease, self.cfg, lease_id)
        self.assertEqual(self.server.coord.inflight["acemusic"], 0)

    def test_acemusic_ps_busy_parser(self) -> None:
        self.assertFalse(hub.acemusic_ps_is_busy({"running": False}))
        self.assertFalse(hub.acemusic_ps_is_busy({"running": True, "readiness": "ready", "busy": False, "generating": []}))
        self.assertFalse(hub.acemusic_ps_is_busy({"running": True, "tasks": [{"status": "completed"}]}))
        self.assertTrue(hub.acemusic_ps_is_busy({"running": True, "readiness": "loading", "busy": False, "generating": []}))
        self.assertTrue(hub.acemusic_ps_is_busy({"running": True, "busy": True, "generating": []}))
        self.assertTrue(hub.acemusic_ps_is_busy({"running": True, "busy": False, "generating": ["song-1"]}))
        self.assertTrue(hub.acemusic_ps_is_busy({"running": True, "tasks": [{"status": "running"}]}))

    async def test_dashboard_and_kill_switch_origin_guard(self) -> None:
        # Dashboard HTML served on GET /
        async with self.client.get(f"http://127.0.0.1:{self.ctl_port}/") as r:
            self.assertEqual(r.status, 200)
            html = await r.text()
            self.assertIn("GPU Apps Hub", html)
            self.assertIn("/stop", html)

        # Foreign Origin blocked on POST /stop and POST /release
        async with self.client.post(
            f"http://127.0.0.1:{self.ctl_port}/stop",
            headers={"Origin": "https://evil.example"},
            json={"app": "strata"},
        ) as r:
            self.assertEqual(r.status, 403)

        # Safe kill switch on mock ComfyUI interrupts & frees without touching unrelated PIDs
        orig_find = self.server.coord._find_port_pids

        async def fake_find(_port: int):
            return []

        self.server.coord._find_port_pids = fake_find  # type: ignore[method-assign]
        try:
            async with self.client.post(
                f"http://127.0.0.1:{self.ctl_port}/stop",
                headers={"Origin": f"http://127.0.0.1:{self.ctl_port}"},
                json={"app": "comfyui", "force": False},
            ) as r:
                self.assertEqual(r.status, 200)
                data = await r.json()
                self.assertIn("comfyui", data["results"])
            self.assertEqual(self.comfy.free_calls[-1], {"unload_models": True, "free_memory": True})
        finally:
            self.server.coord._find_port_pids = orig_find  # type: ignore[method-assign]

    def test_app_process_marker_filter(self) -> None:
        self.assertTrue(hub.matches_app_marker("strata", "python.exe", "python.exe -m serve.server --port 18080"))
        self.assertTrue(hub.matches_app_marker("comfyui", "python.exe", "python.exe -s ComfyUI\\main.py --port 18188"))
        self.assertTrue(hub.matches_app_marker("acemusic", "acemusic.exe", "C:\\path\\to\\ace_music\\acemusic.exe serve"))
        self.assertFalse(hub.matches_app_marker("strata", "notepad.exe", "C:\\Windows\\notepad.exe"))
        self.assertFalse(hub.matches_app_marker("comfyui", "chrome.exe", "chrome.exe"))

    async def test_start_endpoint_for_stopped_and_unloaded_apps(self) -> None:
        # Foreign Origin rejected on POST /start
        async with self.client.post(
            f"http://127.0.0.1:{self.ctl_port}/start",
            headers={"Origin": "https://evil.example"},
            json={"app": "acemusic"},
        ) as r:
            self.assertEqual(r.status, 403)

        # Start stopped ACE Music asynchronously -> unloads Strata and starts ACE Music
        async with self.client.post(
            f"http://127.0.0.1:{self.ctl_port}/start",
            json={"app": "acemusic"},
        ) as r:
            self.assertEqual(r.status, 202)
            self.assertEqual((await r.json())["status"], "starting")

        for _ in range(40):
            async with self.client.get(f"http://127.0.0.1:{self.ctl_port}/status?probe=1") as r:
                st = await r.json()
                if not st["apps"]["acemusic"]["starting"] and st["apps"]["acemusic"]["reachable"]:
                    break
            await asyncio.sleep(0.05)
        self.assertEqual(self.ace.start_count, 1)
        self.assertFalse(self.strata.loaded)

        # Starting already running ACE Music returns 200 already_running
        async with self.client.post(
            f"http://127.0.0.1:{self.ctl_port}/start",
            json={"app": "acemusic"},
        ) as r:
            self.assertEqual(r.status, 200)
            self.assertEqual((await r.json())["status"], "already_running")

        # Starting unloaded Strata reloads it via POST /load and stops ACE Music
        async with self.client.post(
            f"http://127.0.0.1:{self.ctl_port}/start",
            json={"app": "strata"},
        ) as r:
            self.assertEqual(r.status, 202)

        for _ in range(40):
            async with self.client.get(f"http://127.0.0.1:{self.ctl_port}/status?probe=1") as r:
                st = await r.json()
                if not st["apps"]["strata"]["starting"] and st["apps"]["strata"].get("loaded") is True:
                    break
            await asyncio.sleep(0.05)
        self.assertTrue(self.strata.loaded)
        self.assertEqual(self.ace.stop_count, 1)


if __name__ == "__main__":
    unittest.main()

"""CLI helper and PATH shim backend for GPU Apps Hub (stdlib only)."""
from __future__ import annotations

import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from typing import Any
import webbrowser

ROOT = Path(__file__).resolve().parent
DEFAULT_CONFIG = ROOT / "config.json"

ACEMUSIC_PASSTHROUGH_CMDS = frozenset({
    "ps", "list", "show", "score", "examples", "prompt", "export",
    "upload", "edit", "hardware", "setup", "download", "sheetsage2",
    "pause", "stop", "-h", "--help", "-V", "--version", "help",
})
STRATA_NON_START_FLAGS = frozenset({
    "-h", "--help", "--status", "--stop", "--plan", "--list-presets",
    "--show-key", "--delete-preset",
})


def load_config(path: Path = DEFAULT_CONFIG) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def hub_reachable(cfg: dict[str, Any], timeout: float = 0.4) -> bool:
    try:
        with socket.create_connection((cfg.get("host", "127.0.0.1"), int(cfg["control_port"])), timeout=timeout):
            return True
    except OSError:
        return False


def hub_json(cfg: dict[str, Any], method: str, path: str, body: dict[str, Any] | None = None,
             timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
    conn = http.client.HTTPConnection(cfg.get("host", "127.0.0.1"), int(cfg["control_port"]), timeout=timeout)
    try:
        payload = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", "replace")
        return resp.status, (json.loads(raw) if raw.strip() else {})
    finally:
        conn.close()


def hub_acquire(cfg: dict[str, Any], app: str, *, lease: bool = True, start: bool = True) -> dict[str, Any]:
    """Acquire GPU via Hub control API, printing queue-wait updates to stderr."""
    conn = http.client.HTTPConnection(cfg.get("host", "127.0.0.1"), int(cfg["control_port"]), timeout=600)
    try:
        payload = json.dumps({"app": app, "lease": lease, "start": start}).encode("utf-8")
        conn.request("POST", "/acquire", body=payload, headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        if resp.status != 200:
            raise RuntimeError(f"hub /acquire failed ({resp.status}): {resp.read().decode('utf-8', 'replace')}")
        ready: dict[str, Any] | None = None
        while True:
            line = resp.readline()
            if not line:
                break
            text = line.decode("utf-8", "replace").strip()
            if not text:
                continue
            ev = json.loads(text)
            kind = ev.get("event")
            if kind == "ready":
                ready = ev
                break
            if kind == "error":
                raise RuntimeError(ev.get("message") or "hub acquire error")
            msg = ev.get("message")
            if msg:
                print(f"[gpu-hub] {msg}", file=sys.stderr, flush=True)
        if ready is None:
            raise RuntimeError("hub /acquire stream ended without ready event")
        return ready
    finally:
        conn.close()


def hub_release_lease(cfg: dict[str, Any], lease_id: str | None) -> None:
    if not lease_id:
        return
    try:
        hub_json(cfg, "POST", "/release_lease", {"lease_id": lease_id}, timeout=5.0)
    except Exception:
        pass


def _run_passthrough(cmd: list[str], env: dict[str, str] | None = None) -> int:
    if os.name == "nt" and cmd[0].lower().endswith((".cmd", ".bat")):
        cmd = ["cmd.exe", "/c", *cmd]
    try:
        return subprocess.run(cmd, env=env).returncode
    except KeyboardInterrupt:
        return 130


def shim_acemusic(cfg: dict[str, Any], args: list[str]) -> int:
    app_cfg = cfg["apps"]["acemusic"]
    exe = app_cfg["exe"]
    host = cfg.get("host", "127.0.0.1")
    back_url = f"http://{host}:{app_cfg['backend_port']}"
    front_url = f"http://{host}:{app_cfg['front_port']}"

    if not hub_reachable(cfg):
        return _run_passthrough([exe, *args])

    cmd0 = args[0].lower() if args else ""
    cmd1 = args[1].lower() if len(args) > 1 else ""
    env = dict(os.environ)
    env.setdefault("ACEMUSIC_HOST", back_url)

    if not args or cmd0 in ACEMUSIC_PASSTHROUGH_CMDS:
        return _run_passthrough([exe, *args], env=env)

    if cmd0 == "service" and cmd1 == "stop":
        status, data = hub_json(cfg, "POST", "/release", {"app": "acemusic"}, timeout=120.0)
        print(json.dumps(data, ensure_ascii=False))
        return 0 if status == 200 else 1

    if cmd0 == "service" and cmd1 == "start":
        has_extra = any(a not in ("-q", "--quiet", "--json") for a in args[2:])
        if not has_extra:
            hub_acquire(cfg, "acemusic", lease=False, start=True)
            print(f"[gpu-hub] ACE Music ready (WebUI/API: {front_url})", file=sys.stderr)
            return 0
        # Custom startup flags: free other apps first, then run real service start on backend port
        hub_acquire(cfg, "acemusic", lease=False, start=False)
        extra = list(args)
        if "--port" not in extra:
            extra += ["--port", str(app_cfg["backend_port"])]
        rc = _run_passthrough([exe, *extra], env=env)
        if rc == 0:
            print(f"[gpu-hub] ACE Music ready (WebUI/API: {front_url})", file=sys.stderr)
        return rc

    if cmd0 == "serve":
        has_extra = len(args) > 1
        if not has_extra:
            hub_acquire(cfg, "acemusic", lease=False, start=True)
            print(f"[gpu-hub] ACE Music ready (WebUI/API: {front_url})", file=sys.stderr)
            return 0
        ready = hub_acquire(cfg, "acemusic", lease=True, start=False)
        try:
            extra = list(args)
            if "--port" not in extra:
                extra += ["--port", str(app_cfg["backend_port"])]
            print(f"[gpu-hub] ACE Music proxy URL: {front_url}", file=sys.stderr)
            return _run_passthrough([exe, *extra], env=env)
        finally:
            hub_release_lease(cfg, ready.get("lease_id"))

    # run / resume / retake / profile / other GPU commands
    ready = hub_acquire(cfg, "acemusic", lease=True, start=True)
    try:
        return _run_passthrough([exe, *args], env=env)
    finally:
        hub_release_lease(cfg, ready.get("lease_id"))


def shim_strata(cfg: dict[str, Any], args: list[str]) -> int:
    app_cfg = cfg["apps"]["strata"]
    exe = app_cfg["exe"]
    host = cfg.get("host", "127.0.0.1")
    back_port = str(app_cfg["backend_port"])
    front_url = f"http://{host}:{app_cfg['front_port']}"

    if not hub_reachable(cfg):
        return _run_passthrough([exe, *args])

    cmd0 = args[0].lower() if args else ""
    is_start = cmd0 in ("launch", "serve") and not any(a in STRATA_NON_START_FLAGS for a in args[1:])
    if not is_start:
        return _run_passthrough([exe, *args])

    # Acquire GPU (releases ComfyUI / ACE Music if idle or after waiting) and route Strata to backend_port
    hub_acquire(cfg, "strata", lease=False, start=False)
    forwarded = list(args)
    if "--port" not in forwarded and not any(a.startswith("--port=") for a in forwarded):
        forwarded += ["--port", back_port]
    print(f"[gpu-hub] Strata backend port={back_port} (API/OpenAI: {front_url})", file=sys.stderr)
    return _run_passthrough([exe, *forwarded])


def shim_comfyui(cfg: dict[str, Any], args: list[str]) -> int:
    app_cfg = cfg["apps"]["comfyui"]
    host = cfg.get("host", "127.0.0.1")
    front_url = f"http://{host}:{app_cfg['front_port']}"
    if hub_reachable(cfg):
        # Touching /queue on front port triggers on-demand ComfyUI startup without evicting active GPU app
        conn = http.client.HTTPConnection(host, int(app_cfg["front_port"]), timeout=200)
        try:
            conn.request("GET", "/queue")
            resp = conn.getresponse()
            resp.read()
            if resp.status == 200:
                print(f"[gpu-hub] ComfyUI ready (WebUI/API: {front_url})")
                return 0
            print(f"[gpu-hub] ComfyUI start returned HTTP {resp.status}", file=sys.stderr)
            return 1
        finally:
            conn.close()

    cmd = app_cfg.get("auto_start_cmd")
    if not cmd:
        print("comfyui auto_start_cmd is not configured", file=sys.stderr)
        return 1
    return subprocess.run([*cmd, *args], cwd=app_cfg.get("cwd")).returncode


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    cfg = load_config()
    if not args or args[0] in ("-h", "--help"):
        print(
            "Usage: gpu-hub <status [--probe] | start <app> | release [app|all] | kill [app|all] [--force] | ui | acquire <app>>"
        )
        return 0

    cmd = args[0]
    rest = args[1:]
    if rest and rest[0] == "--":
        rest = rest[1:]

    if cmd == "start":
        if not rest:
            print("Usage: gpu-hub start <strata|comfyui|acemusic>", file=sys.stderr)
            return 2
        if not hub_reachable(cfg):
            print("[gpu-hub] not running", file=sys.stderr)
            return 1
        status, data = hub_json(cfg, "POST", "/start", {"app": rest[0]}, timeout=15.0)
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0 if status in (200, 202) else 1

    if cmd == "ui":
        url = f"http://{cfg.get('host', '127.0.0.1')}:{cfg['control_port']}/"
        if not hub_reachable(cfg):
            print(f"[gpu-hub] not running (expected at {url})", file=sys.stderr)
            return 1
        webbrowser.open(url)
        print(url)
        return 0

    if cmd in ("kill", "stop"):
        if not hub_reachable(cfg):
            print("[gpu-hub] not running", file=sys.stderr)
            return 1
        force = "--force" in rest or "-f" in rest
        positional = [a for a in rest if not a.startswith("-")]
        target = positional[0] if positional else "all"
        status, data = hub_json(cfg, "POST", "/stop", {"app": target, "force": force}, timeout=60.0)
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0 if status == 200 else 1

    if cmd == "status":
        if not hub_reachable(cfg):
            print("[gpu-hub] not running", file=sys.stderr)
            return 1
        probe = "--probe" in rest
        status, data = hub_json(cfg, "GET", f"/status?probe={'1' if probe else '0'}", timeout=15.0)
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0 if status == 200 else 1

    if cmd == "release":
        if not hub_reachable(cfg):
            print("[gpu-hub] not running", file=sys.stderr)
            return 1
        target = rest[0] if rest else "all"
        status, data = hub_json(cfg, "POST", "/release", {"app": target}, timeout=360.0)
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0 if status == 200 else 1

    if cmd == "acquire":
        if not rest:
            print("Usage: hub_cli.py acquire <strata|comfyui|acemusic> [--no-start]", file=sys.stderr)
            return 2
        if not hub_reachable(cfg):
            print("[gpu-hub] not running", file=sys.stderr)
            return 1
        target = rest[0]
        start = "--no-start" not in rest
        ready = hub_acquire(cfg, target, lease=False, start=start)
        print(json.dumps(ready, ensure_ascii=False, indent=2))
        return 0

    if cmd == "shim-acemusic":
        return shim_acemusic(cfg, rest)
    if cmd == "shim-strata":
        return shim_strata(cfg, rest)
    if cmd == "shim-comfyui":
        return shim_comfyui(cfg, rest)

    print(f"unknown command: {cmd}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())

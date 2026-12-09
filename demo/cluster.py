"""统一集群启动/启停控制器（支持 Docker Compose 和本地多进程两种运行方式）。"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Dict, List

from .client import BankClient, NET_SIM_URL, NODE_URLS, NetSimClient, http_json

ROOT = Path(__file__).resolve().parent.parent


class ClusterManager:
    def __init__(self, mode: str = "docker") -> None:
        self.mode = mode
        self.local_dir = ROOT / ".local_data"
        self._procs: Dict[str, subprocess.Popen] = {}
        self._compose = ["docker-compose"] if shutil.which("docker-compose") else ["docker", "compose"]

    def _run_compose(self, args: List[str], check: bool = True) -> None:
        subprocess.run(self._compose + args, cwd=str(ROOT), capture_output=True, text=True, check=check)

    def _spawn(self, svc: str) -> None:
        if svc in self._procs and self._procs[svc].poll() is None:
            return
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        nmap = ",".join(f"{k}={v}" for k, v in NODE_URLS.items())
        if svc == "net-sim":
            env.update({"HOST": "127.0.0.1", "PORT": "9000", "NODE_MAP": nmap})
            mod = "bank.net_sim"
        else:
            port = NODE_URLS[svc].rsplit(":", 1)[1]
            env.update({
                "NODE_ID": svc, "HOST": "127.0.0.1", "PORT": port,
                "VOTERS": "node1,node2,node3", "PEERS": nmap,
                "NET_SIM_URL": NET_SIM_URL, "DATA_DIR": str(self.local_dir / svc),
                "IS_NEW_NODE": "1" if svc == "node4" else "0", "QUORUM": "2",
            })
            mod = "bank.node"
        log_dir = self.local_dir / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        lf = open(log_dir / f"{svc}.log", "a", encoding="utf-8")
        self._procs[svc] = subprocess.Popen([sys.executable, "-m", mod], cwd=str(ROOT), env=env, stdout=lf, stderr=subprocess.STDOUT)

    def wait_up(self, svc: str, timeout: float = 15.0) -> None:
        url = f"{NET_SIM_URL}/sim/health" if svc == "net-sim" else f"{NODE_URLS[svc]}/health"
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                if http_json("GET", url, timeout=1.0)[0] == 200:
                    return
            except Exception:
                pass
            time.sleep(0.2)
        raise RuntimeError(f"服务 {svc} 启动超时")

    def wait_down(self, node: str, timeout: float = 6.0) -> None:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            try:
                http_json("GET", f"{NODE_URLS[node]}/health", timeout=0.4)
            except Exception:
                return
            time.sleep(0.2)

    def reset(self) -> None:
        self.teardown(clean=True)
        if self.mode == "docker":
            self._run_compose(["up", "-d", "--build"])
        else:
            self.local_dir.mkdir(parents=True, exist_ok=True)
            self._spawn("net-sim")
            self.wait_up("net-sim")
            for n in ["node1", "node2", "node3", "node4"]:
                self._spawn(n)
        for s in ["net-sim", "node1", "node2", "node3", "node4"]:
            self.wait_up(s)
        NetSimClient().reset()
        BankClient("init").find_leader(timeout=12.0)

    def kill_node(self, node: str) -> None:
        if self.mode == "docker":
            self._run_compose(["kill", node], check=False)
        else:
            p = self._procs.get(node)
            if p and p.poll() is None:
                p.kill()
                try:
                    p.wait(timeout=4)
                except Exception:
                    pass
        time.sleep(0.3)

    def start_node(self, node: str) -> None:
        if self.mode == "docker":
            self._run_compose(["start", node])
        else:
            self._spawn(node)
        self.wait_up(node)

    def teardown(self, clean: bool = False) -> None:
        if self.mode == "docker":
            self._run_compose(["down", "-v"] if clean else ["down"], check=False)
        else:
            for p in list(self._procs.values()):
                if p.poll() is None:
                    p.kill()
                    try:
                        p.wait(timeout=3)
                    except Exception:
                        pass
            self._procs.clear()
            if clean and self.local_dir.exists():
                shutil.rmtree(self.local_dir, ignore_errors=True)

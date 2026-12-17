"""把手机热点上的演示请求转给本机节点，Raft RPC 仍只在本机通信。"""

from contextlib import ExitStack
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import IPv4Address
import json
import subprocess
import threading
from urllib.parse import urlsplit

from .config import Config
from .protocol import MAX_BODY_BYTES, json_bytes


def wifi_addresses() -> tuple[str, str]:
    # Windows 的网络接口枚举不依赖系统语言，也能排除 WSL 和 VPN 虚拟网卡。
    script = """
    foreach ($nic in [Net.NetworkInformation.NetworkInterface]::GetAllNetworkInterfaces()) {
        if ($nic.OperationalStatus -ne 'Up' -or $nic.NetworkInterfaceType -ne 'Wireless80211') {
            continue
        }
        $info = $nic.GetIPProperties()
        $gateway = $info.GatewayAddresses | Where-Object {
            $_.Address.AddressFamily -eq 'InterNetwork'
        } | Select-Object -First 1
        if ($gateway) {
            foreach ($address in $info.UnicastAddresses) {
                if ($address.Address.AddressFamily -eq 'InterNetwork') {
                    Write-Output "$($address.Address) $($gateway.Address)"
                }
            }
        }
    }
    """
    rows = subprocess.check_output(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
        text=True, timeout=15,
    ).splitlines()
    if len(rows) != 1:
        raise ValueError("请用 Wi-Fi 连接手机热点，只保留一个有网关的无线网络，再启动 phone.cmd。")
    computer, phone = rows[0].split()
    return str(IPv4Address(computer)), str(IPv4Address(phone))


def phone_server(computer: str, phone: str, port: int) -> ThreadingHTTPServer:
    def public_url(address: str) -> str:
        url = urlsplit(address)
        return url._replace(netloc=f"{computer}:{url.port}").geturl()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass  # 保留窗口中的三个演示地址，方便手机照着输入。

        def forward(self):
            self.connection.settimeout(5)
            path = self.path.partition("?")[0]
            allowed = ("/demo", "/status", "/state", "/query") if self.command == "GET" else ("/query",)
            if path not in allowed:
                self.send_error(404)
                return

            data = None
            headers = {}
            if self.command == "POST":
                if self.headers.get_content_type() != "application/json":
                    self.send_error(415)
                    return
                length = self.headers.get("Content-Length", "")
                if (self.headers.get("Transfer-Encoding") or not length.isascii()
                        or not length.isdigit() or len(length) > 10):
                    self.send_error(400)
                    return
                size = int(length)
                if size > MAX_BODY_BYTES:
                    self.send_error(413)
                    return
                data = self.rfile.read(size)
                if len(data) != size:
                    self.send_error(400)
                    return
                for name in ("Content-Type", "X-Client-Id", "X-Request-Serial"):
                    if name in self.headers:
                        headers[name] = self.headers[name]

            # 目标始终是本机同端口节点，绝不依据客户端传入的地址选择上游。
            connection = HTTPConnection("127.0.0.1", port, timeout=5)
            location = None
            try:
                connection.request(self.command, self.path, data, headers)
                response = connection.getresponse()
                content = response.read()
                content_type = response.getheader("Content-Type")
                if response.status == 307:
                    location = public_url(response.getheader("Location"))
                elif path == "/status":
                    result = json.loads(content)
                    if result.get("leaderUrl"):
                        result["leaderUrl"] = public_url(result["leaderUrl"])
                    if "peers" in result:
                        result["peers"] = {key: public_url(url) for key, url in result["peers"].items()}
                    content = json_bytes(result)
                status = response.status
            except (OSError, HTTPException, ValueError):
                status = 503
                content_type = "application/json; charset=utf-8"
                if path == "/query":
                    error = "apply_timeout" if self.command == "POST" else "leader_unknown"
                    content = json_bytes({"error": error})
                else:
                    content = json_bytes({"error": "node_offline", "port": port})
            finally:
                connection.close()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(content)))
            self.send_header("Cache-Control", "no-store")
            if location:
                self.send_header("Location", location)
            self.end_headers()
            self.wfile.write(content)

        do_GET = do_POST = forward

    class Server(ThreadingHTTPServer):
        def verify_request(self, request, client_address):
            return client_address[0] in (computer, phone)

    return Server((computer, port), Handler)


def main() -> int:
    try:
        computer, phone = wifi_addresses()
        config = Config.load("configs/cluster.json", "n1")
        with ExitStack() as stack:
            servers = []
            for address in config.nodes.values():
                url = urlsplit(address)
                if url.hostname != "127.0.0.1":
                    raise ValueError("手机演示使用本机 127.0.0.1 集群配置。")
                servers.append(stack.enter_context(phone_server(computer, phone, url.port)))
            print(f"电脑 Wi-Fi 地址 {computer}    手机热点网关 {phone}")
            for server in servers:
                threading.Thread(target=server.serve_forever, daemon=True).start()
                stack.callback(server.shutdown)
                print(f"http://{computer}:{server.server_port}/demo")
            print("在手机浏览器打开以上任一在线节点的地址。按 Ctrl+C 关闭手机入口。", flush=True)
            threading.Event().wait()
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"手机入口启动失败：{exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

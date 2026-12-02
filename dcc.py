import asyncio
import shlex
import socket
import struct
import urllib.request
from pathlib import Path
from typing import Callable, Awaitable

import config
from models import TransferJob


class DCCManager:
    def __init__(self, send_ctcp: Callable[[str, str], Awaitable[None]], send_notice: Callable[[str, str], Awaitable[None]]):
        self.send_ctcp = send_ctcp
        self.send_notice = send_notice
        self.public_ip_int = self._get_public_ip_int()

        self.active_ports: set[int] = set()
        self.next_token = 1

        # Handshake trackers
        self.pending_jobs: dict[tuple[str, int], TransferJob] = {}
        self.passive_offers: dict[tuple[str, int], TransferJob] = {}

    @staticmethod
    def _get_public_ip_int() -> int:
        ip_str = ""
        
        # 1. Query the plain-text IPv4 API endpoint (api.ipify.org, NOT ipify.org)
        try:
            req = urllib.request.Request(
                "https://api.ipify.org",
                headers={"User-Agent": "Python-IRC-Bot/1.0"}
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                candidate = resp.read().decode("utf-8").strip()
                # Validate that the response is a real IPv4 string
                socket.inet_aton(candidate)
                ip_str = candidate
        except Exception:
            pass
    
        # 2. Fallback to active local network interface IP (for LAN testing)
        if not ip_str or ip_str == "0.0.0.0":
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                    s.connect(("1.1.1.1", 80))
                    ip_str = s.getsockname()[0]
            except Exception:
                ip_str = "127.0.0.1"
    
        # 3. Unpack index [0] to return a true int, not a tuple
        return struct.unpack("!I", socket.inet_aton(ip_str))[0]



    @staticmethod
    def _int_to_ip(ip_int: int) -> str:
        return socket.inet_ntoa(struct.pack("!I", ip_int))

    def allocate_port(self) -> int:
        for port in config.DCC_PORT_RANGE:
            if port not in self.active_ports:
                self.active_ports.add(port)
                return port
        raise RuntimeError("No free DCC ports available")

    def release_port(self, port: int):
        self.active_ports.discard(port)

    def allocate_token(self) -> int:
        tok = self.next_token
        self.next_token = (self.next_token % 65535) + 1
        return tok

    @staticmethod
    def safe_resolve(current_dir: Path, target: str) -> Path | None:
        candidate = (current_dir / target).resolve()
        if candidate == config.SHARE_DIR or config.SHARE_DIR in candidate.parents:
            return candidate
        return None

    # --- File Streaming & Transfers ---
    async def _stream_file(self, writer: asyncio.StreamWriter, job: TransferJob):
        with job.filepath.open("rb") as f:
            if job.offset > 0:
                f.seek(job.offset)
            while chunk := f.read(16384):
                writer.write(chunk)
                await writer.drain()
        await asyncio.sleep(1)

    async def send_active(self, job: TransferJob):
        port = self.allocate_port()
        done = asyncio.Event()
        self.pending_jobs[(job.nick.lower(), port)] = job

        async def handle_send(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            try:
                await self._stream_file(writer, job)
            finally:
                writer.close()
                await writer.wait_closed()
                done.set()

        if not getattr(self, "public_ip_int", 0):
            self.public_ip_int = self._resolve_ip_int()
        
        server = await asyncio.start_server(handle_send, "0.0.0.0", port)
        await self.send_ctcp(
            job.nick,
            f"DCC SEND {job.safe_name} {self.public_ip_int} {port} {job.file_size}",
        )
        try:
            await asyncio.wait_for(done.wait(), timeout=600)
        except asyncio.TimeoutError:
            await self.send_notice(job.nick, f"DCC SEND timed out for {job.safe_name}.")
        finally:
            self.pending_jobs.pop((job.nick.lower(), port), None)
            server.close()
            await server.wait_closed()
            self.release_port(port)

    async def send_passive(self, job: TransferJob):
        job.token = self.allocate_token()
        self.passive_offers[(job.nick.lower(), job.token)] = job
        self.pending_jobs[(job.nick.lower(), 0)] = job

        await self.send_ctcp(
            job.nick,
            f"DCC SEND {job.safe_name} 0 0 {job.file_size} {job.token}",
        )

        for _ in range(60):
            if (job.nick.lower(), job.token) not in self.passive_offers:
                break
            await asyncio.sleep(1)
        else:
            self.passive_offers.pop((job.nick.lower(), job.token), None)
            self.pending_jobs.pop((job.nick.lower(), 0), None)
            await self.send_notice(job.nick, f"Reverse DCC handshake timed out for {job.safe_name}.")

    async def _complete_passive(self, job: TransferJob, client_ip: str, client_port: int):
        try:
            _, writer = await asyncio.wait_for(asyncio.open_connection(client_ip, client_port), timeout=15)
            try:
                await self._stream_file(writer, job)
            finally:
                writer.close()
                await writer.wait_closed()
        except Exception as e:
            await self.send_notice(job.nick, f"Reverse DCC connection failed: {e}")
        finally:
            self.pending_jobs.pop((job.nick.lower(), 0), None)

    # --- CTCP DCC Handler ---
    async def handle_ctcp(self, sender: str, parts: list[str]):
        subcmd = parts.upper()

        # DCC RESUME <filename> <port> <position> [token]
        if subcmd == "RESUME" and len(parts) >= 5:
            filename = parts
            port = int(parts)
            position = int(parts)
            token = int(parts) if len(parts) >= 6 else None

            job = self.pending_jobs.get((sender.lower(), port))
            if job and 0 <= position < job.file_size:
                job.offset = position
                reply = f"DCC ACCEPT {filename} {port} {position}"
                if token is not None:
                    reply += f" {token}"
                await self.send_ctcp(sender, reply)

        # Reverse DCC SEND response <filename> <ip> <port> <size> <token>
        elif subcmd == "SEND" and len(parts) >= 7:
            client_ip = self._int_to_ip(int(parts))
            client_port = int(parts)
            token = int(parts)

            job = self.passive_offers.pop((sender.lower(), token), None)
            if job and client_port > 0:
                asyncio.create_task(self._complete_passive(job, client_ip, client_port))

    # --- Interactive Numbered DCC CHAT Browser ---
    async def start_chat(self, nick: str, queue_manager):
        port = self.allocate_port()
        connected = asyncio.Event()

        async def handle_chat(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            connected.set()
            cwd = config.SHARE_DIR
            last_items: list[Path] = []

            def build_listing(directory: Path) -> tuple[str, list[Path]]:
                items = sorted(directory.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower()))
                lines = []
                for idx, item in enumerate(items, start=1):
                    if item.is_dir():
                        lines.append(f"  [{idx:>2}] [DIR]  {item.name}/")
                    else:
                        size_kb = item.stat().st_size / 1024
                        lines.append(f"  [{idx:>2}] [FILE] {item.name} ({size_kb:.1f} KB)")
                return ("\r\n".join(lines) if lines else "  (empty directory)"), items

            try:
                writer.write(
                    b"=== PyFServe Interactive Browser ===\r\n"
                    b"Commands: dir | cd <#|dir> | get <#|file> | queue | exit\r\n"
                )
                listing, last_items = build_listing(cwd)
                writer.write(f"{listing}\r\n".encode())
                await writer.drain()

                while True:
                    rel = "/" + str(cwd.relative_to(config.SHARE_DIR)).replace("\\", "/")
                    if rel == "/.":
                        rel = "/"
                    writer.write(f"[{rel}]> ".encode())
                    await writer.drain()

                    raw_cmd = await asyncio.wait_for(reader.readline(), timeout=180)
                    if not raw_cmd:
                        break

                    parts = shlex.split(raw_cmd.decode("utf-8", errors="replace").strip())
                    if not parts:
                        continue

                    cmd = parts[0].lower()
                    arg = parts[1]if len(parts) > 1 else ""

                    if cmd.isdigit() and not arg:
                        arg = cmd
                        idx = int(arg) - 1
                        if 0 <= idx < len(last_items):
                            cmd = "cd" if last_items[idx].is_dir() else "get"

                    if cmd in ("dir", "ls"):
                        listing, last_items = build_listing(cwd)
                        writer.write(f"{listing}\r\n".encode())

                    elif cmd == "cd":
                        target_dir = None
                        if arg.isdigit() and 1 <= int(arg) <= len(last_items):
                            candidate = last_items[int(arg) - 1]
                            if candidate.is_dir():
                                target_dir = candidate
                        elif arg:
                            resolved = self.safe_resolve(cwd, arg)
                            if resolved and resolved.is_dir():
                                target_dir = resolved

                        if target_dir:
                            cwd = target_dir
                            listing, last_items = build_listing(cwd)
                            writer.write(f"{listing}\r\n".encode())
                        else:
                            writer.write(b"Invalid directory.\r\n")

                    elif cmd == "get":
                        target_file = None
                        if arg.isdigit() and 1 <= int(arg) <= len(last_items):
                            candidate = last_items[int(arg) - 1]
                            if candidate.is_file():
                                target_file = candidate
                        elif arg:
                            resolved = self.safe_resolve(cwd, arg)
                            if resolved and resolved.is_file():
                                target_file = resolved
                        if target_file:
                            status = queue_manager.enqueue(nick, target_file)
                            writer.write(f"{status}\r\n".encode())
                        else:
                            writer.write(b"File not found.\r\n")
                            
                    elif cmd == "queue":
                        writer.write(f"{queue_manager.status()}\r\n".encode())

                    elif cmd in ("exit", "quit", "bye"):
                        writer.write(b"Goodbye!\r\n")
                        break
                    else:
                        writer.write(b"Commands: dir | cd <#|dir> | get <#|file> | queue | exit\r\n")
                        await writer.drain()
            except asyncio.TimeoutError:
                pass
            finally:
                writer.close()
                await writer.wait_closed()
        server = await asyncio.start_server(handle_chat, "0.0.0.0", port)
        await self.send_ctcp(nick, f"DCC CHAT chat {self.public_ip_int} {port}")
        try:
            await asyncio.wait_for(connected.wait(), timeout=30)
            while server.sockets and len(server._waiters or []) > 0:
                await asyncio.sleep(1)
                await asyncio.sleep(1)
        except asyncio.TimeoutError:
            pass
        finally:
            server.close()
            await server.wait_closed()
            self.release_port(port)




"""   
    @staticmethod
    def _get_public_ip_int() -> int:
        ip_str = ""
        try:
            ip_str = urllib.request.urlopen("https://ipify.org", timeout=3).read().decode().strip()
        except Exception:
            pass
            #ip = socket.gethostbyname(socket.gethostname())
        #return struct.unpack("!I", socket.inet_aton(ip))
    
        # 2. Fallback to active local network interface IP (never 0.0.0.0)
        if not ip_str or ip_str == "0.0.0.0":
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                    s.connect(("1.1.1.1", 80))
                    ip_str = socket.gethostbyname(socket.gethostname())
                    #ip_str = s.getsockname()
            except Exception:
                ip_str = "127.0.0.1"
        return struct.unpack("!I", socket.inet_aton(ip_str)
"""
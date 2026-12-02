import asyncio
import base64
import random
import ssl

import config
from dcc import DCCManager
from queue_manager import TransferQueueManager


class IRCFServeBot:
    def __init__(self):
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self.dcc = DCCManager(self.send_ctcp, self.send_notice)
        self.queue_mgr = TransferQueueManager(self.dcc)

        self.current_nick = config.NICK
        self._nick_candidates: list[str] = []
        self._sasl_authenticated = False
        self._workers_started = False

    def _reset_session_state(self):
        self.current_nick = config.NICK
        self._nick_candidates = list(config.ALT_NICKS)
        self._sasl_authenticated = False

    def _next_nick(self) -> str:
        if self._nick_candidates:
            self.current_nick = self._nick_candidates.pop(0)
        else:
            self.current_nick = f"{config.NICK}_{random.randint(100, 999)}"
        return self.current_nick

    async def send_raw(self, line: str):
        if self.writer and not self.writer.is_closing():
            self.writer.write(f"{line}\r\n".encode("utf-8", errors="replace"))
            await self.writer.drain()

    async def send_privmsg(self, target: str, text: str):
        await self.send_raw(f"PRIVMSG {target} :{text}")

    async def send_notice(self, target: str, text: str):
        await self.send_raw(f"NOTICE {target} :{text}")

    async def send_ctcp(self, target: str, command: str):
        await self.send_privmsg(target, f"\x01{command}\x01")

    async def _reclaim_primary_nick(self):
        """Authenticate with NickServ if needed and GHOST/REGAIN the primary nick."""
        if self.current_nick.lower() == config.NICK.lower():
            return

        if not config.NICKSERV_PASS:
            print("[!] On fallback nick, but no NICKSERV_PASS configured to reclaim.")
            return

        account = config.SASL_USER or config.NICK

        if not self._sasl_authenticated:
            print(f"[*] Identifying with NickServ as {account}...")
            await self.send_privmsg("NickServ", f"IDENTIFY {account} {config.NICKSERV_PASS}")
            await asyncio.sleep(1.5)

        method = config.NICKSERV_METHOD
        if method == "GHOST":
            print(f"[*] Sending NickServ GHOST for {config.NICK}...")
            await self.send_privmsg("NickServ", f"GHOST {config.NICK} {config.NICKSERV_PASS}")
            await asyncio.sleep(2.0)
            if self.current_nick.lower() != config.NICK.lower():
                await self.send_raw(f"NICK {config.NICK}")
        else:
            # Default: REGAIN (supported by Atheme / Libera.Chat / modern IRC services)
            print(f"[*] Sending NickServ REGAIN for {config.NICK}...")
            await self.send_privmsg("NickServ", f"REGAIN {config.NICK} {config.NICKSERV_PASS}")
            await asyncio.sleep(2.5)
            if self.current_nick.lower() != config.NICK.lower():
                await self.send_raw(f"NICK {config.NICK}")

    async def advertise_loop(self):
        try:
            while True:
                await asyncio.sleep(config.AD_INTERVAL)
                files = [p for p in config.SHARE_DIR.rglob("*") if p.is_file()]
                total_mb = sum(p.stat().st_size for p in files) / (1024 * 1024)
                ad = (
                    f"[FServe] Trigger: {config.TRIGGER} | Files: {len(files)} ({total_mb:.1f} MB) | "
                    f"{self.queue_mgr.status()}"
                )
                await self.send_privmsg(config.CHANNEL, ad)
        except asyncio.CancelledError:
            pass

    async def _close_connection(self):
        if self.writer:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except Exception:
                pass
            finally:
                self.writer = None
                self.reader = None

    async def _connect_and_listen(self, on_registered):
        self._reset_session_state()
        ssl_ctx = ssl.create_default_context() if config.USE_SSL else None
        self.reader, self.writer = await asyncio.open_connection(config.HOST, config.PORT, ssl=ssl_ctx)

        if config.SASL_USER and config.SASL_PASS:
            await self.send_raw("CAP REQ :sasl")

        await self.send_raw(f"NICK {self.current_nick}")
        await self.send_raw(f"USER {config.NICK} 0 * :Python AsyncIO FServe")

        ad_task: asyncio.Task | None = None
        ping_sent = False

        try:
            while True:
                try:
                    raw = await asyncio.wait_for(self.reader.readline(), timeout=config.PING_TIMEOUT)
                except asyncio.TimeoutError:
                    if ping_sent:
                        raise ConnectionError("IRC server ping timeout (silent drop)")
                    await self.send_raw("PING :watchdog")
                    ping_sent = True
                    continue

                if not raw:
                    raise ConnectionError("IRC server closed connection")

                ping_sent = False
                line = raw.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                #print(f"<< {line}")

                if line.startswith("PING "):
                    token = line.split(" ", 1)[1]
                    await self.send_raw(f"PONG {token}")
                    continue

                parts = line.split(" ")
                if len(parts) < 2:
                    continue

                if parts[0].startswith(":"):
                    prefix = parts[0][1:]
                    cmd = parts[1].upper()
                    params = parts[2:]
                else:
                    prefix = ""
                    cmd = parts[0].upper()
                    params = parts[1:]

                sender_nick = prefix.split("!", 1)[0] if "!" in prefix else prefix

                # SASL PLAIN Authentication
                # params for ":server CAP * ACK :sasl" -> ['*', 'ACK', ':sasl']
              
              
              
                             # SASL PLAIN Authentication
                if cmd == "CAP" and len(params) >= 3 and "sasl" in line.lower():
                    subcmd = params[1].upper()
                    if subcmd == "ACK":
                        await self.send_raw("AUTHENTICATE PLAIN")
                    elif subcmd == "NAK":
                        await self.send_raw("CAP END")
                elif cmd == "AUTHENTICATE" and params and params[0] == "+":
                    token = base64.b64encode(f"\x00{config.SASL_USER}\x00{config.SASL_PASS}".encode()).decode()
                    await self.send_raw(f"AUTHENTICATE {token}")
                elif cmd in ("900", "903"):
                    self._sasl_authenticated = True
                    await self.send_raw("CAP END")
                elif cmd in ("904", "905", "906", "907"):
                    await self.send_raw("CAP END")

                # Numeric 433: Nickname is already in use
                elif cmd == "433":
                    new_nick = self._next_nick()
                    print(f"[!] Nickname in use, trying: {new_nick}")
                    await self.send_raw(f"NICK {new_nick}")

                # Track confirmed nick changes (including NickServ REGAIN)
                elif cmd == "NICK" and params and sender_nick.lower() == self.current_nick.lower():
                    self.current_nick = params[0].lstrip(":")
                    print(f"[*] Active nickname is now: {self.current_nick}")

                # Numeric 001: Registered
                elif cmd == "001" and params:
                    self.current_nick = params[0]
                    on_registered()

                    if self.current_nick.lower() != config.NICK.lower():
                        asyncio.create_task(self._reclaim_primary_nick())
                    elif config.NICKSERV_PASS and not self._sasl_authenticated:
                        await self.send_privmsg("NickServ", f"IDENTIFY {config.NICK} {config.NICKSERV_PASS}")

                    await self.send_raw(f"JOIN {config.CHANNEL}")
                    if ad_task is None or ad_task.done():
                        ad_task = asyncio.create_task(self.advertise_loop())

                # Channel Trigger, Private Admin Commands, & CTCP Routing
                elif cmd == "PRIVMSG" and len(params) >= 2:
                    target = params[0]
                    msg = line.split(" :", 1)[1] if " :" in line else params[1].lstrip(":")

                    if msg.startswith("\x01") and msg.endswith("\x01"):
                        ctcp_parts = msg[1:-1].split()
                        if len(ctcp_parts) >= 2 and ctcp_parts[0].upper() == "DCC":
                            await self.dcc.handle_ctcp(sender_nick, ctcp_parts[1:])
                    elif target.lower() == self.current_nick.lower():
                        await self.admin.handle_pm(sender_nick, prefix, msg)
                    elif target.lower() == config.CHANNEL.lower() and msg.strip().lower() == config.TRIGGER.lower():
                        asyncio.create_task(self.dcc.start_chat(sender_nick, self.queue_mgr))
        finally:
            if ad_task and not ad_task.done():
                ad_task.cancel()
            await self._close_connection()

    async def run(self):
        config.SHARE_DIR.mkdir(parents=True, exist_ok=True)
        if not self._workers_started:
            self.queue_mgr.start_workers()
            self._workers_started = True

        delay = config.RECONNECT_BASE_DELAY

        def reset_backoff():
            nonlocal delay
            delay = config.RECONNECT_BASE_DELAY

        while True:
            try:
                print(f"[*] Connecting to {config.HOST}:{config.PORT} (SSL={config.USE_SSL})...")
                await self._connect_and_listen(on_registered=reset_backoff)
            except asyncio.CancelledError:
                await self._close_connection()
                break
            except Exception as exc:
                jitter = random.uniform(0, 2)
                wait_time = min(delay + jitter, config.RECONNECT_MAX_DELAY)
                print(f"[!] Disconnected ({exc}). Reconnecting in {wait_time:.1f}s...")
                await asyncio.sleep(wait_time)
                delay = min(delay * 2, config.RECONNECT_MAX_DELAY)



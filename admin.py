import time
from typing import Callable, Awaitable

import config
from dcc import DCCManager
from queue_manager import TransferQueueManager


class AdminHandler:
    def __init__(
        self,
        dcc: DCCManager,
        queue_mgr: TransferQueueManager,
        send_privmsg: Callable[[str, str], Awaitable[None]],
    ):
        self.dcc = dcc
        self.queue_mgr = queue_mgr
        self.send_privmsg = send_privmsg
        self.start_time = time.monotonic()

    def _format_uptime(self) -> str:
        elapsed = int(time.monotonic() - self.start_time)
        days, rem = divmod(elapsed, 86400)
        hours, rem = divmod(rem, 3600)
        minutes, seconds = divmod(rem, 60)
        parts = []
        if days:
            parts.append(f"{days}d")
        if hours or days:
            parts.append(f"{hours}h")
        parts.append(f"{minutes}m {seconds}s")
        return " ".join(parts)

    async def handle_pm(self, sender_nick: str, full_prefix: str, msg: str) -> bool:
        """Returns True if the PM was handled as an admin command."""
        text = msg.strip()
        if not text.startswith("!"):
            return False

        cmd = text.split()[0].lower()
        if cmd not in ("!rehash", "!stats", "!cleartransfers", "!adminhelp"):
            return False

        if not config.is_admin(sender_nick, full_prefix):
            await self.send_privmsg(sender_nick, "Access denied.")
            return True

        if cmd == "!rehash":
            try:
                config.reload()
                config.SHARE_DIR.mkdir(parents=True, exist_ok=True)
                await self.send_privmsg(
                    sender_nick,
                    f"Config reloaded. Share: {config.SHARE_DIR} | Trigger: {config.TRIGGER} | "
                    f"Passive DCC: {config.PASSIVE_DCC} | Max Sends: {config.MAX_CONCURRENT_SENDS}",
                )
            except Exception as exc:
                await self.send_privmsg(sender_nick, f"Rehash failed: {exc}")

        elif cmd == "!stats":
            files = [p for p in config.SHARE_DIR.rglob("*") if p.is_file()]
            share_mb = sum(p.stat().st_size for p in files) / (1024 * 1024)
            sent_mb = self.queue_mgr.bytes_sent / (1024 * 1024)
            await self.send_privmsg(
                sender_nick,
                f"Uptime: {self._format_uptime()} | "
                f"Shared: {len(files)} files ({share_mb:.1f} MB) | "
                f"Active: {self.queue_mgr.active_transfers}/{config.MAX_CONCURRENT_SENDS} | "
                f"Queued: {self.queue_mgr.queue.qsize()} | "
                f"Completed: {self.queue_mgr.completed_transfers} ({sent_mb:.1f} MB sent) | "
                f"Open DCC Ports: {len(self.dcc.active_ports)}",
            )

        elif cmd == "!cleartransfers":
            cleared = self.queue_mgr.clear_queue()
            await self.send_privmsg(
                sender_nick,
                f"Cleared {cleared} queued transfer(s) and reset pending DCC handshakes.",
            )

        elif cmd == "!adminhelp":
            await self.send_privmsg(
                sender_nick,
                "Admin commands: !rehash | !stats | !cleartransfers",
            )

        return True

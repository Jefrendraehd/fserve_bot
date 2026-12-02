import config
import asyncio
from pathlib import Path
from dcc import DCCManager
from models import TransferJob

class TransferQueueManager:
    def __init__(self, dcc: DCCManager):
        self.dcc = dcc
        self.queue: asyncio.Queue[TransferJob] = asyncio.Queue()
        self.active_transfers = 0
        self.completed_transfers = 0
        self.bytes_sent = 0
        self._worker_tasks: list[asyncio.Task] = []

    def clear_queue(self) -> int:
        """Drain all waiting jobs from the FIFO queue and clear pending DCC handshakes."""
        cleared = 0
        while not self.queue.empty():
            try:
                self.queue.get_nowait()
                self.queue.task_done()
                cleared += 1
            except asyncio.QueueEmpty:
                break
        self.dcc.pending_jobs.clear()
        self.dcc.passive_offers.clear()
        return cleared

    async def worker(self):
        while True:
            job = await self.queue.get()
            try:
                self.active_transfers += 1
                if job.passive:
                    await self.dcc.send_passive(job)
                else:
                    await self.dcc.send_active(job)
                self.completed_transfers += 1
                self.bytes_sent += max(0, job.file_size - job.offset)
            finally:
                self.active_transfers -= 1
                self.queue.task_done()

    def enqueue(self, nick: str, filepath: Path) -> str:
        user_queued = sum(1 for j in self.queue._queue if j.nick.lower() == nick.lower())
        if user_queued >= config.MAX_QUEUE_PER_USER:
            return f"Queue limit reached ({config.MAX_QUEUE_PER_USER} files max)."

        job = TransferJob(
            nick=nick,
            filepath=filepath,
            safe_name=filepath.name.replace(" ", "_"),
            file_size=filepath.stat().st_size,
            passive=config.PASSIVE_DCC,
        )
        self.queue.put_nowait(job)
        return f"Queued '{filepath.name}' at position #{self.queue.qsize()}."

    def status(self) -> str:
        return (
            f"Active: {self.active_transfers}/{config.MAX_CONCURRENT_SENDS} | "
            f"Queued: {self.queue.qsize()}"
        )

    def start_workers(self):
        for _ in range(config.MAX_CONCURRENT_SENDS):
            asyncio.create_task(self.worker())


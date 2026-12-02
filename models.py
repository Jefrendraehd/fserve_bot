from dataclasses import dataclass
from pathlib import Path


@dataclass
class TransferJob:
    nick: str
    filepath: Path
    safe_name: str
    file_size: int
    offset: int = 0
    token: int = 0
    passive: bool = False

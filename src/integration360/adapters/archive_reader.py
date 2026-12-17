"""ADP-12 archive_reader: the event archive on disk. When the collector is given
a second output to a file or object-store sink, the files it writes (one JSON
record per line, as Vector's file sink does) are the independent archive the
design allows for. The reader ingests what is newer than the last pull, and
`integration360 replay --from <dir>` reads everything again; both go through
the listener's parser and its stable ids, so nothing lands twice."""
from __future__ import annotations

import glob
import gzip
import os
from datetime import datetime


class ArchiveReader:
    def __init__(self, folder: str, patterns: tuple[str, ...] = ("*.ndjson", "*.json", "*.log", "*.jsonl", "*.gz")):
        self.folder, self.patterns = (folder or "").strip(), patterns
        self.reason = ""

    @property
    def available(self) -> bool:
        return bool(self.folder) and os.path.isdir(self.folder)

    def files(self, since: datetime | None = None) -> list[str]:
        out = []
        for pat in self.patterns:
            for p in glob.glob(os.path.join(self.folder, "**", pat), recursive=True):
                if since is not None and datetime.utcfromtimestamp(os.path.getmtime(p)) <= since.replace(tzinfo=None):
                    continue
                out.append(p)
        return sorted(set(out), key=os.path.getmtime)

    def lines(self, since: datetime | None = None, max_bytes: int = 200 * 1024 * 1024) -> list[str]:
        """Every non-empty line of every file newer than `since`, oldest file first; capped so one pull cannot eat the memory."""
        out: list[str] = []
        total = 0
        for p in self.files(since):
            opener = gzip.open if p.endswith(".gz") else open
            try:
                with opener(p, "rt", encoding="utf-8", errors="replace") as fh:
                    for ln in fh:
                        ln = ln.strip()
                        if not ln:
                            continue
                        total += len(ln)
                        if total > max_bytes:
                            self.reason = "archive pull capped; run again for the rest"
                            return out
                        out.append(ln)
            except OSError as e:
                self.reason = f"{type(e).__name__} reading an archive file"
        return out

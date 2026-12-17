"""ADP-6 landing_trailer_reader: what is sitting in the landing folder before the
loader has claimed it. Reads file names and the trailer line only: the promised
row count is the last field of the last line. Never the data rows. Blocked in
the design until the folder is mounted read-only into the service; works the
moment it is."""
from __future__ import annotations

import os
import re
from datetime import datetime


class LandingTrailerReader:
    def __init__(self, folder: str, date_regex: str = r"_(\d{8})\.out$"):
        self.folder, self.date_re = folder, re.compile(date_regex, re.I)

    @property
    def available(self) -> bool:
        return bool(self.folder) and os.path.isdir(self.folder)

    def files(self) -> list[dict]:
        if not self.available:
            return []
        out = []
        for name in sorted(os.listdir(self.folder)):
            if not name.lower().endswith(".out"):
                continue
            path = os.path.join(self.folder, name)
            m = self.date_re.search(name)
            bd = f"{m.group(1)[:4]}-{m.group(1)[4:6]}-{m.group(1)[6:8]}" if m else None
            out.append({"file": name, "business_date": bd, "size": os.path.getsize(path), "modified": datetime.utcfromtimestamp(os.path.getmtime(path)),
                        "trailer_count": _trailer(path)})
        return out


def _trailer(path: str) -> int | None:
    """The last field of the last non-empty line as an int, read from the end of the file."""
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 4096))
            tail = f.read().decode("utf-8", "ignore")
    except OSError:
        return None
    lines = [ln for ln in tail.splitlines() if ln.strip()]
    if not lines:
        return None
    last = re.split(r"[|,;\t]", lines[-1].strip())[-1].strip()
    return int(last) if last.isdigit() else None

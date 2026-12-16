"""Klien untuk "API" sumber rekaan.

Di dunia nyata ini bisa berupa REST API yang memberi export harian, atau bucket tempat vendor
menaruh berkas. Di repo ini sumbernya folder lokal, tapi kontraknya sama: daftar drop yang
tersedia, dan isi tiap entitas per drop. Drop dianggap lengkap kalau _manifest.json sudah ada.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from ecommerce_pipeline import settings


@dataclass(frozen=True)
class Drop:
    drop_date: date
    folder: Path
    row_counts: dict[str, int]

    def file_for(self, entity: str) -> Path:
        return self.folder / f"{entity}.jsonl"


class SourceApi:
    def __init__(self, root: Path | None = None):
        self.root = root or settings.source_dir()

    def list_drops(self, after: date | None = None) -> list[Drop]:
        """Drop lengkap yang tanggalnya > after, urut naik."""
        if not self.root.exists():
            return []
        drops = []
        for folder in sorted(p for p in self.root.iterdir() if p.is_dir()):
            manifest = folder / "_manifest.json"
            if not manifest.exists():
                continue  # drop belum selesai ditulis, lewati dulu
            meta = json.loads(manifest.read_text())
            d = date.fromisoformat(meta["drop_date"])
            if after is None or d > after:
                drops.append(Drop(d, folder, meta["row_counts"]))
        return drops

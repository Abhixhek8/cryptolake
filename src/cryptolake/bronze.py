"""Bronze layer: immutable, raw, partitioned-by-ingest-date JSON files (a mini data lake).

Every file is an envelope ``{"meta": {...}, "payload": <raw API response>}``.
Files are written atomically (tmp + rename) and optionally mirrored to S3 / MinIO.
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)


class BronzeStore:
    def __init__(
        self,
        root: Path,
        s3_bucket: str | None = None,
        s3_endpoint_url: str | None = None,
        s3_client: Any = None,
    ) -> None:
        self.root = Path(root)
        self.s3_bucket = s3_bucket
        self.s3_endpoint_url = s3_endpoint_url
        self._s3 = s3_client

    def write(
        self,
        source: str,
        name: str,
        payload: Any,
        request: dict | None = None,
        now: datetime | None = None,
    ) -> Path:
        now = now or datetime.now(timezone.utc)
        folder = self.root / source / f"ingest_date={now:%Y-%m-%d}"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{name}__{now:%H%M%S%f}.json"
        envelope = {
            "meta": {
                "source": source,
                "ingested_at": now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f"),
                "request": request or {},
            },
            "payload": payload,
        }
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(envelope, separators=(",", ":")))
        os.replace(tmp, path)  # atomic on POSIX: readers never see a half-written file
        log.info("bronze: wrote %s", path.relative_to(self.root))
        if self.s3_bucket:
            self._upload(path)
        return path

    def _client(self) -> Any:
        if self._s3 is None:
            import boto3  # optional dependency, only needed when S3_BUCKET is set

            self._s3 = boto3.client("s3", endpoint_url=self.s3_endpoint_url)
        return self._s3

    def _upload(self, path: Path) -> None:
        key = "bronze/" + path.relative_to(self.root).as_posix()
        self._client().upload_file(str(path), self.s3_bucket, key)
        log.info("bronze: mirrored to s3://%s/%s", self.s3_bucket, key)

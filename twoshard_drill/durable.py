"""追加式持久化日志：每条记录一行 JSON，写入后 flush + fsync。

进程重启后通过 replay 重建内存状态，模拟真实数据库的 WAL。
"""
from __future__ import annotations

import json
import os


class DurableLog:
    def __init__(self, path: str):
        self.path = path
        directory = os.path.dirname(path) or "."
        os.makedirs(directory, exist_ok=True)
        is_new = not os.path.exists(path)
        self._file = open(path, "a+", encoding="utf-8")
        if is_new:
            # 目录项本身也需要 fsync，才能保证新建文件在掉电后可见
            dir_fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        self.records: list[dict] = list(self._read_all())

    def _read_all(self):
        self._file.seek(0)
        for line in self._file:
            line = line.strip()
            if line:
                yield json.loads(line)

    def append(self, record: dict) -> dict:
        self._file.write(json.dumps(record, ensure_ascii=False) + "\n")
        self._file.flush()
        os.fsync(self._file.fileno())
        self.records.append(record)
        return record

    def all(self) -> list[dict]:
        return list(self.records)

    def close(self) -> None:
        self._file.close()

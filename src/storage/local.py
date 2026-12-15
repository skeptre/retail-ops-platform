import os
import shutil
import uuid
from pathlib import Path
from typing import Optional


class LocalStore:
    """Landing store backed by a folder. Used for local runs and tests.

    Every write goes to a temporary file first and is then moved into place
    with os.replace, which is all-or-nothing on Windows and Linux. A crash
    half way leaves the old file (or no file), never a half-written one.
    """

    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        return self.root / key

    def _write_atomically(self, key: str, write) -> None:
        target = self._path(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = target.with_name(f'{target.name}.{uuid.uuid4().hex}.tmp')
        try:
            write(temp)
            os.replace(temp, target)
        except BaseException:
            temp.unlink(missing_ok=True)
            raise

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def upload(self, local_path: Path, key: str) -> None:
        self._write_atomically(key, lambda temp: shutil.copyfile(local_path, temp))

    def download(self, key: str, local_path: Path) -> Path:
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self._path(key), local_path)
        return local_path

    def read_text(self, key: str) -> Optional[str]:
        path = self._path(key)
        return path.read_text(encoding='utf-8') if path.is_file() else None

    def write_text(self, key: str, content: str) -> None:
        self._write_atomically(key, lambda temp: temp.write_text(content, encoding='utf-8'))

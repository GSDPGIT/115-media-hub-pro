import copy
import json
import os
import shutil
import threading
from typing import Any, Callable, Dict, Optional


class JsonConfigStore:
    """Thread-safe JSON config store with atomic write, backup recovery, and mtime cache (P2-05)."""

    def __init__(
        self,
        path: str,
        default_factory: Callable[[], Dict[str, Any]],
        normalize: Callable[[Dict[str, Any]], Dict[str, Any]],
        post_load: Optional[Callable[[Dict[str, Any]], None]] = None,
        post_save: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> None:
        self._path = path
        self._default_factory = default_factory
        self._normalize = normalize
        self._post_load = post_load
        self._post_save = post_save
        self._lock = threading.Lock()
        self._cache_value: Optional[Dict[str, Any]] = None
        self._cache_mtime_ns: int = -1

    @property
    def _backup_path(self) -> str:
        return f"{self._path}.bak"

    def _clone(self, value: Dict[str, Any]) -> Dict[str, Any]:
        return copy.deepcopy(value)

    def _ensure_parent(self) -> None:
        parent = os.path.dirname(os.path.abspath(self._path))
        if parent:
            os.makedirs(parent, exist_ok=True)

    def _get_mtime_ns(self) -> int:
        try:
            return int(os.stat(self._path).st_mtime_ns)
        except Exception:
            return -1

    def _write_file(self, payload: Dict[str, Any]) -> None:
        self._ensure_parent()
        serialized = json.dumps(payload, ensure_ascii=False, indent=2)
        tmp_path = f"{self._path}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                f.write(serialized)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
            # 替换前保留最后一份有效配置的 .bak 备份
            if os.path.isfile(self._path):
                try:
                    with open(self._path, "r", encoding="utf-8") as prev_f:
                        json.load(prev_f)
                    bak_tmp = f"{self._backup_path}.{os.getpid()}.{threading.get_ident()}.tmp"
                    shutil.copyfile(self._path, bak_tmp)
                    os.replace(bak_tmp, self._backup_path)
                except Exception:
                    pass
            os.replace(tmp_path, self._path)
        except Exception:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            raise

    def _ensure_exists(self) -> None:
        if os.path.exists(self._path):
            return
        if os.path.isfile(self._backup_path):
            try:
                with open(self._backup_path, "r", encoding="utf-8") as bf:
                    raw = json.load(bf)
                if isinstance(raw, dict):
                    self._write_file(self._normalize(raw))
                    return
            except Exception:
                pass
        payload = self._normalize(self._default_factory())
        self._write_file(payload)
        if self._post_save:
            self._post_save(payload)

    def _load_file(self) -> Dict[str, Any]:
        try:
            with open(self._path, "r", encoding="utf-8") as f:
                raw = json.load(f)
        except json.JSONDecodeError:
            if os.path.isfile(self._backup_path):
                with open(self._backup_path, "r", encoding="utf-8") as bf:
                    raw = json.load(bf)
                recovered = self._normalize(raw if isinstance(raw, dict) else {})
                self._write_file(recovered)
                if self._post_load:
                    self._post_load(recovered)
                return recovered
            raise
        payload = raw if isinstance(raw, dict) else {}
        normalized = self._normalize(payload)
        if self._post_load:
            self._post_load(normalized)
        return normalized

    def get(self) -> Dict[str, Any]:
        with self._lock:
            self._ensure_exists()
            mtime_ns = self._get_mtime_ns()
            if self._cache_value is not None and mtime_ns == self._cache_mtime_ns:
                return self._clone(self._cache_value)
            loaded = self._load_file()
            self._cache_value = loaded
            self._cache_mtime_ns = self._get_mtime_ns()
            return self._clone(loaded)

    def save(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        normalized = self._normalize(payload if isinstance(payload, dict) else {})
        with self._lock:
            self._write_file(normalized)
            if self._post_save:
                self._post_save(normalized)
            self._cache_value = normalized
            self._cache_mtime_ns = self._get_mtime_ns()
            return self._clone(normalized)

    def update(self, mutator: Callable[[Dict[str, Any]], Optional[Dict[str, Any]]]) -> Dict[str, Any]:
        """原子读改写事务：在同一把锁内完成读取、变更与原子落盘，避免跨调用覆盖。"""
        with self._lock:
            self._ensure_exists()
            current = self._clone(self._load_file())
            updated = mutator(current)
            target = updated if isinstance(updated, dict) else current
            normalized = self._normalize(target)
            self._write_file(normalized)
            if self._post_save:
                self._post_save(normalized)
            self._cache_value = normalized
            self._cache_mtime_ns = self._get_mtime_ns()
            return self._clone(normalized)

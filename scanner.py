import os
import hashlib
import stat
import logging
from pathlib import Path, PurePosixPath
from typing import Dict, List, Set, Optional, Callable, Iterator
from models import FileEntry

logger = logging.getLogger(__name__)


class FileScanner:
    def __init__(
        self,
        source_path: str,
        exclude_patterns: Optional[List[str]] = None,
        chunk_size: int = 1024 * 1024 * 4,
        progress_callback: Optional[Callable[[int, int, str], None]] = None,
    ):
        self.source_path = os.path.abspath(source_path)
        self.exclude_patterns = exclude_patterns or []
        self.chunk_size = chunk_size
        self.progress_callback = progress_callback
        self._exclude_dirs: Set[str] = {
            ".git", ".svn", ".hg", ".bzr",
            "__pycache__", "node_modules",
            ".venv", "venv", ".idea", ".vscode",
        }
        self._exclude_exts: Set[str] = {
            ".tmp", ".swp", ".swo", "~",
        }

    def _should_exclude(self, path: str, is_dir: bool = False) -> bool:
        rel = os.path.relpath(path, self.source_path)
        name = os.path.basename(path)
        if is_dir:
            if name in self._exclude_dirs:
                return True
        else:
            if name in self._exclude_exts:
                return True
            for ext in self._exclude_exts:
                if name.endswith(ext):
                    return True
        for pattern in self.exclude_patterns:
            import fnmatch
            if fnmatch.fnmatch(rel, pattern) or fnmatch.fnmatch(name, pattern):
                return True
        return False

    def _compute_sha256(self, filepath: str) -> str:
        h = hashlib.sha256()
        try:
            with open(filepath, "rb") as f:
                while True:
                    chunk = f.read(self.chunk_size)
                    if not chunk:
                        break
                    h.update(chunk)
        except (PermissionError, OSError) as e:
            logger.warning(f"Cannot read {filepath}: {e}")
            return ""
        return h.hexdigest()

    def _iter_files(self) -> Iterator[str]:
        for root, dirs, files in os.walk(self.source_path, followlinks=False):
            dirs[:] = [
                d for d in dirs
                if not self._should_exclude(os.path.join(root, d), is_dir=True)
            ]
            for fname in files:
                fpath = os.path.join(root, fname)
                if self._should_exclude(fpath, is_dir=False):
                    continue
                if os.path.islink(fpath):
                    continue
                yield fpath

    def _iter_dirs(self) -> Iterator[str]:
        for root, dirs, files in os.walk(self.source_path, followlinks=False):
            dirs[:] = [
                d for d in dirs
                if not self._should_exclude(os.path.join(root, d), is_dir=True)
            ]
            rel_root = os.path.relpath(root, self.source_path)
            if rel_root != ".":
                yield root

    def scan(self) -> Dict[str, FileEntry]:
        result: Dict[str, FileEntry] = {}
        total_files = self._count_files()
        processed = 0

        for dpath in self._iter_dirs():
            rel = os.path.relpath(dpath, self.source_path)
            rel = rel.replace(os.sep, "/")
            try:
                st = os.stat(dpath)
                entry = FileEntry(
                    path=rel,
                    size=0,
                    mtime=st.st_mtime,
                    sha256="",
                    is_dir=True,
                    mode=stat.S_IMODE(st.st_mode),
                )
                result[rel] = entry
            except (PermissionError, OSError) as e:
                logger.warning(f"Cannot stat dir {dpath}: {e}")

        for fpath in self._iter_files():
            rel = os.path.relpath(fpath, self.source_path)
            rel = rel.replace(os.sep, "/")
            try:
                st = os.stat(fpath)
                sha = self._compute_sha256(fpath)
                if not sha:
                    continue
                entry = FileEntry(
                    path=rel,
                    size=st.st_size,
                    mtime=st.st_mtime,
                    sha256=sha,
                    is_dir=False,
                    mode=stat.S_IMODE(st.st_mode),
                )
                result[rel] = entry
            except (PermissionError, OSError) as e:
                logger.warning(f"Cannot stat file {fpath}: {e}")
            processed += 1
            if self.progress_callback:
                self.progress_callback(processed, total_files, rel)

        return result

    def _count_files(self) -> int:
        count = 0
        for _ in self._iter_files():
            count += 1
        return count

    def scan_quick(self, known_entries: Optional[Dict[str, FileEntry]] = None) -> Dict[str, FileEntry]:
        known_entries = known_entries or {}
        result: Dict[str, FileEntry] = {}
        total_files = self._count_files()
        processed = 0

        for dpath in self._iter_dirs():
            rel = os.path.relpath(dpath, self.source_path)
            rel = rel.replace(os.sep, "/")
            try:
                st = os.stat(dpath)
                entry = FileEntry(
                    path=rel,
                    size=0,
                    mtime=st.st_mtime,
                    sha256="",
                    is_dir=True,
                    mode=stat.S_IMODE(st.st_mode),
                )
                result[rel] = entry
            except (PermissionError, OSError) as e:
                logger.warning(f"Cannot stat dir {dpath}: {e}")

        for fpath in self._iter_files():
            rel = os.path.relpath(fpath, self.source_path)
            rel = rel.replace(os.sep, "/")
            try:
                st = os.stat(fpath)
                known = known_entries.get(rel)
                needs_hash = True
                if known and not known.is_dir:
                    if known.size == st.st_size and abs(known.mtime - st.st_mtime) < 0.001:
                        needs_hash = False
                        entry = FileEntry(
                            path=rel,
                            size=st.st_size,
                            mtime=st.st_mtime,
                            sha256=known.sha256,
                            is_dir=False,
                            mode=stat.S_IMODE(st.st_mode),
                        )
                        result[rel] = entry
                if needs_hash:
                    sha = self._compute_sha256(fpath)
                    if not sha:
                        processed += 1
                        continue
                    entry = FileEntry(
                        path=rel,
                        size=st.st_size,
                        mtime=st.st_mtime,
                        sha256=sha,
                        is_dir=False,
                        mode=stat.S_IMODE(st.st_mode),
                    )
                    result[rel] = entry
            except (PermissionError, OSError) as e:
                logger.warning(f"Cannot stat file {fpath}: {e}")
            processed += 1
            if self.progress_callback:
                self.progress_callback(processed, total_files, rel)

        return result

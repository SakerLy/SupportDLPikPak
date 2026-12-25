import hashlib
import os
import re
from pathlib import Path


_INVALID_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


def safe_name(name: str) -> str:
    """Tên file/thư mục hợp lệ trên Windows/Android/iOS, không thoát ra ngoài thư mục tải."""
    name = _INVALID_CHARS.sub("_", name or "").strip().rstrip(". ")
    if name in ("", ".", ".."):
        name = "_"
    if name.split(".")[0].upper() in _RESERVED_NAMES:
        name = "_" + name
    # Giới hạn 200 byte để còn chỗ cho hậu tố .tmp/.ckpt
    while len(name.encode("utf-8")) > 200:
        stem, dot, ext = name.rpartition(".")
        if dot and stem and len(ext) <= 10:
            name = stem[:-1] + "." + ext
        else:
            name = name[:-1]
    return name


def long_path(path: Path) -> Path:
    """Windows giới hạn đường dẫn 260 ký tự, trừ khi có tiền tố \\\\?\\"""
    full = os.path.abspath(path)
    if os.name != "nt" or full.startswith("\\\\?\\"):
        return Path(full)
    if full.startswith("\\\\"):  # ổ mạng \\server\share
        return Path("\\\\?\\UNC" + full[1:])
    return Path("\\\\?\\" + full)


def gcid(path: Path) -> str:
    """Mã `hash` của PikPak: SHA-1 của chuỗi các SHA-1 từng khối (theo rclone)."""
    size = os.path.getsize(path)
    block = 256 * 1024
    while size / block > 512 and block < 2 * 1024 * 1024:
        block *= 2
    total = hashlib.sha1()
    with open(path, "rb") as f:
        while data := f.read(block):
            total.update(hashlib.sha1(data).digest())
    return total.hexdigest().upper()


def safe_rel_dir(path: str) -> Path:
    # file_data["path"] dạng "Thư mục/Con/file.ext" (luôn dùng "/")
    parts = [safe_name(p) for p in (path or "").split("/")[:-1] if p]
    return Path(*parts) if parts else Path()

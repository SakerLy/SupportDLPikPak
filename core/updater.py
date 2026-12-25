import os
import shutil
import sys
import tempfile
import time
import webbrowser
import json
import zipfile
import urllib.request
from pathlib import Path
from rich.panel import Panel
from rich.markup import escape as rich_escape
from rich.prompt import Confirm
from config.settings import (
    console,
    Language,
    APP_VERSION,
    GITHUB_ZIP_URL,
    GITHUB_VERSION_URL,
    GITHUB_RELEASE_URL,
    IS_FROZEN,
    BASE_DIR,
)
from core.logger import logger


class UpdateManager:
    API_URL = "https://api.github.com/repos/SakerLy/SupportDLPikPak/releases/latest"

    @staticmethod
    def check_for_updates():
        if "raw.githubusercontent.com" not in GITHUB_VERSION_URL:
            return
        found_update = False
        latest_tag = ""
        html_url = ""
        zip_url = GITHUB_ZIP_URL
        body = ""
        try:
            with console.status(
                f"[bold cyan]{Language.get('update_check')}", spinner="dots"
            ):
                with urllib.request.urlopen(UpdateManager.API_URL, timeout=5) as resp:
                    data = json.load(resp)
                latest_tag = data.get("tag_name", "0.0.0").lstrip("v")
                html_url = data.get("html_url", GITHUB_RELEASE_URL)
                # Tải đúng mã của bản release, không phải nhánh main (có thể đang dở dang)
                zip_url = data.get("zipball_url") or GITHUB_ZIP_URL
                body = data.get("body") or "No description"
                if UpdateManager.is_newer_version(latest_tag, APP_VERSION):
                    found_update = True
        except Exception:
            pass

        if found_update:
            console.print(
                Panel(
                    f"[bold yellow]{Language.get('update_found')}: v{latest_tag}[/]\n[dim]Current: {APP_VERSION}[/]\n\n[white]{rich_escape(body)}[/]",
                    title="UPDATE",
                    border_style="green",
                )
            )
            time.sleep(0.5)
            try:
                if IS_FROZEN:
                    if Confirm.ask(Language.get("update_ask_web")):
                        webbrowser.open(html_url)
                else:
                    if Confirm.ask(Language.get("update_ask_src")):
                        UpdateManager.perform_full_zip_update(zip_url)
            except Exception:
                pass

    @staticmethod
    def is_newer_version(remote, local):
        try:
            r = [int(x) for x in remote.split(".")]
            l = [int(x) for x in local.split(".")]
            return r > l
        except Exception:
            return False

    @staticmethod
    def apply_files(source, dest):
        """Chuyển file từ source sang dest; một file lỗi (bị khóa...) thì trả lại toàn bộ
        bản cũ, không để lẫn hai phiên bản. Hai thư mục phải cùng ổ đĩa."""
        keep = {"config.json", "downloads", "logs", ".cache", "cloud_temp.json"}
        files = [p.relative_to(source) for p in source.rglob("*") if p.is_file()]
        done = []
        backup = Path(tempfile.mkdtemp(prefix="update_backup_", dir=dest))
        try:
            for rel in files:
                if rel.parts[0] in keep:
                    continue
                if (dest / rel).is_dir():
                    raise IsADirectoryError(str(dest / rel))
                (dest / rel).parent.mkdir(parents=True, exist_ok=True)
                (backup / rel).parent.mkdir(parents=True, exist_ok=True)
                if (dest / rel).exists():
                    os.replace(dest / rel, backup / rel)
                done.append(rel)
                os.replace(source / rel, dest / rel)
        except BaseException:
            for rel in reversed(done):
                try:
                    if (backup / rel).exists():
                        os.replace(backup / rel, dest / rel)
                    else:
                        (dest / rel).unlink(missing_ok=True)
                except OSError:
                    logger.exception("Không khôi phục được %s", rel)
            # Còn file chưa trả lại được thì giữ bản sao lưu, đó là bản duy nhất
            if any(p.is_file() for p in backup.rglob("*")):
                logger.error("Bản cũ của các file chưa khôi phục nằm ở %s", backup)
            else:
                shutil.rmtree(backup, ignore_errors=True)
            raise
        shutil.rmtree(backup, ignore_errors=True)

    @staticmethod
    def perform_full_zip_update(zip_url=GITHUB_ZIP_URL):
        temp_zip = BASE_DIR / "update_temp.zip"
        extract_path = BASE_DIR / "update_temp_folder"
        try:
            # Còn sót từ lần cập nhật bị tắt ngang thì có thể là bản cũ
            shutil.rmtree(extract_path, ignore_errors=True)
            with console.status(
                "[bold green]Downloading full update package...", spinner="arrow3"
            ):
                with urllib.request.urlopen(zip_url, timeout=30) as r, open(temp_zip, "wb") as f:
                    shutil.copyfileobj(r, f)

            with console.status(
                "[bold blue]Extracting and applying files...", spinner="dots"
            ):
                with zipfile.ZipFile(temp_zip, "r") as zip_ref:
                    zip_ref.extractall(extract_path)
                subfolders = [f for f in extract_path.iterdir() if f.is_dir()]
                if not subfolders:
                    raise Exception("Invalid ZIP structure")
                source_folder = subfolders[0]
                UpdateManager.apply_files(source_folder, BASE_DIR)

            console.print(f"[bold green]{Language.get('update_done')}[/]")
            if temp_zip.exists():
                temp_zip.unlink()
            if extract_path.exists():
                shutil.rmtree(extract_path)
            time.sleep(2)
            if os.name == "nt":
                # execv trên Windows không giữ console và lỗi với đường dẫn có dấu cách
                import subprocess

                subprocess.call([sys.executable] + sys.argv)
                sys.exit(0)
            os.execv(sys.executable, [sys.executable] + sys.argv)
        except Exception as e:
            logger.exception("Update failed")
            console.print(f"[bold red]{Language.get('update_fail')}: {e}[/]")
            if temp_zip.exists():
                temp_zip.unlink()
            if extract_path.exists():
                shutil.rmtree(extract_path)

import threading
import time
import asyncio
import re
import aiofiles
import errno
from urllib.parse import unquote
from config.settings import Config, console, Language
from core.pikpak.api import PikPakAPI, ShareError, TreeBuilder
from core.pikpak.account_pool import get_pool
from core.logger import logger
from core.download.paths import gcid, long_path, safe_name, safe_rel_dir
from core.download.dashboard import DashboardMixin, DONE_STATUS, SKIP_STATUS, FAIL_STATUSES
from core.download.segmented import (
    SegmentedDownloadMixin,
    DiskFullError,
    RangeNotSupported,
)
from core.download.cloud_restore import CloudRestoreMixin, STRIPE_MIN_SIZE

_AUTO_CONN = [
    (2 * 1024 * 1024 * 1024, 32),  # > 2GB: 32 Connections
    (1024 * 1024 * 1024, 24),  # > 1GB: 24 Connections
    (500 * 1024 * 1024, 16),  # > 500MB: 16 Connections
    (50 * 1024 * 1024, 8),  # > 50MB: 8 Connections
]


class Downloader(DashboardMixin, SegmentedDownloadMixin, CloudRestoreMixin):
    def __init__(self):
        self.api = PikPakAPI()
        self.tree_builder = TreeBuilder(self.api)
        self.reset_progress()

    def reset_progress(self):
        self.progress_data = {}
        self.monitor_active = False
        self.total_files_count = 0
        self.total_batch_size = 0
        self.cancel_event = threading.Event()
        self.bg_tasks = set()
        self.full_accounts = set()
        self.active_cloud_ids = set()
        self.hash_mismatches = []
        self._gc_done = False
        self._gc_lock = asyncio.Lock()

    async def _bg_delete(self, api_client, file_id):
        for _ in range(3):
            try:
                if await asyncio.wait_for(api_client.delete_file(file_id), timeout=10.0):
                    return
            except Exception:
                pass
            await asyncio.sleep(2)
        logger.warning("Chưa xóa được file tạm trên cloud, sẽ dọn ở lần mở tool sau")

    @staticmethod
    def format_size(size):
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if size < 1024:
                return f"{size:.2f} {unit}"
            size /= 1024
        return f"{size:.2f} PB"

    @staticmethod
    def format_time(seconds):
        if seconds < 0 or seconds > 86400 * 3:
            return "--:--"
        m, s = divmod(int(seconds), 60)
        h, m = divmod(m, 60)
        return f"{h:02d}:{m:02d}:{s:02d}" if h > 0 else f"{m:02d}:{s:02d}"

    def _natural_key(self, item):
        return [
            int(s) if s.isdecimal() else s.lower()  # "²".isdigit() đúng nhưng int() lỗi
            for s in re.split(r"(\d+)", item["name"])
        ]

    def _recursive_sort(self, node):
        if "files" in node:
            node["files"].sort(key=self._natural_key)
        if "folders" in node:
            node["folders"].sort(key=self._natural_key)
            for f in node["folders"]:
                self._recursive_sort(f)

    def _resolve_conn(self, file_size: int) -> int:
        cfg = Config.CONCURRENT_THREADS
        for threshold, auto in _AUTO_CONN:
            if file_size >= threshold:
                return max(cfg, auto)
        return max(cfg, 2)

    async def get_tree_and_prepare(self, url, password):
        m = re.search(r"/s/([A-Za-z0-9_-]+)", url)
        if not m:
            return None
        share_id = m.group(1)
        # Link dạng .../s/xxx?pwd=yyy tự kèm mật khẩu của riêng nó
        in_url = re.search(r"[?&]pwd=([^&#]+)", url)
        if in_url:
            password = unquote(in_url.group(1))
        if not await self.api.ensure_token():
            return None
        files, ptoken = await self.api.get_share_info(share_id, password)
        if not files:
            return None
        tree = await self.tree_builder.build_tree(files, "", share_id, ptoken)
        self._recursive_sort(tree)
        return {
            "folders": tree["folders"],
            "files": tree["files"],
            "share_id": share_id,
            "pass_token": ptoken,
        }

    async def my_files_tree(self, files):
        """Như get_tree_and_prepare nhưng cho file trên cloud của tài khoản chính."""
        tree = await self.tree_builder.build_tree(files, "", None, "")
        self._recursive_sort(tree)
        return {**tree, "share_id": None, "pass_token": ""}

    async def list_cloud_folder(self, folder_id):
        if not await self.api.ensure_token():
            return None
        files = await self.api.list_my_files(folder_id)
        return sorted(
            files, key=lambda f: (f.get("kind") != "drive#folder", self._natural_key(f))
        )

    async def offline_download(self, url, on_progress):
        """Tải magnet/URL về cloud rồi trả về cây file. on_progress(%) trả False để thôi
        chờ (PikPak vẫn tải tiếp trên cloud), khi đó kết quả là None."""
        if not await self.api.ensure_token():
            return None
        task = await self.api.add_offline_task(url)
        while task["id"]:
            info = await self.api.get_task(task["id"])
            phase = info.get("phase")
            if phase == "PHASE_TYPE_ERROR":
                raise ShareError(info.get("message") or phase)
            if phase == "PHASE_TYPE_COMPLETE":
                task["file_id"] = info.get("file_id") or task["file_id"]
                break
            for _ in range(10):
                if not on_progress(info.get("progress") or 0):
                    return None
                await asyncio.sleep(0.3)
        return await self.my_files_tree([await self.api.get_my_file(task["file_id"])])

    async def converted_copies(self, files):
        """[(file, bản chuyển mã hoặc None)] cho các video không lưu được lên cloud."""
        try:
            return [(f, await self._converted_copy(f)) for f in files]
        finally:
            await self.close_session()

    async def _converted_copy(self, f):
        try:
            if not await self.api.ensure_token():
                return None
            media = await self.api.get_converted_media(
                f["_share_id"], f["id"], f["_pass_token"]
            )
            if not media:
                return None
            # Hỏi cả file nhưng chỉ đọc header: PikPak có thể chỉ cho xem trước phần đầu
            async with self._dl_session().get(
                media["link"]["url"], headers={"Range": "bytes=0-"}
            ) as r:
                m = re.fullmatch(
                    r"bytes 0-(\d+)/(\d+)", r.headers.get("Content-Range", "")
                )
            if not m or int(m[1]) + 1 != int(m[2]):
                logger.warning(f"Bản chuyển mã của '{f['name']}' không tải được trọn vẹn")
                return None
        except Exception:
            logger.exception(f"Không lấy được bản chuyển mã của '{f['name']}'")
            return None
        ext = "ts" if (media.get("video") or {}).get("video_type") == "mpegts" else "mp4"
        name = f"{f['name']} ({media.get('media_name')}).{ext}"
        folder, slash, _ = f["path"].rpartition("/")
        # media_id cũng là mã GCID của bản chuyển mã
        return {
            **f,
            "name": name,
            "path": folder + slash + name,
            "size": int(m[2]),
            "hash": media["media_id"],
            "_media_id": media["media_id"],
        }

    def start_monitor(self, total_count, total_size_bytes):
        self.monitor_active = True
        self.total_files_count = total_count
        self.total_batch_size = total_size_bytes

    def stop_monitor(self):
        self.monitor_active = False

    # -------------------------------------------------------------------------
    # MAIN DOWNLOADER LOGIC CHO SINGLE FILE
    # -------------------------------------------------------------------------
    async def download_single_file(
        self, file_data, share_id, pass_token, thread_id, api=None
    ):
        if self.cancel_event.is_set():
            if self.progress_data.get(thread_id, {}).get("status") != "Waiting":
                self.progress_data[thread_id].update({"status": "Cancelled"})
            return False

        name = file_data["name"]
        real_total_size = int(file_data["size"])
        HEAVY_EXTS = {
            ".mp4",
            ".mkv",
            ".avi",
            ".mov",
            ".wmv",
            ".flv",
            ".webm",
            ".ts",
            ".iso",
            ".m4v",
            ".rar",
            ".zip",
            ".7z",
        }
        own_file = share_id is None
        media_id = file_data.get("_media_id")  # bản chuyển mã: luôn tải thẳng
        use_premium = not media_id and (
            own_file
            or any(name.lower().endswith(e) for e in HEAVY_EXTS)
            or Config.FORCE_PREMIUM_MODE
        )

        logger.info(
            f"Bắt đầu tiến trình tải file: '{name}' | Dung lượng: {self.format_size(real_total_size)} | Tải Premium: {use_premium}"
        )

        self.progress_data[thread_id] = {
            "id": thread_id,
            "name": name,
            "percent": 0,
            "speed": 0,
            "status": "Init...",
            "done_bytes": 0,
            "total_bytes": real_total_size,
            "eta": 0,
        }

        pool = get_pool()
        if api is None:
            api = pool.acquire() or self.api

        save_dir = long_path(Config.get_download_dir() / safe_rel_dir(file_data["path"]))
        try:
            save_dir.mkdir(parents=True, exist_ok=True)
        except OSError as e:
            logger.error(f"Không tạo được thư mục {save_dir}: {e}")
            self.progress_data[thread_id]["status"] = "Disk Error"
            return False
        # `name` giữ nguyên để so khớp file trên cloud, còn tên file local thì làm sạch
        file_path = save_dir / safe_name(name)
        temp_file = file_path.parent / f".{file_path.name}.tmp"
        ckpt_file = temp_file.with_name(temp_file.name + ".ckpt")
        source_key = file_data.get("hash") or file_data["id"]

        BASE_HEADERS = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36",
            "Referer": "https://mypikpak.com/",
            "Accept": "*/*",
            "Accept-Encoding": "identity",
            "Connection": "keep-alive",
        }

        def _clean_local():
            # Chỉ xóa file tạm; file thật (nếu có) chỉ bị thay khi tải xong thành công
            for p in (temp_file, ckpt_file):
                try:
                    if p.exists():
                        p.unlink()
                except OSError:
                    pass

        t_start = time.time()

        def _set_status(s):
            self.progress_data[thread_id]["status"] = s
            if s.startswith(FAIL_STATUSES):
                logger.error(f"Tải thất bại '{name}': {s}")
            elif s == "Cancelled":
                logger.info(f"Đã hủy '{name}'")

        def _cancel_cleanup():
            # Giữ file tạm và checkpoint để lần sau tải tiếp, trừ khi cần nhả chỗ trên đĩa
            if self.progress_data[thread_id]["status"] == "Disk Full":
                _clean_local()
            else:
                _set_status("Cancelled")

        async def _finish() -> bool:
            mismatch = False
            expected = file_data.get("hash")
            if expected and real_total_size:
                _set_status("Verify...")
                actual = await asyncio.to_thread(gcid, temp_file)
                if self.cancel_event.is_set():
                    _cancel_cleanup()
                    return False
                mismatch = actual != expected.upper()
            try:
                temp_file.replace(file_path)
            except OSError as e:
                # File đích đang mở trong app khác: giữ bản vừa tải
                logger.error(f"Không ghi được {file_path}: {e}. Bản đã tải nằm ở {temp_file}")
                _set_status("Disk Error")
                return False
            if mismatch:
                # Chỉ cảnh báo, không bỏ file: mã hash lấy từ API không chính thức
                logger.warning(f"'{name}' không khớp mã kiểm tra: {actual} != {expected}")
                self.hash_mismatches.append(name)
            ckpt_file.unlink(missing_ok=True)
            took = max(time.time() - t_start, 0.001)
            logger.info(
                f"Hoàn tất '{name}' ({self.format_size(real_total_size)}) trong {took:.0f}s"
                f" | TB {self.format_size(real_total_size / took)}/s"
            )
            self.progress_data[thread_id].update(
                {
                    "percent": 100,
                    "speed": 0,
                    "status": DONE_STATUS,
                    "done_bytes": real_total_size,
                    "eta": 0,
                }
            )
            return True

        async def _single_stream(download_url) -> bool:
            try:
                # Luôn tải từ đầu: chỉ dùng cho file dưới 1 MB, server không hỗ trợ
                # Range hoặc máy không đủ bộ nhớ ảo để tải đa luồng
                session = self._dl_session()
                async with session.get(download_url, headers=BASE_HEADERS) as r:
                    if r.status != 200:
                        _clean_local()
                        _set_status(f"Err {r.status}")
                        return False

                    done = 0
                    start = time.time()
                    last_t = start
                    last_d = done
                    current_speed = 0.0

                    # Checkpoint cũ (có thể của file khác) không còn khớp với file tạm sắp ghi
                    ckpt_file.unlink(missing_ok=True)
                    async with aiofiles.open(temp_file, "wb") as f:
                        async for chunk in r.content.iter_any():
                            if self.cancel_event.is_set():
                                _clean_local()
                                _cancel_cleanup()
                                return False
                            if chunk:
                                try:
                                    await f.write(chunk)
                                except OSError as e:
                                    if e.errno == errno.ENOSPC:
                                        console.print(f"\n[bold red]{Language.get('err_disk_full')}[/]")
                                        _set_status("Disk Full")
                                        self.cancel_event.set()
                                        return False
                                    raise
                                done += len(chunk)
                                now = time.time()
                                if now - last_t >= 0.5:
                                    inst_speed = max(0, done - last_d) / max(
                                        now - last_t, 0.001
                                    )
                                    if current_speed == 0:
                                        current_speed = inst_speed
                                    else:
                                        current_speed = (current_speed * 0.7) + (
                                            inst_speed * 0.3
                                        )

                                    percent = (
                                        min((done / real_total_size) * 100, 100)
                                        if real_total_size
                                        else 0
                                    )
                                    eta = (
                                        (real_total_size - done) / current_speed
                                        if current_speed > 0
                                        else 0
                                    )
                                    self.progress_data[thread_id].update(
                                        {
                                            "percent": percent,
                                            "speed": current_speed,
                                            "status": "DL...",
                                            "done_bytes": done,
                                            "eta": eta,
                                        }
                                    )
                                    last_t = now
                                    last_d = done

                # Phải đúng dung lượng: trang lỗi HTML trả về kèm mã 200 không được coi là file
                if temp_file.exists() and temp_file.stat().st_size == real_total_size:
                    return await _finish()
                _clean_local()
                _set_status("Failed")
                return False

            except Exception:
                logger.exception(f"Lỗi khi tải 1 luồng '{name}'")
                _clean_local()
                _set_status("Error")
                return False

        if file_path.exists() and file_path.stat().st_size == real_total_size:
            logger.info(f"Bỏ qua '{name}': đã có file cùng dung lượng")
            self.progress_data[thread_id].update(
                {
                    "percent": 100,
                    "speed": 0,
                    "status": SKIP_STATUS,
                    "done_bytes": real_total_size,
                    "eta": 0,
                }
            )
            return True

        if use_premium:
            my_file_id = None
            active_api = None
            owned = True
            dl_success = False
            replicas = []
            # Chỉ xóa sau khi tải những file do tool tạo ra (không xóa file của người dùng)
            cleanup = []

            # Xoay thứ tự để file này bắt đầu từ account được gán,
            # tránh mọi file cùng dồn vào account #1
            apis = pool.all_apis()
            if own_file:
                apis = [api]
            elif api in apis:
                k = apis.index(api)
                apis = apis[k:] + apis[:k]
            else:
                apis = [api] + apis

            if len(apis) > 1:
                _set_status(f"Init [{len(apis)} acc]...")

            try:
                if self.cancel_event.is_set():
                    _cancel_cleanup()
                    return False

                _set_status(Language.get("status_restore"))

                if own_file:
                    # File có sẵn trên cloud của người dùng: tải thẳng, không bao giờ xóa
                    my_file_id, active_api, owned = file_data["id"], api, False
                    if not await api.ensure_token():
                        _set_status("Auth Fail")
                        return False
                else:
                    my_file_id, active_api, owned = await self._restore_with_failover(
                        apis, name, real_total_size, share_id, file_data["id"], pass_token
                    )

                if not my_file_id:
                    if self.cancel_event.is_set():
                        _cancel_cleanup()
                        return False
                    full = all(id(a) in self.full_accounts for a in apis)
                    _set_status("Cloud Full" if full else "Restore Fail")
                    return False

                self.active_cloud_ids.add(my_file_id)
                replicas = [(active_api, my_file_id)]
                if owned:
                    cleanup.append((active_api, my_file_id))

                # File lớn: nhân bản sang các account rảnh để cộng dồn băng thông
                if real_total_size >= STRIPE_MIN_SIZE and len(apis) > 1:
                    extra = await self._restore_replicas(
                        apis, active_api, share_id, file_data["id"], pass_token
                    )
                    replicas += extra
                    cleanup += extra

                if self.cancel_event.is_set():
                    _cancel_cleanup()
                    return False

                _set_status(Language.get("status_getlink"))
                url_replicas = []
                stripe_urls = []
                for a, fid in replicas:
                    url = await self._unless_cancelled(
                        a.get_user_file_url(fid, attempts=8 if a is active_api else 3)
                    )
                    if url:
                        url_replicas.append((a, fid))
                        stripe_urls.append(url)

                if self.cancel_event.is_set():
                    _cancel_cleanup()
                    return False

                if not stripe_urls:
                    _set_status("No Link")
                    return False

                num_conn = self._resolve_conn(real_total_size)

                _set_status(f"DL x{num_conn}conn")
                logger.info(
                    f"[{name}] Tải bằng {len(stripe_urls)} account × {num_conn} luồng."
                )

                async def _get_fresh_urls():
                    out = []
                    for a, fid in url_replicas:
                        try:
                            await a.ensure_token()
                            out.append(await a.get_user_file_url(fid, attempts=2))
                        except Exception:
                            out.append(None)
                    return out

                try:
                    dl_success = await self._multi_conn_download(
                        stripe_urls,
                        BASE_HEADERS,
                        temp_file,
                        real_total_size,
                        thread_id,
                        num_conn,
                        _get_fresh_urls,
                        source_key,
                    )
                except DiskFullError:
                    console.print(f"\n[bold red]{Language.get('err_disk_full')}[/]")
                    _set_status("Disk Full")
                    self.cancel_event.set()
                except RangeNotSupported:
                    dl_success = None

                if self.cancel_event.is_set():
                    _cancel_cleanup()
                    return False

                if dl_success is None:
                    logger.warning(f"'{name}': không tải đa luồng được, chuyển sang 1 luồng")
                    _set_status("Fallback...")
                    dl_success = await _single_stream(stripe_urls[0])
                elif dl_success:
                    dl_success = await _finish()
                else:
                    # Giữ file tạm và checkpoint: lần sau tải tiếp từ chỗ dừng
                    _set_status("Failed")

            finally:
                for a, fid in replicas:
                    self.active_cloud_ids.discard(fid)
                for a, fid in cleanup:
                    task = asyncio.create_task(self._bg_delete(a, fid))
                    self.bg_tasks.add(task)
                    task.add_done_callback(self.bg_tasks.discard)

            return dl_success

        else:
            # FALLBACK DOWNLOAD (Khong dung acc premium)
            if self.cancel_event.is_set():
                _cancel_cleanup()
                return False

            if not await api.ensure_token():
                _set_status("Auth Fail")
                return False

            download_url = await self._unless_cancelled(
                api.get_download_url(share_id, file_data["id"], pass_token, media_id)
            )
            if self.cancel_event.is_set():
                _cancel_cleanup()
                return False
            if not download_url:
                _set_status("No URL")
                return False

            # Không hỏi trước bằng HEAD: server không hỗ trợ Range sẽ bị phát hiện
            # ngay ở phản hồi đầu tiên và chuyển sang tải 1 luồng
            if real_total_size > 1 * 1024 * 1024:
                num_conn = self._resolve_conn(real_total_size)
                _set_status(f"DL x{num_conn}conn")

                async def _fresh_direct():
                    await api.ensure_token()
                    u = await api.get_download_url(
                        share_id, file_data["id"], pass_token, media_id
                    )
                    return [u] if u else [download_url]

                try:
                    ok = await self._multi_conn_download(
                        [download_url],
                        BASE_HEADERS,
                        temp_file,
                        real_total_size,
                        thread_id,
                        num_conn,
                        _fresh_direct,
                        source_key,
                    )
                except DiskFullError:
                    console.print(f"\n[bold red]{Language.get('err_disk_full')}[/]")
                    _set_status("Disk Full")
                    self.cancel_event.set()
                    ok = False
                except RangeNotSupported:
                    ok = None

                if self.cancel_event.is_set():
                    _cancel_cleanup()
                    return False
                if ok:
                    return await _finish()
                if ok is False:
                    # Lỗi mạng: giữ file tạm và checkpoint để lần sau tải tiếp
                    _set_status("Failed")
                    return False
                _clean_local()
                logger.warning(f"'{name}': server không hỗ trợ tải đa luồng, chuyển sang 1 luồng")
                _set_status("Fallback...")

            return await _single_stream(download_url)

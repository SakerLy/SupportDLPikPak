import hashlib
import time
import uuid
import json
import asyncio
from config.settings import Config, console, Language
from core.cache import CacheManager
from core.net.http_client import HttpClient
from core.logger import logger
from core.pikpak import cloud_ledger


class PikPakLogin:
    USER_API = "https://user.mypikpak.com"
    CLIENT_ID = "YNxT9w7GMdWvEOKa"
    CLIENT_SECRET = "dbw2OtmVEeuUvIptb1Coyg"
    # CLIENT_VERSION và SALTS là một cặp: đổi riêng một cái thì PikPak báo "invalid captcha_sign"
    # Nguồn: github.com/OpenListTeam/OpenList, drivers/pikpak/util.go
    CLIENT_VERSION = "1.53.2"
    PACKAGE_NAME = "com.pikcloud.pikpak"
    SDK_VERSION = "2.0.6.206003"
    SALTS = [
        "SOP04dGzk0TNO7t7t9ekDbAmx+eq0OI1ovEx",
        "nVBjhYiND4hZ2NCGyV5beamIr7k6ifAsAbl",
        "Ddjpt5B/Cit6EDq2a6cXgxY9lkEIOw4yC1GDF28KrA",
        "VVCogcmSNIVvgV6U+AochorydiSymi68YVNGiz",
        "u5ujk5sM62gpJOsB/1Gu/zsfgfZO",
        "dXYIiBOAHZgzSruaQ2Nhrqc2im",
        "z5jUTBSIpBN9g4qSJGlidNAutX6",
        "KJE2oveZ34du/g1tiimm",
    ]

    def __init__(self, username, password, device_id):
        self.username = username
        self.password = password
        self.device_id = device_id or uuid.uuid4().hex

    def _captcha_sign(self, timestamp):
        base = (
            self.CLIENT_ID
            + self.CLIENT_VERSION
            + self.PACKAGE_NAME
            + self.device_id
            + timestamp
        )
        for s in self.SALTS:
            base = hashlib.md5((base + s).encode()).hexdigest()
        return "1." + base

    def _build_user_agent(self, user_id=""):
        sign = hashlib.sha1(f"{self.device_id}{self.PACKAGE_NAME}1appkey".encode())
        sign = hashlib.md5(sign.hexdigest().encode()).hexdigest()
        return (
            f"ANDROID-{self.PACKAGE_NAME}/{self.CLIENT_VERSION} protocolVersion/200 accesstype/ "
            f"clientid/{self.CLIENT_ID} clientversion/{self.CLIENT_VERSION} action_type/ networktype/WIFI "
            f"sessionid/ deviceid/{self.device_id} providername/NONE "
            f"devicesign/div101.{self.device_id}{sign} refresh_token/ "
            f"sdkversion/{self.SDK_VERSION} datetime/{int(time.time() * 1000)} usrno/{user_id} "
            f"appname/android-{self.PACKAGE_NAME} session_origin/ grant_type/ appid/ clientip/ "
            f"devicename/Xiaomi_M2004j7ac osversion/13 platformversion/10 accessmode/ devicemodel/M2004J7AC"
        )

    async def captcha_token(self, action, **who) -> str:
        """Xin captcha token cho một hành động; who là username (đăng nhập) hoặc user_id.
        Trả về "" nếu PikPak không cấp hoặc bắt người dùng tự xác minh."""
        ts = str(int(time.time() * 1000))
        payload = {
            "client_id": self.CLIENT_ID,
            "action": action,
            "device_id": self.device_id,
            "meta": {
                **who,
                "captcha_sign": self._captcha_sign(ts),
                "client_version": self.CLIENT_VERSION,
                "package_name": self.PACKAGE_NAME,
                "timestamp": ts,
            },
        }
        headers = {
            "Content-Type": "application/json",
            "User-Agent": self._build_user_agent(),
            "X-Device-Id": self.device_id,
        }
        code, data, _ = await HttpClient.request(
            "POST",
            f"{self.USER_API}/v1/shield/captcha/init",
            headers=headers,
            json_data=payload,
        )
        data = data or {}
        if data.get("url"):
            logger.warning("PikPak yêu cầu xác minh captcha, hãy đăng nhập trên app PikPak")
            return ""
        return data.get("captcha_token") or ""

    async def login(self):
        captcha_token = await self.captcha_token(
            f"POST:{self.USER_API}/v1/auth/signin", username=self.username, user_id=""
        )
        if not captcha_token:
            return None
        form_data = {
            "client_id": self.CLIENT_ID,
            "client_secret": self.CLIENT_SECRET,
            "username": self.username,
            "password": self.password,
            "captcha_token": captcha_token,
        }
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
            "User-Agent": self._build_user_agent(),
            "X-Device-Id": self.device_id,
            "X-Captcha-Token": captcha_token,
        }
        code, data, _ = await HttpClient.request(
            "POST",
            f"{self.USER_API}/v1/auth/signin",
            headers=headers,
            form_data=form_data,
            timeout=20,
        )
        if not data or "refresh_token" not in data:
            return None
        return {
            "access_token": data["access_token"],
            "refresh_token": data["refresh_token"],
            "user_id": data.get("sub", ""),
            "device_id": self.device_id,
        }


class ShareError(RuntimeError):
    """Link chia sẻ không đọc được; nội dung là share_status hoặc lỗi PikPak trả về."""


class PikPakAPI:
    BASE_URL = "https://api-drive.mypikpak.com"
    AUTH_URL = "https://user.mypikpak.com"
    TOKEN_TTL = 20 * 60
    _refreshing = set()

    def __init__(
        self, refresh_token: str = None, device_id: str = None, on_token_update=None
    ):
        # refresh_token=None => instance đại diện account chính, đọc credentials từ Config
        self._is_main = refresh_token is None
        self._refresh_token = refresh_token
        self.device_id = device_id
        self.on_token_update = on_token_update
        self.access_token = None
        self.user_id = ""
        self.headers = {}
        self._token_time = 0.0
        self._root_id = None
        # Tên hiển thị trong log ("MAIN", "#1"...) và lý do refresh thất bại gần nhất
        self.label = "MAIN" if self._is_main else "?"
        self.last_error = ""
        # True khi PikPak đã thu hồi refresh token: chỉ đăng nhập lại mới sửa được
        self.needs_relogin = False
        self._refresh_task = None
        # Mã chờ của các file đang được lưu lên cloud trong phiên này (GC không đụng tới)
        self.restoring = set()

    def _sync_main_credentials(self):
        Config.load_config()
        self._refresh_token = Config.REFRESH_TOKEN
        self.device_id = Config.DEVICE_ID

    def _persist_new_token(self, new_token: str):
        if new_token == self._refresh_token:
            return
        self._refresh_token = new_token
        try:
            if self._is_main:
                Config.REFRESH_TOKEN = new_token
                Config.save_config()
            elif self.on_token_update:
                self.on_token_update(new_token)
        except Exception:
            logger.exception("Không thể lưu refresh token mới")

    def token_valid(self) -> bool:
        return (
            bool(self.access_token)
            and (time.time() - self._token_time) < self.TOKEN_TTL
        )

    async def ensure_token(self) -> bool:
        if self.token_valid():
            return True
        # Nhiều file cùng hết hạn token một lúc: chỉ gửi MỘT lần refresh, các file khác
        # chờ kết quả đó. Refresh song song bằng cùng refresh token sẽ bị PikPak từ chối.
        # Dùng task (không dùng Lock) vì mỗi _run() là một event loop mới.
        task = self._refresh_task
        if task is None or task.done():
            task = self._refresh_task = asyncio.ensure_future(self.refresh_token())
            self._refreshing.add(task)
            task.add_done_callback(self._refreshing.discard)
        return await asyncio.shield(task)

    @classmethod
    async def finish_refreshes(cls):
        """Gọi trước khi đóng event loop: ngắt giữa lúc PikPak đổi refresh token thì token
        mới bị mất và phải đăng nhập lại."""
        await asyncio.gather(*cls._refreshing, return_exceptions=True)

    async def refresh_token(self) -> bool:
        if self._is_main:
            self._sync_main_credentials()
        if not self._refresh_token:
            console.print(f"[bold red]{Language.get('token_missing')}[/]")
            return False

        ua = PikPakLogin("", "", self.device_id)._build_user_agent(self.user_id)
        headers = {
            "User-Agent": ua,
            "X-Device-Id": self.device_id,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        form = {
            "client_id": PikPakLogin.CLIENT_ID,
            "client_secret": PikPakLogin.CLIENT_SECRET,
            "grant_type": "refresh_token",
            "refresh_token": self._refresh_token,
        }
        code, data, text = await HttpClient.request(
            "POST",
            f"{self.AUTH_URL}/v1/auth/token",
            retries=3,
            headers=headers,
            form_data=form,
            timeout=15,
        )
        if not data or "access_token" not in data:
            err = (data or {}).get("error", "") if isinstance(data, dict) else ""
            desc = (
                (data or {}).get("error_description", "") if isinstance(data, dict) else ""
            )
            err_code = (data or {}).get("error_code", "") if isinstance(data, dict) else ""
            # invalid_grant = token bị thu hồi / hết hạn / đã bị thay bằng token mới hơn
            self.needs_relogin = err == "invalid_grant"
            self.last_error = (
                f"{err} {err_code}: {desc}".strip(" :")
                if err
                else (f"HTTP {code}" if code else (text or "network error")[:120])
            )
            # Nội dung phản hồi đầy đủ đã có ở dòng DEBUG của HttpClient
            logger.error(
                "Account %s: refresh token thất bại (HTTP %s, %s)%s",
                self.label,
                code,
                self.last_error,
                " — cần đăng nhập lại" if self.needs_relogin else "",
            )
            return False

        self.needs_relogin = False
        self.last_error = ""
        self.access_token = data["access_token"]
        self.user_id = data.get("sub") or self.user_id
        self._token_time = time.time()
        self.headers = {
            "Authorization": f"Bearer {self.access_token}",
            "x-device-id": self.device_id,
        }
        if data.get("refresh_token"):
            self._persist_new_token(data["refresh_token"])
        return True

    async def request(self, method, path, **kwargs):
        """Gọi api-drive. Token hết hiệu lực giữa chừng (tải nhiều giờ, đăng nhập nơi
        khác) hoặc bị đòi captcha thì làm mới rồi gọi lại, mỗi loại một lần."""
        renewed = set()
        while True:
            used = self.headers
            captcha = used.get("X-Captcha-Token")
            result = await HttpClient.request(
                method, f"{self.BASE_URL}{path}", headers=used, **kwargs
            )
            code, data, _ = result
            error = data.get("error") if isinstance(data, dict) else None
            # Request khác có thể đã làm mới xong trong lúc chờ: không làm mới thừa
            if error == "captcha_invalid" and used and "captcha" not in renewed:
                renewed.add("captcha")
                if self.headers.get("X-Captcha-Token") == captcha:
                    token = await PikPakLogin("", "", self.device_id).captcha_token(
                        f"{method}:{path}", user_id=self.user_id
                    )
                    if not token:
                        return result
                    self.headers["X-Captcha-Token"] = token
            elif code == 401 and used and "login" not in renewed:
                renewed.add("login")
                if self.headers is used:
                    self.access_token = None
                if not await self.ensure_token():
                    return result
                # Refresh thay toàn bộ header, mất cả captcha token vừa xin
                renewed.discard("captcha")
            else:
                return result

    async def get_share_info(self, share_id, password):
        if Config.USE_CACHE:
            cached = CacheManager.get("share_info", share_id, password)
            if cached:
                return cached["files"], cached["pass_code_token"]
        all_files = []
        next_token = None
        pass_token = ""
        with console.status(f"[cyan]{Language.get('analyzing')}", spinner="dots"):
            while True:
                params = {"share_id": share_id, "pass_code": password, "limit": "100"}
                if next_token:
                    params["page_token"] = next_token
                code, data, _ = await self.request(
                    "GET",
                    "/drive/v1/share",
                    retries=3,
                    params=params,
                )
                if not data or "files" not in data:
                    if next_token:
                        # Trang sau bị lỗi: không trả (và không cache) danh sách thiếu
                        raise ShareError(f"HTTP {code}")
                    status = (data or {}).get("share_status")
                    raise ShareError(
                        status
                        if status and status != "OK"
                        else self._extract_error(data, f"HTTP {code}")
                    )
                all_files.extend(data.get("files", []))
                pass_token = data.get("pass_code_token") or pass_token
                status = data.get("share_status")
                if not all_files and status and status != "OK":
                    raise ShareError(status)
                next_token = data.get("next_page_token")
                if not next_token:
                    break
        if Config.USE_CACHE and all_files:
            CacheManager.set(
                "share_info",
                {"files": all_files, "pass_code_token": pass_token},
                share_id,
                password,
                duration=1800,
            )
        return all_files, pass_token

    async def account_info(self) -> dict:
        """Dung lượng cloud, VIP và lưu lượng tải tháng này. Mục nào không lấy được thì
        là None; dung lượng là (đã dùng, tổng) tính bằng byte."""
        (_, about, _), (_, quantity, _) = await asyncio.gather(
            self.request("GET", "/drive/v1/about", retries=3),
            self.request(
                "GET",
                "/vip/v1/quantity/list",
                retries=3,
                params={"type": "transfer", "limit": "200"},
            ),
        )
        quota = (about or {}).get("quota") or {}
        base = (quantity or {}).get("base") or {}
        down = base.get("download") or {}
        return {
            "storage": (int(quota.get("usage") or 0), int(quota["limit"]))
            if quota.get("limit")
            else None,
            "transfer": (int(down.get("assets") or 0), int(down["total_assets"]))
            if down.get("total_assets")
            else None,
            "vip": base["vip_status"] == "ok" if base.get("vip_status") else None,
            "expire": (base.get("expire_time") or "")[:10],
        }

    async def add_offline_task(self, url: str) -> dict:
        """Nhờ PikPak tải magnet/URL về cloud. Trả về {"id": task, "file_id": file}."""
        code, data, _ = await self.request(
            "POST",
            "/drive/v1/files",
            json_data={
                "kind": "drive#file",
                "upload_type": "UPLOAD_TYPE_URL",
                "url": {"url": url},
                "folder_type": "DOWNLOAD",
            },
        )
        task = (data or {}).get("task") or {}
        file_id = task.get("file_id") or ((data or {}).get("file") or {}).get("id")
        if code != 200 or not (task.get("id") or file_id):
            raise ShareError(self._extract_error(data, f"HTTP {code}"))
        return {"id": task.get("id"), "file_id": file_id}

    async def get_task(self, task_id: str) -> dict:
        code, data, _ = await self.request("GET", f"/drive/v1/tasks/{task_id}")
        if 400 <= code < 500 and code != 429:
            raise ShareError(self._extract_error(data, f"HTTP {code}"))
        return data if code == 200 and isinstance(data, dict) else {}

    async def get_my_file(self, file_id: str) -> dict:
        code, data, _ = await self.request(
            "GET", f"/drive/v1/files/{file_id}", retries=3
        )
        if code != 200 or not isinstance(data, dict):
            raise ShareError(self._extract_error(data, f"HTTP {code}"))
        return data

    async def list_my_files(self, parent_id=None) -> list:
        """Nội dung một thư mục trên cloud của tài khoản (None = thư mục gốc)."""
        files = []
        params = {
            "limit": "100",
            "thumbnail_size": "SIZE_SMALL",
            "filters": json.dumps(
                {"trashed": {"eq": False}, "phase": {"eq": "PHASE_TYPE_COMPLETE"}}
            ),
        }
        if parent_id:
            params["parent_id"] = parent_id
        while True:
            code, data, _ = await self.request(
                "GET", "/drive/v1/files", retries=3, params=params
            )
            if code != 200 or not isinstance(data, dict):
                raise RuntimeError(self._extract_error(data, f"HTTP {code}"))
            files.extend(data.get("files") or [])
            if not data.get("next_page_token"):
                return files
            params["page_token"] = data["next_page_token"]

    async def get_folder_files(self, share_id, parent_id, pass_token):
        if share_id is None:
            return await self.list_my_files(parent_id)
        if Config.USE_CACHE:
            cached = CacheManager.get("folder_files", share_id, parent_id, pass_token)
            if cached:
                return cached
        all_files = []
        next_token = None
        while True:
            params = {
                "share_id": share_id,
                "parent_id": parent_id,
                "pass_code_token": pass_token,
                "limit": "100",
            }
            if next_token:
                params["page_token"] = next_token
            code, data, _ = await self.request(
                "GET",
                "/drive/v1/share/detail",
                retries=3,
                params=params,
            )
            if code != 200 or not isinstance(data, dict):
                # Không trả (và không cache) danh sách thư mục thiếu file
                raise RuntimeError(f"folder listing failed: HTTP {code}")
            all_files.extend(data.get("files", []))
            next_token = data.get("next_page_token")
            if not next_token:
                break
        if Config.USE_CACHE and all_files:
            CacheManager.set(
                "folder_files",
                all_files,
                share_id,
                parent_id,
                pass_token,
                duration=1800,
            )
        return all_files

    async def _share_file_info(self, share_id, file_id, pass_token) -> dict:
        params = {
            "share_id": share_id,
            "file_id": file_id,
            "pass_code_token": pass_token,
        }
        code, data, _ = await self.request(
            "GET",
            "/drive/v1/share/file_info",
            params=params,
        )
        return (data or {}).get("file_info") or {}

    async def get_converted_media(self, share_id, file_id, pass_token):
        """Bản chuyển mã nét nhất mà PikPak cho tài khoản này tải thẳng từ link chia sẻ."""
        info = await self._share_file_info(share_id, file_id, pass_token)
        return max(
            (
                m
                for m in info.get("medias") or []
                if m.get("is_origin") is False and (m.get("link") or {}).get("url")
            ),
            key=lambda m: (m.get("video") or {}).get("height") or 0,
            default=None,
        )

    async def get_download_url(self, share_id, file_id, pass_token, media_id=None):
        info = await self._share_file_info(share_id, file_id, pass_token)
        if media_id:
            for m in info.get("medias") or []:
                if m.get("media_id") == media_id:
                    return (m.get("link") or {}).get("url")
            return None
        if info.get("download_url"):
            return info["download_url"]
        if info.get("web_content_link"):
            return info["web_content_link"]
        return self._origin_media_url(info)

    @staticmethod
    def _origin_media_url(info: dict):
        # Các bản khác là video đã chuyển mã: sai dung lượng, tải về sẽ hỏng file
        for m in info.get("medias") or []:
            url = (m.get("link") or {}).get("url")
            if url and m.get("is_origin", True):
                return url
        return None

    async def get_root_folder_id(self) -> str:
        if self._root_id:
            return self._root_id
        code, data, _ = await self.request("GET", "/drive/v1/about")
        if data:
            root_id = data.get("quota", {}).get("root_id") or data.get(
                "drive", {}
            ).get("root_id")
            if root_id:
                self._root_id = root_id
                return root_id
        # Không tra ra ID nhưng restore vào "root" vẫn chạy: lưu lại để không hỏi lại mỗi file
        if code == 200:
            self._root_id = "root"
        return "root"

    @staticmethod
    def _extract_error(data: dict, fallback: str) -> str:
        if not isinstance(data, dict):
            return fallback
        parts = [
            str(data.get(k))
            for k in ("error", "error_description", "message")
            if data.get(k)
        ]
        return " | ".join(parts) if parts else fallback

    async def start_restore(self, share_id, file_id, pass_token):
        """Yêu cầu lưu file share vào cloud. Trả về (mã chờ, None) hoặc (None, lỗi).

        Mã chờ được ghi sổ ngay, nên thôi chờ lúc nào (nhấn Q, tắt tool) thì lần mở tool
        sau GC vẫn tra ra được file để dọn."""
        root_id = await self.get_root_folder_id()
        payload = {
            "share_id": share_id,
            "pass_code_token": pass_token,
            "file_ids": [file_id],
            "to_parent_id": root_id,
            "params": {"trace_file_ids": file_id},
        }
        code, data, _ = await self.request(
            "POST",
            "/drive/v1/share/restore",
            json_data=payload,
        )
        if code != 200 or not data:
            return None, self._extract_error(data, f"http_{code}")
        task_id = data.get("restore_task_id") or data.get("task_id")
        if not task_id:
            return None, "no_task_id"
        pending = f"{cloud_ledger.PENDING}{task_id}:{file_id}"
        self.restoring.add(pending)
        self.track_temp_file(pending)
        return pending, None

    async def finish_restore(self, pending):
        """Chờ start_restore xong. Trả về (file_id, None) hoặc (None, lỗi)."""
        try:
            for _ in range(60):
                await asyncio.sleep(2)
                file_id, error = await self.resolve_restore(pending)
                if file_id or error not in (None, "task_not_found"):
                    return file_id, error
            return None, "timeout"
        finally:
            self.restoring.discard(pending)

    async def resolve_restore(self, pending):
        """Đổi mã chờ thành file_id trong sổ nếu đã xong. (None, None) là chưa xong."""
        task_id, source_id = pending.removeprefix(cloud_ledger.PENDING).split(":", 1)
        code, tdata, _ = await self.request("GET", f"/drive/v1/tasks/{task_id}")
        if code == 404:
            return None, "task_not_found"
        if code != 200 or not tdata:
            return None, None
        phase = tdata.get("phase", "")
        if phase not in ("PHASE_TYPE_ERROR", "PHASE_TYPE_COMPLETE"):
            return None, None
        new_id = error = None
        if phase == "PHASE_TYPE_ERROR":
            error = self._extract_error(tdata, "task_error")
        else:
            new_id = self._parse_new_file_id(tdata, source_id)
            if new_id:
                self.track_temp_file(new_id)
            else:
                error = "parse_failed"
        cloud_ledger.remove(self.account_key, pending)
        return new_id, error

    def _parse_new_file_id(self, task_data: dict, original_file_id: str):
        def load(value):
            try:
                return json.loads(value) if isinstance(value, str) else value
            except ValueError:
                return None

        params = task_data.get("params") or {}
        trace = load(params.get("trace_file_ids"))
        file_ids = load(params.get("file_ids"))
        created = task_data.get("created_file_ids")
        candidates = [
            trace.get(original_file_id) if isinstance(trace, dict) else None,
            *(file_ids if isinstance(file_ids, list) else []),
            params.get("file_id"),
            *(created if isinstance(created, list) else []),
        ]
        # ID trả về sẽ bị tool xóa sau khi tải: không bao giờ được là file gốc (link có
        # thể do chính người dùng chia sẻ)
        return next((i for i in candidates if i and i != original_file_id), None)

    def _match_file(self, f: dict, filename: str, expected_size) -> bool:
        if f.get("name") != filename or f.get("trashed", False):
            return False
        if expected_size is None:
            return True
        try:
            return int(f.get("size", -1)) == int(expected_size)
        except (TypeError, ValueError):
            return False

    async def wait_for_file(
        self, filename: str, max_retries: int = 20, expected_size=None
    ):
        for attempt in range(max_retries):
            if attempt:
                await asyncio.sleep(2)
            # PikPak không cho lọc theo "name" (trả file_invalid_file_filters),
            # nên lấy các file mới sửa gần nhất rồi so tên tại chỗ
            code2, data2, _ = await self.request(
                "GET",
                "/drive/v1/files",
                params={
                    "thumbnail_size": "SIZE_MEDIUM",
                    "limit": 50,
                    "with_audit": "true",
                    "order_by": "modified_time",
                    "sort": "desc",
                },
            )
            if data2:
                for f in data2.get("files", []):
                    if self._match_file(f, filename, expected_size):
                        return f["id"]
        return None

    async def get_user_file_url(self, file_id: str, attempts: int = 5, delay: float = 1.5):
        for attempt in range(attempts):
            if attempt:
                await asyncio.sleep(delay)
            code, data, _ = await self.request(
                "GET",
                f"/drive/v1/files/{file_id}",
                params={"usage": "FETCH"},
            )
            if data:
                url = (
                    data.get("links", {}).get("application/octet-stream", {}).get("url")
                    or data.get("web_content_link")
                    or data.get("download_url")
                    or self._origin_media_url(data)
                )
                if url:
                    return url
            if code in (401, 403):
                # Token hỏng: thử lại với cùng token chỉ tốn thời gian
                break
        return None

    @property
    def account_key(self) -> str:
        return self.device_id or ""

    def track_temp_file(self, file_id: str):
        # Ghi nhận file do tool tạo ra để GC dọn nếu lần này bị tắt ngang
        cloud_ledger.add(self.account_key, file_id)

    def is_temp_file(self, file_id: str) -> bool:
        return cloud_ledger.contains(self.account_key, file_id)

    async def trash_files(self, file_ids):
        """Chuyển file/thư mục của người dùng vào thùng rác PikPak (khôi phục được)."""
        code, data, _ = await self.request(
            "POST", "/drive/v1/files:batchTrash", json_data={"ids": file_ids}
        )
        if code != 200:
            raise RuntimeError(self._extract_error(data, f"HTTP {code}"))

    async def delete_file(self, file_id: str):
        return await self.delete_files([file_id])

    async def delete_files(self, file_ids) -> bool:
        file_ids = [i for i in file_ids if i]
        if not file_ids:
            return True
        code, _, _ = await self.request(
            "POST",
            "/drive/v1/files:batchDelete",
            json_data={"ids": file_ids},
        )
        if code == 200:
            cloud_ledger.remove(self.account_key, file_ids)
            return True
        return False


class TreeBuilder:
    def __init__(self, api):
        self.api = api

    async def build_tree(self, files, parent, share_id, pass_token):
        """share_id=None: cây thư mục trên cloud của chính tài khoản."""
        folders = []
        file_list = []
        for f in files:
            name = f.get("name", "Unknown")
            file_id = f.get("id")
            kind = f.get("kind", "")
            size = int(f.get("size", 0)) if f.get("size") else 0
            if kind == "drive#folder":
                folder_path = f"{parent}/{name}".strip("/")
                sub_files = await self.api.get_folder_files(
                    share_id, file_id, pass_token
                )
                children = await self.build_tree(
                    sub_files, folder_path, share_id, pass_token
                )
                folders.append(
                    {
                        "type": "folder",
                        "name": name,
                        "path": folder_path,
                        "folders": children["folders"],
                        "files": children["files"],
                    }
                )
            elif kind == "drive#file":
                file_list.append(
                    {
                        "type": "file",
                        "name": name,
                        "id": file_id,
                        "path": f"{parent}/{name}".strip("/"),
                        "size": size,
                        "hash": f.get("hash") or "",
                    }
                )
        return {"folders": folders, "files": file_list}

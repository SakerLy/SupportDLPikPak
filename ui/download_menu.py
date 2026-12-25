import re
import time
import threading
import asyncio
from rich.markup import escape as rich_escape
from rich.live import Live
from rich.text import Text
from rich.panel import Panel
from rich.table import Table
from rich.prompt import Prompt, Confirm
from rich import box
from config.settings import Config, console, Language
from core.download.dashboard import GOOD_STATUSES
from core.download.paths import safe_name, safe_rel_dir
from core.pikpak.account_pool import get_pool, reload_pool
from core.pikpak.api import ShareError
from core.logger import logger
from ui.common import _run, _read_key_nonblocking


def is_offline_url(url: str) -> bool:
    """Magnet hoặc URL không phải của PikPak: nhờ PikPak tải về cloud trước."""
    return bool(re.match(r"magnet:|https?://", url, re.I)) and "mypikpak." not in url.lower()


def parse_ids(raw: str, count: int) -> list:
    """'1-3,5' -> [1, 2, 3, 5]; bỏ qua phần gõ sai và ID ngoài 1..count."""
    ids = set()
    for p in raw.replace(" ", "").split(","):
        a, dash, b = p.partition("-")
        try:
            lo, hi = sorted((int(a), int(b if dash else a)))
        except ValueError:
            continue
        ids.update(range(max(lo, 1), min(hi, count) + 1))
    return sorted(ids)


class DownloadMixin:
    def _collect_files(self, tree):
        res = []
        for item in tree:
            if item["type"] == "file":
                res.append(item)
            else:
                res.extend(self._collect_files(item["folders"] + item["files"]))
        return res

    def download_menu(self):
        Config.load_config()
        self.print_header()
        raw_url = Prompt.ask(
            f"\n  [bold green]🔗 {Language.get('input_link')}[/] [dim]{Language.get('input_link_hint')}[/]",
            default="",
            show_default=False,
        )
        # Chấp nhận cả dấu phẩy, khoảng trắng và xuống dòng làm dấu phân cách; bỏ link trùng
        url_list = list(dict.fromkeys(u for u in re.split(r"[,\s]+", raw_url) if u))
        if not url_list:
            return
        pwd = Prompt.ask(
            f"  [bold white]🔑 {Language.get('input_pwd')}[/]",
            password=True,
            default="",
            show_default=False,
        )
        console.print()
        trees = []
        for url in url_list:
            console.print(
                f"  [bold cyan]{Language.get('dl_analyzing')}[/] {rich_escape(url)}"
            )
            reason = ""
            try:
                if is_offline_url(url):
                    data = self._offline_to_cloud(url)
                else:
                    data = _run(self.downloader.get_tree_and_prepare(url, pwd))
            except ShareError as e:
                logger.warning("Link không đọc được: %s", e)
                key = {"PASS_CODE_EMPTY": "share_need_pwd", "PASS_CODE_ERROR": "share_bad_pwd"}
                reason = Language.get(key.get(str(e), str(e)))
                data = None
            except Exception:
                logger.exception("Phân tích link thất bại: %s", url)
                data = None
            if not data:
                console.print(
                    f"  [bold red]{Language.get('dl_load_fail')}[/] {rich_escape(reason)}"
                )
                continue
            trees.append(data)
        self._choose_and_download(trees)

    def _offline_to_cloud(self, url):
        """Chờ PikPak tải magnet/URL về cloud. Nhấn Q để thôi chờ."""
        stopped = False
        with console.status(Language.get("offline_wait", p=0), spinner="dots") as status:

            def on_progress(percent):
                nonlocal stopped
                status.update(Language.get("offline_wait", p=percent))
                stopped = stopped or _read_key_nonblocking() == "q"
                return not stopped

            data = _run(self.downloader.offline_download(url, on_progress))
        if stopped:
            console.print(f"  [yellow]{Language.get('offline_left')}[/]")
        return data

    def my_cloud_menu(self):
        path = [(None, "")]  # các thư mục đang mở: (id, tên)
        while True:
            self.print_header()
            try:
                entries = _run(self.downloader.list_cloud_folder(path[-1][0]))
            except Exception as e:
                logger.exception("Không đọc được cloud")
                console.print(f"  [bold red]{rich_escape(str(e))}[/]")
                entries = None
            if entries is None:
                time.sleep(2)
                return
            here = "/".join(name for _, name in path) or "/"
            table = Table(title=f"☁️  {rich_escape(here)}", box=None, padding=(0, 1))
            table.add_column("ID", width=5, style="cyan")
            table.add_column("File")
            table.add_column("Size", justify="right", style="green")
            for i, f in enumerate(entries, 1):
                folder = f.get("kind") == "drive#folder"
                table.add_row(
                    str(i),
                    ("📁 " if folder else "") + rich_escape(f.get("name", "")),
                    "" if folder else self.downloader.format_size(int(f.get("size") or 0)),
                )
            console.print(table)
            console.print(f"\n  [dim]{Language.get('cloud_hint')}[/]")
            raw = Prompt.ask(f"  [bold green]{Language.get('cloud_prompt')}[/]", default="0")
            raw = raw.strip().lower()
            if raw == "0":
                path.pop()
                if not path:
                    return
                continue
            picked = [entries[i - 1] for i in parse_ids(raw.lstrip("dx"), len(entries))]
            if not picked:
                continue
            if raw.startswith("x"):
                self._trash_from_cloud(picked)
                continue
            if raw.isdecimal() and picked[0].get("kind") == "drive#folder":
                path.append((picked[0]["id"], picked[0].get("name", "")))
                continue
            try:
                with console.status(Language.get("analyzing"), spinner="dots"):
                    tree = _run(self.downloader.my_files_tree(picked))
            except Exception:
                logger.exception("Không đọc được thư mục trên cloud")
                console.print(f"  [bold red]{Language.get('dl_load_fail')}[/]")
                time.sleep(2)
                continue
            self._choose_and_download([tree])

    def _trash_from_cloud(self, picked):
        console.print()
        for f in picked:
            icon = "📁 " if f.get("kind") == "drive#folder" else ""
            console.print(f"  {icon}{rich_escape(f.get('name', ''))}")
        if not Confirm.ask(
            f"  [bold red]{Language.get('cloud_trash_q', n=len(picked))}[/]", default=False
        ):
            return
        try:
            _run(self.downloader.api.trash_files([f["id"] for f in picked]))
            console.print(f"  [bold green]{Language.get('cloud_trash_ok')}[/]")
        except Exception as e:
            logger.exception("Không chuyển được file vào thùng rác")
            console.print(f"  [bold red]{rich_escape(str(e))}[/]")
        time.sleep(2)

    def _choose_and_download(self, trees):
        all_link_data = [
            {"tree": t, "files": self._collect_files(t["folders"] + t["files"])}
            for t in trees
        ]
        grand_total_files = sum(len(ld["files"]) for ld in all_link_data)
        grand_total_size = sum(f["size"] for ld in all_link_data for f in ld["files"])
        if not grand_total_files:
            console.print(f"\n  [bold red]{Language.get('no_files')}[/]")
            time.sleep(2)
            return
        console.print()
        summary = Table.grid(expand=True)
        summary.add_column()
        summary.add_column(justify="right")
        summary.add_row(
            f"[bold cyan]{Language.get('links_ok')}: {len(all_link_data)}[/]  |  {Language.get('total_files')}: [bold cyan]{grand_total_files}[/]",
            f"{Language.get('total_size')}: [bold cyan]{self.downloader.format_size(grand_total_size)}[/]",
        )
        console.print(
            Panel(
                summary,
                title=Language.get("link_info"),
                border_style="green",
                box=box.ROUNDED,
            )
        )
        console.print(f"  [1] {Language.get('dl_opt_1')}")
        console.print(f"  [2] {Language.get('dl_opt_2')}")
        console.print(f"  [0] {Language.get('dl_opt_0')}")
        mode = Prompt.ask(
            f"\n  {Language.get('prompt_choice')}", choices=["1", "2", "0"]
        )
        if mode == "0":
            return
        master_files = []
        for link_idx, ld in enumerate(all_link_data):
            for f in ld["files"]:
                master_files.append({**f, "_link_idx": link_idx})
        if mode == "2":
            self.clear()
            ftable = Table(title=Language.get("file_list"), box=None, padding=(0, 1))
            ftable.add_column("ID", width=4, style="cyan")
            ftable.add_column("Link", width=5, style="dim")
            ftable.add_column("File")
            ftable.add_column("Size", justify="right", style="green")
            # Hiện toàn bộ danh sách (trước đây chỉ hiện 100 file nhưng vẫn cho chọn ID > 100)
            for i, f in enumerate(master_files, 1):
                ftable.add_row(
                    str(i),
                    f"L{f['_link_idx'] + 1}",
                    rich_escape(f["path"] or f["name"]),
                    self.downloader.format_size(f["size"]),
                )
            console.print(ftable)
            raw = Prompt.ask(f"\n  [bold green]{Language.get('dl_pick')}[/]")
            master_files = [
                master_files[i - 1] for i in parse_ids(raw, len(master_files))
            ]
        if not master_files:
            return
        download_items = []
        seen_files, seen_paths = set(), set()

        def _local_key(f):
            # Đường dẫn sau khi làm sạch tên, không phân biệt hoa thường (giống ổ đĩa Windows)
            return (safe_rel_dir(f["path"]) / safe_name(f["name"])).as_posix().lower()

        for f in master_files:
            tree_data = all_link_data[f["_link_idx"]]["tree"]
            f["_share_id"] = tree_data["share_id"]
            f["_pass_token"] = tree_data["pass_token"]
            if f["_share_id"] is None:
                # File trên cloud riêng chỉ tài khoản chính lấy được link
                f["_account"] = self.downloader.api.account_key
            # Cùng một link dán 2 lần (vd. có/không ?pwd=): bỏ file trùng
            if (f["_share_id"], f["id"]) in seen_files:
                continue
            seen_files.add((f["_share_id"], f["id"]))
            # Hai link có file trùng đường dẫn: tách vào thư mục riêng để không ghi đè nhau
            if _local_key(f) in seen_paths:
                f["path"] = f"{f['_share_id'] or 'cloud'}/{f['path']}"
            if _local_key(f) in seen_paths:
                f["path"] = f"{f['id']}/{f['path']}"
            seen_paths.add(_local_key(f))
            download_items.append(f)
        _run(reload_pool())
        link_count = len({f["_link_idx"] for f in download_items})
        console.print(
            f"\n[bold yellow]{Language.get('dl_starting', n=len(download_items), m=link_count)}[/]"
        )
        cancelled = self.run_download_with_retry(download_items)
        if cancelled:
            console.print(f"\n[bold red]{Language.get('dl_cancelled')}[/]")
            time.sleep(2)

    def run_download_with_retry(self, files) -> bool:
        while True:
            self.clear()
            files.sort(key=lambda x: x["name"])
            total_size_bytes = sum(f["size"] for f in files)
            self.downloader.reset_progress()
            self.downloader.start_monitor(len(files), total_size_bytes)
            cancel_event = threading.Event()
            self.downloader.cancel_event = cancel_event
            user_cancelled = False
            with Live(
                self.downloader.generate_dashboard_table(),
                refresh_per_second=4,
                screen=True,
            ) as live:
                self.downloader.monitor_active = True

                def update_dashboard():
                    nonlocal user_cancelled
                    while self.downloader.monitor_active:
                        key = _read_key_nonblocking()
                        if key == "q" and not cancel_event.is_set():
                            cancel_event.set()
                            user_cancelled = True
                            for pdata in list(self.downloader.progress_data.values()):
                                if pdata.get("status") not in (
                                    *GOOD_STATUSES,
                                    "Error",
                                    "Failed",
                                    "Cancelled",
                                    "Waiting",
                                ):
                                    pdata["status"] = "Cancelling..."
                        live.update(self.downloader.generate_dashboard_table())
                        time.sleep(0.25)

                dash_thread = threading.Thread(target=update_dashboard, daemon=True)
                dash_thread.start()

                async def download_files():
                    pool = get_pool()
                    apis = pool.all_apis() or [self.downloader.api]
                    tasks = []
                    semaphore = asyncio.Semaphore(Config.MAX_WORKERS)
                    for i, f in enumerate(files):
                        self.downloader.progress_data[i + 1] = {
                            "id": i + 1,
                            "name": f["name"],
                            "percent": 0,
                            "speed": 0,
                            "status": "Waiting",
                            "done_bytes": 0,
                            "total_bytes": int(f.get("size", 0)),
                            "eta": 0,
                        }

                    async def sem_download(f, i, api_for_file):
                        async with semaphore:
                            try:
                                return await self.downloader.download_single_file(
                                    f,
                                    f["_share_id"],
                                    f["_pass_token"],
                                    i + 1,
                                    api=api_for_file,
                                )
                            except Exception:
                                # VD: file đích đang mở trong trình phát nên không thay được
                                logger.exception("Lỗi khi tải '%s'", f["name"])
                                self.downloader.progress_data[i + 1]["status"] = "Error"

                    by_account = {a.account_key: a for a in apis}
                    for i, f in enumerate(files):
                        if f.get("_account"):
                            api_for_file = (
                                by_account.get(f["_account"]) or self.downloader.api
                            )
                        else:
                            api_for_file = apis[i % len(apis)]
                        tasks.append(
                            asyncio.create_task(sem_download(f, i, api_for_file))
                        )
                    try:
                        await asyncio.gather(*tasks, return_exceptions=True)
                        if self.downloader.bg_tasks:
                            await asyncio.gather(
                                *list(self.downloader.bg_tasks), return_exceptions=True
                            )
                    finally:
                        await self.downloader.close_session()

                _run(download_files())
                self.downloader.stop_monitor()
                dash_thread.join(timeout=1)
            self.clear()
            if user_cancelled:
                done_count = sum(
                    1
                    for i in range(len(files))
                    if self.downloader.progress_data.get(i + 1, {}).get("status")
                    in GOOD_STATUSES
                )
                console.print(
                    Panel(
                        f"[bold red]{Language.get('dl_cancel_by_user')}[/]\n\n"
                        f"[green]{Language.get('dl_cancel_done')}: {done_count}[/]\n"
                        f"[red]{Language.get('dl_cancel_left')}: {len(files) - done_count}[/]\n\n"
                        f"[dim]{Language.get('dl_cancel_kept')}[/]",
                        title=Language.get("dl_cancel_title"),
                        border_style="red",
                        box=box.ROUNDED,
                    )
                )
                Prompt.ask(f"\n  [dim]{Language.get('press_enter')}[/]", default="", show_default=False)
                return True
            done_count = 0
            failed_files, cloud_full = [], []
            for i, f in enumerate(files):
                status = self.downloader.progress_data.get(i + 1, {}).get(
                    "status", "Unknown"
                )
                if status in GOOD_STATUSES:
                    done_count += 1
                else:
                    failed_files.append(f)
                    if status == "Cloud Full":
                        cloud_full.append(f)
            failed_count = len(failed_files)
            if any(
                p["status"] == "Disk Full" for p in self.downloader.progress_data.values()
            ):
                console.print(f"[bold red]{Language.get('err_disk_full')}[/]")
            if self.downloader.hash_mismatches:
                names = "\n".join(f"  - {n}" for n in self.downloader.hash_mismatches)
                console.print(
                    f"[bold yellow]{Language.get('dl_hash_warn')}[/]\n{rich_escape(names)}"
                )
            console.print(
                Panel(
                    f"[bold green]{Language.get('dl_complete')}[/]\n\n"
                    f"[green]{Language.get('dl_success')}: {done_count}[/]\n"
                    f"[red]{Language.get('dl_failed')}: {failed_count}[/]",
                    title=Language.get("dl_result"),
                    border_style="green",
                    box=box.ROUNDED,
                )
            )
            if cloud_full and Confirm.ask(
                f"[bold yellow]{Language.get('dl_convert_q', n=len(cloud_full))}[/]",
                default=False,
            ):
                with console.status(Language.get("analyzing"), spinner="dots"):
                    pairs = _run(self.downloader.converted_copies(cloud_full))
                missing = [f["name"] for f, copy in pairs if not copy]
                if missing:
                    names = "\n".join(f"  - {n}" for n in missing)
                    console.print(
                        f"[yellow]{Language.get('dl_convert_none')}[/]\n{rich_escape(names)}"
                    )
                copies = [copy for _, copy in pairs if copy]
                if copies:
                    if missing:
                        time.sleep(2)
                    files = copies + [f for f in failed_files if f not in cloud_full]
                    continue
            if failed_count > 0:
                if Confirm.ask(
                    f"[bold yellow]{Language.get('dl_retry_q', n=failed_count)}[/]"
                ):
                    files = failed_files
                    continue
                else:
                    break
            else:
                if self.downloader.hash_mismatches:
                    Prompt.ask(f"\n  [dim]{Language.get('press_enter')}[/]", default="", show_default=False)
                else:
                    self._auto_continue(seconds=3)
                break
        return False

    def _auto_continue(self, seconds: int = 3):
        def line(n):
            return Text.from_markup(
                f"  [bold green]{Language.get('dl_auto_continue', n=n)}[/]"
            )

        # Live ghi đè cùng một dòng; console.print với "\r" bị rich in thành nhiều dòng
        with Live(line(seconds), console=console, auto_refresh=False) as live:
            for remaining in range(seconds, 0, -1):
                live.update(line(remaining), refresh=True)
                start = time.time()
                while time.time() - start < 1:
                    if _read_key_nonblocking() in ("\r", "\n", " "):
                        return
                    time.sleep(0.05)

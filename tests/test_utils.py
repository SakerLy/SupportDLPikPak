import pytest

from config.settings import Config
from core.pikpak import cloud_ledger
from core.download.downloader import Downloader
from core.download.paths import safe_name, safe_rel_dir
from core.net.proxy import parse_proxy_string
from core.updater import UpdateManager


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("phim: tập 1?.mp4", "phim_ tập 1_.mp4"),
        ("..", "_"),
        ("", "_"),
        ("CON.txt", "_CON.txt"),
        ("name. ", "name"),
    ],
)
def test_safe_name(raw, expected):
    assert safe_name(raw) == expected


def test_safe_name_limits_bytes_and_keeps_ext():
    out = safe_name("á" * 300 + ".mkv")
    assert len(out.encode("utf-8")) <= 200
    assert out.endswith(".mkv")


def test_safe_rel_dir_drops_filename_and_traversal():
    p = safe_rel_dir("../A/B:C/file.mp4")
    assert p.parts == ("_", "A", "B_C")


def test_gaps_and_merge():
    assert Downloader._merge_ranges([[10, 19], [0, 9], [30, 39]]) == [[0, 19], [30, 39]]
    assert Downloader._get_gaps(50, [[0, 9], [20, 29]]) == [[10, 19], [30, 49]]
    assert Downloader._get_gaps(10, []) == [[0, 9]]
    assert Downloader._get_gaps(10, [[0, 9]]) == []


@pytest.mark.parametrize(
    "text, expected",
    [
        ("socks5://u:p%40ss@1.2.3.4:1080", ("socks5", "1.2.3.4", "1080", "u", "p@ss")),
        ("socks5h://h:1", ("socks5", "h", "1", "", "")),
        ("u:p@ss@host:8080", (None, "host", "8080", "u", "p@ss")),
        ("host:3128", (None, "host", "3128", "", "")),
        ("host:3128:u:p", (None, "host", "3128", "u", "p")),
    ],
)
def test_parse_proxy_string(text, expected):
    d = parse_proxy_string(text)
    assert (d["type"], d["host"], d["port"], d["username"], d["password"]) == expected


@pytest.mark.parametrize("text", ["", "ftp://h:1", "host", "host:99999", "a:b:c"])
def test_parse_proxy_string_rejects(text):
    with pytest.raises(ValueError):
        parse_proxy_string(text)


@pytest.mark.parametrize(
    "remote, local, newer",
    [
        ("0.0.10", "0.0.9", True),
        ("0.1", "0.0.9", True),
        ("0.0.9", "0.0.9", False),
        ("0.0.8", "0.0.9", False),
        ("1.0.0-beta", "0.0.9", False),
    ],
)
def test_is_newer_version(remote, local, newer):
    assert UpdateManager.is_newer_version(remote, local) is newer


def test_config_int_clamps():
    assert Config._int("abc", 3, lo=1, hi=32) == 3
    assert Config._int(0, 3, lo=1, hi=32) == 1
    assert Config._int("100", 3, lo=1, hi=32) == 32


def test_cloud_ledger_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setattr(cloud_ledger, "LEDGER_FILE", tmp_path / "cloud_temp.json")
    cloud_ledger.add("dev1", "f1")
    cloud_ledger.add("dev1", "f1")
    cloud_ledger.add("dev1", "f2")
    assert cloud_ledger.get("dev1") == ["f1", "f2"]
    cloud_ledger.remove("dev1", "f1")
    assert cloud_ledger.contains("dev1", "f2")
    assert not cloud_ledger.contains("dev1", "f1")
    cloud_ledger.remove("dev1", ["f2"])
    assert cloud_ledger.get("dev1") == []


def test_concurrent_ensure_token_refreshes_once():
    import asyncio
    from core.pikpak.api import PikPakAPI

    api = PikPakAPI(refresh_token="rt", device_id="d")
    calls = []

    async def fake_refresh():
        calls.append(1)
        await asyncio.sleep(0.01)
        api.access_token, api._token_time = "at", __import__("time").time()
        return True

    api.refresh_token = fake_refresh

    async def main():
        return await asyncio.gather(*(api.ensure_token() for _ in range(5)))

    assert asyncio.run(main()) == [True] * 5
    assert len(calls) == 1


def test_failed_listing_page_raises_and_is_not_cached(monkeypatch):
    import asyncio
    from core.cache import CacheManager
    from core.net.http_client import HttpClient
    from core.pikpak.api import PikPakAPI

    pages = iter([(200, {"files": [{"id": "1"}], "next_page_token": "p2"}, ""), (0, None, "timeout")])

    async def fake_request(*a, **k):
        return next(pages)

    monkeypatch.setattr(HttpClient, "request", staticmethod(fake_request))
    monkeypatch.setattr(Config, "USE_CACHE", True)
    stored = []
    monkeypatch.setattr(CacheManager, "get", classmethod(lambda cls, *a: None))
    monkeypatch.setattr(CacheManager, "set", classmethod(lambda cls, *a, **k: stored.append(a)))
    with pytest.raises(RuntimeError):
        asyncio.run(PikPakAPI(refresh_token="rt").get_folder_files("s", "parent", "t"))
    assert stored == []


@pytest.mark.parametrize("first_probe", ["user_file", None])
def test_restore_error_never_claims_users_own_cloud_file(first_probe):
    import asyncio

    class FakeAPI:
        tracked, deleted = [], []

        async def ensure_token(self):
            return True

        async def wait_for_file(self, name, max_retries=1, expected_size=None):
            # Lần dò đầu có thể timeout (None) dù file của người dùng đang nằm đó
            return first_probe if max_retries == 1 else "user_file"

        def is_temp_file(self, fid):
            return False

        async def start_restore(self, *a):
            return None, "some_error"

        def track_temp_file(self, fid):
            self.tracked.append(fid)

        async def delete_file(self, fid):
            self.deleted.append(fid)

    api = FakeAPI()
    fid, used, owned = asyncio.run(
        Downloader()._restore_with_failover([api], "a.mp4", 10, "s", "src", "t")
    )
    # Dùng được file đó để tải, nhưng không được ghi sổ (sẽ bị xóa) hay xóa nó
    assert (fid, used, owned) == ("user_file", api, False)
    assert api.tracked == [] and api.deleted == []


def fake_http(monkeypatch, handler):
    from core.net.http_client import HttpClient

    calls = []

    async def request(method, url, retries=1, **kw):
        calls.append((method, url, kw))
        return handler(method, url, kw)

    monkeypatch.setattr(HttpClient, "request", staticmethod(request))
    return calls


def make_api():
    from core.pikpak.api import PikPakAPI

    api = PikPakAPI(refresh_token="rt", device_id="dev")
    api.access_token, api._token_time = "old", __import__("time").time()
    api.headers = {"Authorization": "Bearer old"}
    return api


def test_expired_token_is_refreshed_once_and_request_retried(monkeypatch):
    import asyncio

    def handler(method, url, kw):
        if url.endswith("/auth/token"):
            return 200, {"access_token": "new", "refresh_token": "rt"}, ""
        ok = kw["headers"]["Authorization"] == "Bearer new"
        return (200, {}, "") if ok else (401, {"error_code": 16}, "")

    calls = fake_http(monkeypatch, handler)
    api = make_api()

    async def main():
        return await asyncio.gather(*(api.delete_files([str(i)]) for i in range(4)))

    assert asyncio.run(main()) == [True] * 4
    assert sum(u.endswith("/auth/token") for _, u, _ in calls) == 1


def test_gc_keeps_ledger_entries_it_could_not_delete(tmp_path, monkeypatch):
    import asyncio
    from core.pikpak.garbage_collector import CloudGarbageCollector

    monkeypatch.setattr(cloud_ledger, "LEDGER_FILE", tmp_path / "cloud_temp.json")
    for i in ("ok", "gone", "locked"):
        cloud_ledger.add("dev", i)

    def handler(method, url, kw):
        ids = kw["json_data"]["ids"]
        code = {"ok": 200, "gone": 404, "locked": 500}[ids[0]] if len(ids) == 1 else 400
        return code, None, ""

    fake_http(monkeypatch, handler)
    assert asyncio.run(CloudGarbageCollector(quiet=True).clean_account(make_api(), "A")) == 1
    assert cloud_ledger.get("dev") == ["locked"]


def test_bg_delete_retries_when_delete_fails(monkeypatch):
    import asyncio

    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda *_: real_sleep(0))
    results = [False, True]

    class API:
        async def delete_file(self, fid):
            return results.pop(0)

    asyncio.run(Downloader()._bg_delete(API(), "x"))
    assert results == []


def test_parse_ids_ignores_junk_and_huge_ranges():
    from ui.download_menu import parse_ids

    assert parse_ids("1-3, 5,x,-,99", 6) == [1, 2, 3, 5]
    assert parse_ids("4-2", 6) == [2, 3, 4]
    assert parse_ids("1-999999999999", 3) == [1, 2, 3]


@pytest.mark.parametrize(
    "url, offline",
    [
        ("magnet:?xt=urn:btih:abc", True),
        ("https://example.com/a.zip", True),
        ("https://mypikpak.com/s/abc", False),
        ("abc", False),
    ],
)
def test_is_offline_url(url, offline):
    from ui.download_menu import is_offline_url

    assert is_offline_url(url) is offline


def test_natural_sort_accepts_superscript_digits():
    dl = Downloader()
    names = sorted(("a10", "a2²", "a2"), key=lambda n: dl._natural_key({"name": n}))
    assert names == ["a2", "a2²", "a10"]


def test_share_errors_and_password_in_link(monkeypatch):
    import asyncio
    from core.pikpak.api import ShareError

    monkeypatch.setattr(Config, "USE_CACHE", False)

    def handler(method, url, kw):
        if kw["params"]["pass_code"] != "a b":
            return 200, {"share_status": "PASS_CODE_ERROR", "files": []}, ""
        f = {"id": "1", "name": "a", "kind": "drive#file", "size": "3", "hash": "AB"}
        return 200, {"share_status": "OK", "files": [f], "pass_code_token": "t"}, ""

    fake_http(monkeypatch, handler)
    dl = Downloader()
    dl.api = make_api()
    dl.tree_builder.api = dl.api
    tree = asyncio.run(dl.get_tree_and_prepare("https://mypikpak.com/s/X?pwd=a%20b", "sai"))
    assert tree["files"][0]["hash"] == "AB"
    with pytest.raises(ShareError, match="PASS_CODE_ERROR"):
        asyncio.run(dl.get_tree_and_prepare("https://mypikpak.com/s/X", "sai"))


def test_offline_download_waits_for_task_then_lists_folder(monkeypatch):
    import asyncio

    phases = iter(["PHASE_TYPE_RUNNING", "PHASE_TYPE_COMPLETE"])

    def handler(method, url, kw):
        if method == "POST":
            assert kw["json_data"]["url"] == {"url": "magnet:x"}
            return 200, {"task": {"id": "T", "file_id": "F"}}, ""
        if url.endswith("/tasks/T"):
            return 200, {"phase": next(phases), "progress": 40, "file_id": "F"}, ""
        if url.endswith("/files/F"):
            return 200, {"id": "F", "name": "Phim", "kind": "drive#folder"}, ""
        assert kw["params"]["parent_id"] == "F"
        return 200, {"files": [{"id": "1", "name": "a.mkv", "kind": "drive#file", "size": "5"}]}, ""

    fake_http(monkeypatch, handler)
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda *_: real_sleep(0))
    dl = Downloader()
    dl.api = make_api()
    dl.tree_builder.api = dl.api
    seen = []
    tree = asyncio.run(dl.offline_download("magnet:x", lambda p: seen.append(p) or True))
    assert tree["share_id"] is None
    assert tree["folders"][0]["files"][0]["path"] == "Phim/a.mkv"
    assert set(seen) == {40}


def test_account_info(monkeypatch):
    import asyncio

    def handler(method, url, kw):
        if url.endswith("/about"):
            return 200, {"quota": {"limit": "100", "usage": "40"}}, ""
        return 200, {
            "base": {
                "vip_status": "ok",
                "expire_time": "2027-04-17T02:40:40+08:00",
                "download": {"total_assets": 50, "assets": 5},
            }
        }, ""

    fake_http(monkeypatch, handler)
    assert asyncio.run(make_api().account_info()) == {
        "storage": (40, 100), "transfer": (5, 50), "vip": True, "expire": "2027-04-17",
    }
    fake_http(monkeypatch, lambda *a: (0, None, ""))
    assert asyncio.run(make_api().account_info())["storage"] is None


def test_cancelled_waiter_does_not_lose_rotated_token():
    import asyncio
    from core.pikpak.api import PikPakAPI
    from ui.common import _run

    api = PikPakAPI(refresh_token="rt", device_id="d")
    saved = []

    async def slow_refresh():
        await asyncio.sleep(0.05)
        saved.append("new token")
        return True

    api.refresh_token = slow_refresh

    async def main():
        waiter = asyncio.create_task(api.ensure_token())
        await asyncio.sleep(0.01)
        waiter.cancel()

    _run(main())
    assert saved == ["new token"]


@pytest.mark.skipif(__import__("os").name != "nt", reason="chỉ Windows")
def test_long_path_prefixes():
    from core.download.paths import long_path

    assert str(long_path(r"C:\a\b")) == r"\\?\C:\a\b"
    assert str(long_path(r"\\srv\share\a")) == r"\\?\UNC\srv\share\a"
    assert str(long_path(r"\\?\C:\a")) == r"\\?\C:\a"


def restore_server(state):
    def handler(method, url, kw):
        if url.endswith("/about"):
            return 200, {}, ""
        if url.endswith("/share/restore"):
            return 200, {"restore_task_id": "T"}, ""
        if url.endswith("/tasks/T"):
            return state["task"]
        if url.endswith("files:batchDelete"):
            state.setdefault("deleted", []).extend(kw["json_data"]["ids"])
            return 200, {}, ""
        return 200, {"files": []}, ""

    return handler


COMPLETE = (200, {"phase": "PHASE_TYPE_COMPLETE", "params": {"trace_file_ids": '{"src": "new"}'}}, "")


def test_cancel_during_restore_is_fast_and_file_is_cleaned_next_start(tmp_path, monkeypatch):
    import asyncio
    import time
    from core.pikpak.garbage_collector import CloudGarbageCollector

    monkeypatch.setattr(cloud_ledger, "LEDGER_FILE", tmp_path / "cloud_temp.json")
    state = {"task": (200, {"phase": "PHASE_TYPE_RUNNING"}, "")}
    fake_http(monkeypatch, restore_server(state))
    api, dl = make_api(), Downloader()

    async def cancelled_restore():
        asyncio.get_running_loop().call_later(0.2, dl.cancel_event.set)
        return await dl._restore_with_failover([api], "a.mp4", 1, "s", "src", "t")

    t0 = time.time()
    assert asyncio.run(cancelled_restore()) == (None, None, False)
    assert time.time() - t0 < 2
    assert cloud_ledger.get("dev") == ["task:T:src"]

    gc = CloudGarbageCollector(quiet=True)
    # PikPak chưa lưu xong: giữ trong sổ, không gửi mã chờ đi xóa
    assert asyncio.run(gc.clean_account(make_api(), "A")) == 0
    assert cloud_ledger.get("dev") == ["task:T:src"]
    state["task"] = COMPLETE
    assert asyncio.run(gc.clean_account(make_api(), "A")) == 1
    assert state["deleted"] == ["new"] and cloud_ledger.get("dev") == []


def test_gc_leaves_running_restore_alone_and_drops_unknown_task(tmp_path, monkeypatch):
    import asyncio
    from core.pikpak.garbage_collector import CloudGarbageCollector

    monkeypatch.setattr(cloud_ledger, "LEDGER_FILE", tmp_path / "cloud_temp.json")
    state = {"task": COMPLETE}
    fake_http(monkeypatch, restore_server(state))
    api = make_api()
    pending, _ = asyncio.run(api.start_restore("s", "src", "t"))
    gc = CloudGarbageCollector(quiet=True)
    assert asyncio.run(gc.clean_account(api, "A")) == 0
    assert cloud_ledger.get("dev") == [pending]

    state["task"] = (404, {"error": "task_not_found"}, "")
    asyncio.run(gc.clean_account(make_api(), "A"))
    assert cloud_ledger.get("dev") == [] and "deleted" not in state


@pytest.mark.parametrize("granted", [True, False])
def test_captcha_is_renewed_once(monkeypatch, granted):
    import asyncio

    def handler(method, url, kw):
        if url.endswith("/captcha/init"):
            body = kw["json_data"]
            assert body["action"] == "GET:/drive/v1/about"
            assert body["meta"]["user_id"] == "U" and "username" not in body["meta"]
            return 200, ({"captcha_token": "C"} if granted else {"url": "https://verify"}), ""
        if kw["headers"].get("X-Captcha-Token") == "C":
            return 200, {"ok": 1}, ""
        return 400, {"error": "captcha_invalid", "error_code": 9}, ""

    calls = fake_http(monkeypatch, handler)
    api = make_api()
    api.user_id = "U"
    code, _, _ = asyncio.run(api.request("GET", "/drive/v1/about"))
    assert (code, len(calls)) == ((200, 3) if granted else (400, 2))


@pytest.mark.parametrize("locked", [True, False])
def test_update_is_all_or_nothing(tmp_path, monkeypatch, locked):
    import os

    new, app = tmp_path / "new", tmp_path / "app"
    for root, text in ((new, "new"), (app, "old")):
        (root / "core").mkdir(parents=True)
        for name in ("a.py", "core/b.py", "config.json"):
            (root / name).write_text(text)
    (new / "core" / "added.py").write_text("new")
    real_replace = os.replace

    def replace(src, dst):
        if locked and str(src) == str(new / "core" / "b.py"):
            raise PermissionError("locked")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", replace)
    if locked:
        with pytest.raises(PermissionError):
            UpdateManager.apply_files(new, app)
    else:
        UpdateManager.apply_files(new, app)
    want = "old" if locked else "new"
    assert (app / "a.py").read_text() == want
    assert (app / "core" / "b.py").read_text() == want
    assert (app / "core" / "added.py").exists() is not locked
    assert (app / "config.json").read_text() == "old"
    assert not list(app.glob("update_backup_*"))


def test_failed_rollback_keeps_the_backup(tmp_path, monkeypatch):
    import os

    new, app = tmp_path / "new", tmp_path / "app"
    for root, text in ((new, "new"), (app, "old")):
        root.mkdir()
        (root / "a.py").write_text(text)
    real_replace = os.replace

    def replace(src, dst):
        if str(dst) == str(app / "a.py"):
            raise PermissionError("locked")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", replace)
    with pytest.raises(PermissionError):
        UpdateManager.apply_files(new, app)
    assert [p.read_text() for p in app.glob("update_backup_*/a.py")] == ["old"]


def test_client_profile_signature_is_stable():
    from core.pikpak.api import PikPakLogin

    # Giá trị do chính công thức này tạo ra lúc PikPak chấp nhận bộ 1.53.2 (25/12/2026)
    assert PikPakLogin("", "", "d" * 32)._captcha_sign("1700000000000") == "1.e6c1b23bdec0cfba07495eaab61f8d8c"


def test_gc_never_deletes_file_whose_restore_just_finished(tmp_path, monkeypatch):
    import asyncio
    from core.pikpak.garbage_collector import CloudGarbageCollector

    monkeypatch.setattr(cloud_ledger, "LEDGER_FILE", tmp_path / "cloud_temp.json")
    state = {"task": COMPLETE}
    fake_http(monkeypatch, restore_server(state))
    api, dl = make_api(), Downloader()
    gc = CloudGarbageCollector(quiet=True)
    # Lần tắt ngang trước để lại một file đang lưu: GC phải chờ mạng để tra nó, và file
    # khác lưu xong đúng trong lúc đó
    cloud_ledger.add("dev", "task:OLD:x")

    async def resolve(pending):
        if pending == "task:OLD:x":
            assert await dl._restore(api, "s", "src", "t") == ("new", None)
            return None, None
        return await type(api).resolve_restore(api, pending)

    async def no_sleep(_):
        pass

    api.resolve_restore = resolve
    monkeypatch.setattr("core.pikpak.api.asyncio.sleep", no_sleep)
    asyncio.run(gc.clean_account(api, "A", exclude_ids=dl.active_cloud_ids))
    assert "deleted" not in state
    assert "new" in cloud_ledger.get("dev")


def test_source_file_is_never_taken_for_the_copy():
    parse = make_api()._parse_new_file_id
    assert parse({"params": {"file_ids": '["src"]'}, "created_file_ids": ["new"]}, "src") == "new"
    assert parse({"params": {"trace_file_ids": '{"src": "src"}', "file_id": "src"}}, "src") is None


def test_captcha_is_requested_again_after_token_refresh(monkeypatch):
    import asyncio

    state = {"token": "old"}

    def handler(method, url, kw):
        if url.endswith("/captcha/init"):
            return 200, {"captcha_token": "C"}, ""
        if url.endswith("/auth/token"):
            state["token"] = "fresh"
            return 200, {"access_token": "fresh"}, ""
        if "X-Captcha-Token" not in kw["headers"]:
            return 400, {"error": "captcha_invalid"}, ""
        return (200, {"ok": 1}, "") if state["token"] == "fresh" else (401, {}, "")

    fake_http(monkeypatch, handler)
    assert asyncio.run(make_api().request("GET", "/drive/v1/about"))[0] == 200


def test_update_refuses_to_replace_a_user_folder(tmp_path):
    new, app = tmp_path / "new", tmp_path / "app"
    new.mkdir()
    (new / "docs").write_text("new")
    (app / "docs").mkdir(parents=True)
    (app / "docs" / "mine.txt").write_text("mine")
    with pytest.raises(OSError):
        UpdateManager.apply_files(new, app)
    assert (app / "docs" / "mine.txt").read_text() == "mine"


@pytest.mark.parametrize("confirmed", [True, False])
def test_my_cloud_trashes_only_picked_items_after_confirm(monkeypatch, confirmed):
    import ui.download_menu as dm

    sent = []

    def handler(method, url, kw):
        if url.endswith("files:batchTrash"):
            sent.append(kw["json_data"]["ids"])
            return 200, {}, ""
        assert method == "GET", url  # không được gọi xóa vĩnh viễn
        return 200, {"files": [{"id": f"id{i}", "name": f"{i}[/x].txt", "size": "1"} for i in (1, 2, 3)]}, ""

    fake_http(monkeypatch, handler)
    menu = dm.DownloadMixin()
    menu.print_header = lambda: None
    menu.downloader = Downloader()
    menu.downloader.api = make_api()
    answers = iter(["x1,3", "0"])
    monkeypatch.setattr(dm.Prompt, "ask", lambda *a, **k: next(answers))
    monkeypatch.setattr(dm.Confirm, "ask", lambda *a, **k: confirmed)
    monkeypatch.setattr(dm.time, "sleep", lambda _: None)
    menu.my_cloud_menu()
    assert sent == ([["id1", "id3"]] if confirmed else [])

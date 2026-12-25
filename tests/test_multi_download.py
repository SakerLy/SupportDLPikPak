import asyncio
import json
import os
import re

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from core.download.downloader import Downloader
from core.download.segmented import RangeNotSupported

DATA = os.urandom(5 * 1024 * 1024 + 123)


@pytest.fixture(autouse=True)
def fast_sleep(monkeypatch):
    real_sleep = asyncio.sleep

    async def _sleep(delay, *args, **kwargs):
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", _sleep)


def make_app(mode, stats):
    seen = set()

    async def handler(request):
        stats["requests"] += 1
        stats["peers"].add(request.transport.get_extra_info("peername"))
        if mode == "503":
            return web.Response(status=503)
        m = re.match(r"bytes=(\d+)-(\d*)", request.headers.get("Range", ""))
        if mode == "ignore_range" or not m:
            return web.Response(body=DATA, status=200)
        start, end = int(m.group(1)), int(m.group(2) or len(DATA) - 1)
        body = DATA[start : end + 1]
        if mode == "hang" and start >= 4 * 1024 * 1024:
            await asyncio.Event().wait()
        if mode == "dead_tail" and start >= 4 * 1024 * 1024:
            return web.Response(status=503)
        if mode == "wrong_offset" and start > 0 and (start, end) not in seen:
            seen.add((start, end))
            return web.Response(
                body=DATA[: len(body)],
                status=206,
                headers={"Content-Range": f"bytes 0-{len(body) - 1}/{len(DATA)}"},
            )
        if mode == "short_once" and (start, end) not in seen:
            # Phản hồi "hợp lệ" nhưng thiếu nửa sau, kết thúc sạch (không lỗi kết nối)
            seen.add((start, end))
            body = body[: len(body) // 2]
        return web.Response(
            body=body,
            status=206,
            headers={"Content-Range": f"bytes {start}-{start + len(body) - 1}/{len(DATA)}"},
        )

    app = web.Application()
    app.router.add_get("/f", handler)
    return app


async def run_download(mode, path, num_conn=3, stats=None, times=1):
    stats = stats if stats is not None else {"requests": 0, "peers": set()}
    async with TestServer(make_app(mode, stats)) as server:
        url = str(server.make_url("/f"))
        dl = Downloader()
        dl.progress_data[1] = {"status": ""}

        async def fresh():
            return [url]

        try:
            ok = True
            for i in range(times):
                target = path.with_name(f"{path.name}.{i}") if times > 1 else path
                ok = await dl._multi_conn_download(
                    [url], {}, target, len(DATA), 1, num_conn, fresh
                ) and ok
            return ok
        finally:
            await dl.close_session()


def test_normal_download(tmp_path):
    p = tmp_path / "f.tmp"
    assert asyncio.run(run_download("ok", p))
    assert p.read_bytes() == DATA


def test_short_response_is_retried_not_marked_done(tmp_path):
    p = tmp_path / "f.tmp"
    assert asyncio.run(run_download("short_once", p))
    assert p.read_bytes() == DATA


def test_server_ignoring_range_gives_up_fast_without_corruption(tmp_path):
    p = tmp_path / "f.tmp"
    stats = {"requests": 0, "peers": set()}
    with pytest.raises(RangeNotSupported):
        asyncio.run(run_download("ignore_range", p, stats=stats))
    # Bỏ cuộc ngay để nhánh gọi chuyển sang tải 1 luồng, không thử lại hàng chục lần
    assert stats["requests"] <= 6
    ckpt = json.loads((tmp_path / "f.tmp.ckpt").read_text())
    for s, e in ckpt["completed_ranges"]:
        assert p.read_bytes()[s : e + 1] == DATA[s : e + 1]


def test_consecutive_files_reuse_connections(tmp_path):
    stats = {"requests": 0, "peers": set()}
    assert asyncio.run(run_download("ok", tmp_path / "f.tmp", num_conn=2, stats=stats, times=3))
    for i in range(3):
        assert (tmp_path / f"f.tmp.{i}").read_bytes() == DATA
    assert stats["requests"] >= 6
    assert len(stats["peers"]) <= 2


def test_checkpoint_exists_when_download_fails(tmp_path):
    p = tmp_path / "f.tmp"
    assert not asyncio.run(run_download("503", p, num_conn=2))
    assert p.stat().st_size == len(DATA)
    ckpt = json.loads((tmp_path / "f.tmp.ckpt").read_text())
    assert ckpt == {"total": len(DATA), "key": "", "completed_ranges": []}


class FakeAPI:
    def __init__(self, url):
        self.url = url

    async def ensure_token(self):
        return True

    async def get_download_url(self, share_id, file_id, pass_token, media_id=None):
        return self.url


async def run_single_file(mode, stats, dl=None, **file_extra):
    async with TestServer(make_app(mode, stats)) as server:
        dl = dl or Downloader()
        file_data = {
            "name": "a.bin", "size": len(DATA), "id": "x", "path": "dir/a.bin", **file_extra
        }
        try:
            return await dl.download_single_file(
                file_data, "s", "p", 1, api=FakeAPI(str(server.make_url("/f")))
            )
        finally:
            await dl.close_session()


@pytest.mark.parametrize("mode", ["ok", "ignore_range"])
def test_direct_download_without_head_probe(tmp_path, monkeypatch, mode):
    from config.settings import Config

    monkeypatch.setattr(Config, "DOWNLOAD_PATH_STR", str(tmp_path))
    stats = {"requests": 0, "peers": set()}
    assert asyncio.run(run_single_file(mode, stats))
    assert (tmp_path / "dir" / "a.bin").read_bytes() == DATA
    assert not list((tmp_path / "dir").glob(".*"))


@pytest.fixture
def download_dir(tmp_path, monkeypatch):
    from config.settings import Config

    monkeypatch.setattr(Config, "DOWNLOAD_PATH_STR", str(tmp_path))
    return tmp_path


def new_stats():
    return {"requests": 0, "peers": set()}


def test_wrong_content_range_is_retried(tmp_path):
    p = tmp_path / "f.tmp"
    assert asyncio.run(run_download("wrong_offset", p))
    assert p.read_bytes() == DATA


def test_network_failure_keeps_progress_and_resumes(download_dir):
    assert not asyncio.run(run_single_file("dead_tail", new_stats()))
    ckpt = json.loads((download_dir / "dir" / ".a.bin.tmp.ckpt").read_text())
    assert ckpt["completed_ranges"] == [[0, 4 * 1024 * 1024 - 1]]

    stats = new_stats()
    assert asyncio.run(run_single_file("ok", stats))
    assert (download_dir / "dir" / "a.bin").read_bytes() == DATA
    assert stats["requests"] == 1  # chỉ tải phần đuôi còn thiếu


def test_checkpoint_of_another_file_is_not_reused(download_dir):
    assert not asyncio.run(run_single_file("dead_tail", new_stats()))
    tmp = download_dir / "dir" / ".a.bin.tmp"
    with open(tmp, "r+b") as f:
        f.write(b"x" * 1000)  # dữ liệu của file "x"
    assert asyncio.run(run_single_file("ok", new_stats(), id="other"))
    assert (download_dir / "dir" / "a.bin").read_bytes() == DATA


@pytest.mark.parametrize("good", [True, False])
def test_gcid_mismatch_is_reported(download_dir, good):
    import hashlib

    blocks = [DATA[i : i + 262144] for i in range(0, len(DATA), 262144)]
    expected = hashlib.sha1(b"".join(hashlib.sha1(b).digest() for b in blocks)).hexdigest()
    dl = Downloader()
    assert asyncio.run(
        run_single_file("ok", new_stats(), dl=dl, hash=expected if good else "0" * 40)
    )
    assert dl.hash_mismatches == ([] if good else ["a.bin"])


def test_long_path(download_dir):
    deep = "/".join(["thư mục dài " + "a" * 100] * 3)
    assert asyncio.run(run_single_file("ok", new_stats(), path=f"{deep}/a.bin"))


def test_cancel_stops_hanging_connections(tmp_path):
    import time

    async def main():
        async with TestServer(make_app("hang", new_stats())) as server:
            url = str(server.make_url("/f"))
            dl = Downloader()
            dl.progress_data[1] = {"status": ""}

            async def fresh():
                return [url]

            asyncio.get_running_loop().call_later(0.5, dl.cancel_event.set)
            try:
                return await dl._multi_conn_download(
                    [url], {}, tmp_path / "f.tmp", len(DATA), 1, 3, fresh
                )
            finally:
                await dl.close_session()

    t0 = time.time()
    assert not asyncio.run(main())
    assert time.time() - t0 < 5


def test_own_cloud_file_is_downloaded_without_restore_or_delete(download_dir):
    class OwnAPI(FakeAPI):
        async def get_user_file_url(self, file_id, attempts=1):
            assert file_id == "mine"
            return self.url

        async def start_restore(self, *a):
            raise AssertionError("không được restore file của chính mình")

        async def delete_file(self, fid):
            raise AssertionError("không được xóa file của người dùng")

    async def main():
        async with TestServer(make_app("ok", new_stats())) as server:
            dl = Downloader()
            f = {"name": "a.mp4", "size": len(DATA), "id": "mine", "path": "a.mp4"}
            try:
                ok = await dl.download_single_file(
                    f, None, "", 1, api=OwnAPI(str(server.make_url("/f")))
                )
                assert not dl.bg_tasks
                return ok
            finally:
                await dl.close_session()

    assert asyncio.run(main())
    assert (download_dir / "a.mp4").read_bytes() == DATA


def test_interrupted_overwrite_does_not_leave_a_stale_checkpoint(download_dir):
    # A tải dở, rồi B (cùng tên, cùng dung lượng) bị tắt ngang: checkpoint phải thuộc về B
    assert not asyncio.run(run_single_file("dead_tail", new_stats()))
    ckpt = download_dir / "dir" / ".a.bin.tmp.ckpt"
    assert json.loads(ckpt.read_text())["key"] == "x"
    assert not asyncio.run(run_single_file("503", new_stats(), id="other"))
    assert json.loads(ckpt.read_text()) == {
        "total": len(DATA), "key": "other", "completed_ranges": []
    }


def test_leftover_temp_of_small_file_is_not_appended(download_dir):
    small = DATA[:1000]
    (download_dir / "dir").mkdir()
    (download_dir / "dir" / ".a.bin.tmp").write_bytes(b"A" * 400)

    async def main():
        async def handler(request):
            return web.FileResponse(src)

        app = web.Application()
        app.router.add_get("/f", handler)
        async with TestServer(app) as server:
            dl = Downloader()
            f = {"name": "a.bin", "size": 1000, "id": "x", "path": "dir/a.bin"}
            try:
                return await dl.download_single_file(
                    f, "s", "p", 1, api=FakeAPI(str(server.make_url("/f")))
                )
            finally:
                await dl.close_session()

    src = download_dir / "src"
    src.write_bytes(small)
    assert asyncio.run(main())
    assert (download_dir / "dir" / "a.bin").read_bytes() == small


def test_cancel_during_verify_keeps_existing_file(download_dir, monkeypatch):
    from core.download import downloader as mod

    dl = Downloader()

    def slow_gcid(path):
        dl.cancel_event.set()
        return "0" * 40

    monkeypatch.setattr(mod, "gcid", slow_gcid)
    (download_dir / "dir").mkdir()
    (download_dir / "dir" / "a.bin").write_bytes(b"old")
    assert not asyncio.run(run_single_file("ok", new_stats(), dl=dl, hash="1" * 40))
    assert (download_dir / "dir" / "a.bin").read_bytes() == b"old"
    assert dl.hash_mismatches == []


def test_pressing_q_keeps_progress(download_dir):
    async def main():
        async with TestServer(make_app("hang", new_stats())) as server:
            dl = Downloader()
            asyncio.get_running_loop().call_later(0.5, dl.cancel_event.set)
            f = {"name": "a.bin", "size": len(DATA), "id": "x", "path": "dir/a.bin"}
            try:
                assert not await dl.download_single_file(
                    f, "s", "p", 1, api=FakeAPI(str(server.make_url("/f")))
                )
                assert dl.progress_data[1]["status"] == "Cancelled"
            finally:
                await dl.close_session()

    asyncio.run(main())
    stats = new_stats()
    assert asyncio.run(run_single_file("ok", stats))
    assert (download_dir / "dir" / "a.bin").read_bytes() == DATA
    assert stats["requests"] == 1


@pytest.mark.parametrize("other_server_ok", [False, True])
def test_untrusted_certificate_is_rejected(tmp_path, other_server_ok):
    import ssl
    import subprocess
    import time

    key, cert = tmp_path / "k.pem", tmp_path / "c.pem"
    try:
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=localhost", "-keyout", str(key), "-out", str(cert)],
            check=True, capture_output=True,
        )
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("cần openssl để tạo chứng chỉ thử")
    ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    ctx.load_cert_chain(cert, key)
    stats, good_stats = new_stats(), new_stats()

    async def main():
        async with (
            TestServer(make_app("ok", stats), scheme="https") as server,
            TestServer(make_app("ok", good_stats)) as good,
        ):
            urls = [str(server.make_url("/f"))]
            if other_server_ok:
                urls.append(str(good.make_url("/f")))
            dl = Downloader()
            dl.progress_data[1] = {"status": ""}

            async def fresh():
                return urls

            try:
                return await dl._multi_conn_download(
                    urls, {}, tmp_path / "f.tmp", len(DATA), 1, 2, fresh
                )
            finally:
                await dl.close_session()

    real_start = TestServer.start_server
    TestServer.start_server = lambda self, **kw: real_start(
        self, **({"ssl": ctx} if self.scheme == "https" else {}), **kw
    )
    t0 = time.time()
    try:
        assert asyncio.run(main()) is other_server_ok
    finally:
        TestServer.start_server = real_start
    assert stats["requests"] == 0 and time.time() - t0 < 10


def test_single_stream_drops_checkpoint_of_another_file(download_dir):
    # Cùng đường dẫn, cùng dung lượng: checkpoint của A không được dùng cho dữ liệu của B
    tmp = download_dir / "dir" / ".a.bin.tmp"
    ckpt = tmp.with_name(tmp.name + ".ckpt")
    tmp.parent.mkdir(parents=True)
    small = DATA[:1000]
    ckpt.write_text('{"total": 1000, "key": "A", "completed_ranges": [[0, 999]]}')

    async def handler(request):
        return web.Response(body=small)

    async def main():
        app = web.Application()
        app.router.add_get("/f", handler)
        async with TestServer(app) as server:
            dl = Downloader()
            f = {"name": "a.bin", "size": 1000, "id": "B", "hash": "X", "path": "dir/a.bin"}

            def cancel_in_verify(_):
                dl.cancel_event.set()
                return "X"

            with pytest.MonkeyPatch.context() as mp:
                mp.setattr("core.download.downloader.gcid", cancel_in_verify)
                try:
                    return await dl.download_single_file(
                        f, "s", "", 1, api=FakeAPI(str(server.make_url("/f")))
                    )
                finally:
                    await dl.close_session()

    assert not asyncio.run(main())
    assert not ckpt.exists()


def test_premium_falls_back_to_one_connection_without_range(download_dir):
    async def main():
        async with TestServer(make_app("ignore_range", new_stats())) as server:
            url = str(server.make_url("/f"))
            dl = Downloader()

            class API(FakeAPI):
                async def get_user_file_url(self, *a, **k):
                    return url

            async def no_range(*a, **k):
                raise RangeNotSupported("mmap ENOMEM")

            dl._multi_conn_download = no_range
            # share_id None: file trên cloud của mình, đi nhánh Premium
            f = {"name": "a.bin", "size": len(DATA), "id": "x", "path": "dir/a.bin"}
            try:
                return await dl.download_single_file(f, None, "", 1, api=API(url))
            finally:
                await dl.close_session()

    assert asyncio.run(main())
    assert (download_dir / "dir" / "a.bin").read_bytes() == DATA


@pytest.mark.parametrize("mode", ["ok", "ignore_range"])
def test_finished_data_is_kept_when_target_is_locked(download_dir, monkeypatch, mode):
    from pathlib import Path

    def locked(self, target):
        raise PermissionError("đang mở trong trình phát")

    monkeypatch.setattr(Path, "replace", locked)
    assert not asyncio.run(run_single_file(mode, new_stats()))
    assert (download_dir / "dir" / ".a.bin.tmp").read_bytes() == DATA


@pytest.mark.parametrize("whole", [True, False])
def test_converted_copy_is_downloaded_and_verified(download_dir, monkeypatch, whole):
    from core.download.paths import gcid
    from core.pikpak.api import PikPakAPI

    src = download_dir / "src"
    src.parent.mkdir(parents=True, exist_ok=True)
    src.write_bytes(DATA)
    media_id = gcid(src)
    restored = []

    async def preview_only(request):
        # PikPak chỉ cho xem trước nửa đầu
        return web.Response(
            status=206, body=b"x", headers={"Content-Range": f"bytes 0-99/{len(DATA)}"}
        )

    async def main():
        app = make_app("ok", new_stats())
        app.router.add_get("/preview", preview_only)
        async with TestServer(app) as server:
            url = str(server.make_url("/f" if whole else "/preview"))
            api = PikPakAPI("t", "dev")

            async def ready():
                return True

            async def request(method, path, **kw):
                if path != "/drive/v1/share/file_info":
                    restored.append(path)
                    return 400, {}, ""
                video = {"height": 720, "video_type": "mpegts"}
                return 200, {"file_info": {"medias": [
                    {"media_id": "ORIGIN", "is_origin": True, "media_name": "Original"},
                    {"media_id": "BIG", "is_origin": False, "video": {"height": 1080}},
                    {"media_id": "LOW", "is_origin": False, "video": {"height": 480}, "link": {"url": url}},
                    {"media_id": media_id, "is_origin": False, "media_name": "720P", "video": video, "link": {"url": url}},
                ]}}, ""

            api.ensure_token, api.request = ready, request
            dl = Downloader()
            dl.api = api
            f = {"name": "a.mp4", "size": 9, "id": "x", "path": "dir/a.mp4", "hash": "H", "_share_id": "s", "_pass_token": ""}
            [(_, copy)] = await dl.converted_copies([f])
            if not whole:
                assert copy is None
                return
            assert (copy["name"], copy["size"]) == ("a.mp4 (720P).ts", len(DATA))
            assert await dl.download_single_file(copy, "s", "", 1, api=api)
            assert dl.hash_mismatches == []
            await dl.close_session()

    asyncio.run(main())
    assert not restored
    if whole:
        assert (download_dir / "dir" / "a.mp4 (720P).ts").read_bytes() == DATA


def test_file_too_big_for_cloud_is_reported(download_dir, monkeypatch):
    class API(FakeAPI):
        async def wait_for_file(self, *a, **k):
            return None

        async def start_restore(self, *a):
            return None, "file_space_not_enough"

    async def no_gc(self, apis):
        return False

    monkeypatch.setattr(Downloader, "_run_cloud_gc", no_gc)
    monkeypatch.setattr("core.download.downloader.get_pool", lambda: type("P", (), {"all_apis": lambda s: []})())
    dl = Downloader()
    f = {"name": "a.mp4", "size": 9, "id": "x", "path": "a.mp4"}
    assert not asyncio.run(dl.download_single_file(f, "s", "", 1, api=API("")))
    assert dl.progress_data[1]["status"] == "Cloud Full"


@pytest.mark.parametrize("accept", [True, False])
def test_menu_offers_converted_copy_only_when_cloud_is_full(monkeypatch, accept):
    import ui.download_menu as dm

    asked, got = [], []

    async def download(self, f, share, token, tid, api=None):
        got.append(f["name"])
        self.progress_data[tid]["status"] = {"big.mp4": "Cloud Full", "bad.jpg": "Failed"}.get(f["name"], "Done")

    async def copies(self, files):
        return [(f, {**f, "name": "copy.ts"}) for f in files]

    def confirm(text, **k):
        asked.append(text)
        return accept and len(asked) == 1

    monkeypatch.setattr(Downloader, "download_single_file", download)
    monkeypatch.setattr(Downloader, "converted_copies", copies)
    monkeypatch.setattr(dm.Confirm, "ask", confirm)
    monkeypatch.setattr(dm, "get_pool", lambda: type("P", (), {"all_apis": lambda s: []})())
    monkeypatch.setattr(dm, "_read_key_nonblocking", lambda: None)
    menu = dm.DownloadMixin()
    menu.clear = lambda: None
    menu.downloader = Downloader()
    files = [{"name": n, "size": 1, "id": n, "path": n, "_share_id": "s", "_pass_token": ""} for n in ("big.mp4", "bad.jpg", "ok.jpg")]
    menu.run_download_with_retry(files)
    assert sorted(got[:3]) == ["bad.jpg", "big.mp4", "ok.jpg"]
    assert sorted(got[3:]) == (["bad.jpg", "copy.ts"] if accept else [])

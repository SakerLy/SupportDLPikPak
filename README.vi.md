<div align="center">

# PikPak Downloader

**Tải file và thư mục từ PikPak bằng chính tài khoản của bạn, không cần cài app PikPak.**

[![Release](https://img.shields.io/github/v/release/SakerLy/PikPakDownloader?label=phi%C3%AAn%20b%E1%BA%A3n&color=2ea44f)](https://github.com/SakerLy/PikPakDownloader/releases)
[![Python](https://img.shields.io/badge/python-3.11%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![License](https://img.shields.io/github/license/SakerLy/PikPakDownloader?color=blue)](LICENSE)
[![Last commit](https://img.shields.io/github/last-commit/SakerLy/PikPakDownloader)](https://github.com/SakerLy/PikPakDownloader/commits/main)

[English](README.md) | **Tiếng Việt**

[Cài đặt](#cài-đặt) · [Sử dụng](#sử-dụng) · [Cấu hình](#cấu-hình) · [Lỗi thường gặp](#lỗi-thường-gặp) · [Changelog](CHANGELOG.md)

</div>

---

## Tính năng

| Tính năng | Chi tiết |
|---|---|
| Nhiều link một lúc | Dán nhiều link chia sẻ, duyệt cả thư mục con, chọn file theo số thứ tự (`1-3,5`). Link dạng `?pwd=...` tự điền mật khẩu |
| Magnet và URL | Dán magnet hoặc URL trực tiếp: PikPak tải về cloud của bạn trước, rồi tool tải về máy |
| Cloud của tôi | Duyệt cloud PikPak của tài khoản chính, tải từng file hoặc cả thư mục, hoặc chuyển vào thùng rác |
| Tải đa luồng | Tự chia file thành nhiều đoạn (tới 32 kết nối với file trên 2 GB), điều chỉnh kích thước đoạn theo tốc độ mạng |
| Gộp nhiều tài khoản | File lớn được tải song song từ nhiều tài khoản để cộng dồn tốc độ |
| Premium Transfer | Video, zip, rar, iso được lưu tạm lên cloud rồi tải về, xong tự xóa bản tạm |
| Tải tiếp khi bị ngắt | Mất mạng hay tắt tool giữa chừng, lần sau tải tiếp từ chỗ dừng |
| Kiểm tra toàn vẹn | Kiểm tra dung lượng từng đoạn, sau đó so mã GCID của cả file với mã của PikPak và cảnh báo nếu không khớp |
| Thông tin tài khoản | Xem gói VIP, dung lượng cloud và lưu lượng tải của từng tài khoản |
| Proxy | `http`, `https`, `socks4`, `socks5`, có hỗ trợ đăng nhập. Áp dụng cho đăng nhập, API và tải file |
| Song ngữ | Giao diện tiếng Anh và tiếng Việt |
| Tự cập nhật | Kiểm tra bản mới khi khởi động, cập nhật mã nguồn chỉ với một phím. Cập nhật lỗi giữa chừng thì tự khôi phục bản cũ |

## Hiệu năng thực tế

Đo từ log chạy thật của bản v0.1.0 (Windows 11, 1 tài khoản PikPak, qua proxy socks5):

| Lượt tải | Số file | Dung lượng | Thời gian | Tốc độ trung bình | Lỗi |
|---|:---:|:---:|:---:|:---:|:---:|
| Ảnh và video ngắn | 31 | 0,5 GB | 64 giây | 8,2 MB/s | 0 |
| Ảnh và video lớn | 107 | 5,3 GB | 9 phút 11 giây | 9,6 MB/s | 0 |

Trong các lần đo này, mỗi tài khoản đạt tối đa khoảng 11 MB/s. Mỗi tài khoản phụ thêm vào (menu `6`) cộng thêm khoảng chừng đó.

---

## Cài đặt

Cần **Python 3.11 trở lên**. Các thư viện nằm trong [requirements.txt](requirements.txt).

### Windows

1. Cài Python từ https://www.python.org/downloads/ và tích ô **Add python.exe to PATH** ở màn hình đầu tiên.
2. Tải mã nguồn: [file ZIP](https://github.com/SakerLy/PikPakDownloader/archive/refs/heads/main.zip) rồi giải nén, hoặc dùng Git:
   ```bat
   git clone https://github.com/SakerLy/PikPakDownloader.git
   cd PikPakDownloader
   ```
3. Mở terminal tại thư mục đó, cài thư viện rồi chạy:
   ```bat
   python -m pip install -r requirements.txt
   python main.py
   ```

Nên dùng Windows Terminal để màu và khung viền hiển thị đúng.

### Android (Termux)

1. Cài Termux từ [F-Droid](https://f-droid.org/packages/com.termux/) hoặc [GitHub](https://github.com/termux/termux-app/releases). Không dùng bản trên Google Play vì đã cũ và hay lỗi khi cài gói.
2. Cài gói cần thiết và cấp quyền bộ nhớ (bấm **Cho phép** khi Android hỏi):
   ```bash
   pkg update && pkg upgrade -y
   pkg install -y python git build-essential
   termux-setup-storage
   ```
3. Tải mã nguồn và chạy:
   ```bash
   git clone https://github.com/SakerLy/PikPakDownloader.git
   cd PikPakDownloader
   pip install -r requirements.txt
   python main.py
   ```

Mẹo:

- Để xem file trong app Thư viện hoặc Quản lý file, đặt thư mục tải là `/storage/emulated/0/Download/PikPak` trong **Cài đặt > Nâng cao**.
- Trước khi tải lâu, chạy `termux-wake-lock` và tắt tối ưu pin cho Termux để Android không tắt tool.

### iOS / iPadOS (iSH)

iOS không chạy Python trực tiếp được nên cần [iSH Shell](https://apps.apple.com/app/ish-shell/id1436902243), một môi trường Linux. iSH giả lập CPU nên chậm hơn nhiều so với máy tính hay Android, phù hợp cho file nhỏ.

```sh
apk update
apk add python3 py3-pip git py3-aiohttp py3-aiofiles py3-rich
pip install --break-system-packages aiohttp-socks
git clone https://github.com/SakerLy/PikPakDownloader.git
cd PikPakDownloader
python3 main.py
```

Mẹo:

- Để file hiện trong app Tệp, chạy lệnh dưới đây, chọn một thư mục, rồi đặt thư mục tải của tool là `/mnt/ios`:
  ```sh
  mkdir -p /mnt/ios
  mount -t ios . /mnt/ios
  ```
- Giữ iSH mở trong lúc tải, vì iOS có thể tạm dừng app chạy nền.

---

## Sử dụng

| Phím | Chức năng |
|------|-----------|
| `1` | Đăng nhập tài khoản PikPak (email, số điện thoại hoặc username) |
| `2` | Tải từ link chia sẻ PikPak, magnet hoặc URL |
| `3` | Cài đặt: proxy, số luồng, thư mục tải, timeout, ngôn ngữ, Premium Transfer |
| `4` | Quản lý cache |
| `5` | Xem cấu hình hiện tại |
| `6` | Quản lý tài khoản phụ; kiểm tra tài khoản, xem VIP, dung lượng và lưu lượng |
| `7` | Duyệt, tải và xóa file trên cloud PikPak của bạn |
| `0` | Thoát |

**Lần đầu sử dụng:** chọn `3` để đổi ngôn ngữ nếu muốn, chọn `1` để đăng nhập, rồi chọn `2` và dán link.

File tải về mặc định nằm trong thư mục `downloads` cạnh `main.py`. Ký tự Windows không cho phép trong tên file (`: ? * " < > |`) được đổi thành `_`.

### Trong lúc tải

- Nhấn `Q` để hủy.
- File bị hủy hoặc lỗi do mất mạng được giữ lại phần đã tải. Tải lại link đó để tiếp tục từ chỗ dừng. File chỉ tải được bằng một kết nối (dưới 1 MB, hoặc máy chủ hay thiết bị không hỗ trợ nhiều kết nối) thì tải lại từ đầu.
- Phần tải dở nằm cạnh file, tên là `.<tên>.tmp` và `.<tên>.tmp.ckpt`, chiếm chỗ bằng cả file. Xóa cả hai nếu không muốn tải tiếp. Nếu đầy ổ cứng, tool tự xóa phần tải dở của file bị hết chỗ.

### Magnet và URL

Dán magnet hoặc URL vào menu `2`. Tool hiện tiến độ PikPak tải về cloud; nhấn `Q` để thôi chờ (PikPak vẫn tải tiếp, lấy file sau ở menu `7`). File này nằm lại trên cloud của bạn và tính vào dung lượng, tool không tự xóa.

### Video không đủ chỗ trên cloud

Video từ link chia sẻ được lưu lên cloud của bạn trước khi tải, vì PikPak chỉ cho lấy trọn file gốc theo cách đó. Nếu không đủ chỗ, tool hỏi bạn có muốn lấy bản PikPak đã chuyển mã thay thế không, thường là 720P. Bản này không cần chỗ trên cloud nhưng kém nét hơn bản gốc. File được lưu với tên `<tên> (720P).ts`, mở bằng VLC hoặc mpv.

### Cloud của tôi

Trong menu `7`: gõ ID thư mục để mở, gõ `d` kèm danh sách ID (`d1-3,5`) để tải file hoặc cả thư mục, gõ `x` kèm danh sách ID (`x1-3,5`) để chuyển vào thùng rác PikPak, gõ `0` để quay lại. Tool liệt kê các mục đã chọn và hỏi lại trước khi xóa; mục trong thùng rác khôi phục được bằng app PikPak.

### Proxy

Vào `3` > `1` > **Dán chuỗi proxy**, dán theo một trong các dạng:

```
socks5://user:pass@host:port
http://host:port
user:pass@host:port
host:port:user:pass
```

Tool lưu lại và kiểm tra lần lượt HTTP, HTTPS, PikPak. Nên dùng `socks5` vì ổn định nhất. Việc kiểm tra bản cập nhật GitHub không đi qua proxy.

### Các file tool tự tạo

| File | Nội dung |
|---|---|
| `config.json` | Cài đặt và **token đăng nhập**. Không chia sẻ file này |
| `logs/` | Mỗi lần mở tool một file log, giữ 30 lần gần nhất. Khi báo lỗi, gửi kèm file của lần bị lỗi |
| `.cache/` | Danh sách file của link, xóa được bằng menu `4` |
| `cloud_temp.json` | Các file tạm tool đã lưu lên cloud. Tool chỉ tự xóa file có trong danh sách này |

---

## Cấu hình

Hầu hết cài đặt chỉnh được trong menu `3`. Muốn sửa tay thì **tắt tool trước**, rồi sửa `config.json`.

| Khóa | Mặc định | Ý nghĩa |
|------|----------|---------|
| `language` | `"en"` | Ngôn ngữ giao diện: `"en"` hoặc `"vi"` |
| `download_path` | `"downloads"` | Thư mục lưu file. Trên Windows dùng `/`, ví dụ `"D:/Phim"` |
| `max_workers` | `3` | Số file tải cùng lúc (1-32) |
| `concurrent_threads` | `8` | Số luồng tối thiểu cho mỗi file (1-64); file lớn tự dùng nhiều hơn |
| `timeout` | `30` | Thời gian chờ mỗi request API, tính bằng giây (5-600) |
| `use_cache` | `true` | Lưu tạm danh sách file của link để lần sau mở nhanh hơn |
| `force_premium_mode` | `false` | `true`: lưu mọi file lên cloud trước khi tải, thay vì chỉ video và file nén |
| `use_proxy` | `false` | Bật hoặc tắt proxy |
| `proxy_type` | `"http"` | `"http"`, `"https"`, `"socks4"` hoặc `"socks5"` |
| `proxy_host`, `proxy_port` | `""` | Địa chỉ và cổng proxy |
| `proxy_username`, `proxy_password` | `""` | Đăng nhập proxy, để trống nếu không cần |
| `log_level` | `"INFO"` | `DEBUG`, `INFO`, `WARNING` hoặc `ERROR`. Dùng `DEBUG` khi cần gửi log báo lỗi |

Không sửa tay `refresh_token`, `device_id`, `main_user_id`, `extra_accounts`: đây là dữ liệu đăng nhập do tool quản lý. Nếu file bị hỏng, tool tạo bản sao `config.json.bak`.

---

## Cập nhật

Tool tự kiểm tra bản mới khi khởi động. Cập nhật thủ công: chạy `git pull`, hoặc giải nén ZIP mới đè lên thư mục cũ và giữ lại `config.json`.

## Lỗi thường gặp

| Lỗi | Cách xử lý |
|-----|-----------|
| `'python' is not recognized...` | Cài lại Python và tích **Add python.exe to PATH**, hoặc dùng `py main.py` |
| `Could not import modules` | Chạy `main.py` từ đúng thư mục chứa nó |
| Cài `aiohttp` lỗi trên Termux | Chạy `pkg install build-essential` rồi cài lại |
| `No module named 'aiohttp_socks'` | Chạy `pip install -r requirements.txt` |
| Proxy HTTP không tải được | Đổi sang `socks5` trong phần cài đặt proxy rồi chạy kiểm tra proxy |
| Báo không khớp mã kiểm tra | File có thể bị hỏng khi tải. Xóa file đó rồi tải lại |
| Báo ổ cứng đầy | Giải phóng dung lượng hoặc đổi thư mục tải sang ổ khác |
| `Cloud Full` | File lớn hơn chỗ trống trên cloud. Xóa bớt file ở menu `7` (chưa đủ thì dọn cả thùng rác trong app PikPak), hoặc nhận bản chuyển mã |
| `captcha_invalid` | Tool tự xin captcha token mới. Nếu vẫn lỗi, đăng nhập app PikPak một lần để xác minh rồi thử lại |
| Giao diện vỡ khung | Dùng Windows Terminal, hoặc thu nhỏ cỡ chữ trên điện thoại |

## Phát triển

```bash
python -m pip install -r requirements-dev.txt
python -m pytest
```

Test không cần mạng hay tài khoản PikPak.

## Nguồn tham khảo

PikPak không có tài liệu API công khai. Những phần dưới đây trong tool lấy từ các dự án khác. Thông số của OpenList được chép nguyên văn, các phần còn lại viết lại bằng Python.

| Dự án | Phần đã lấy | Giấy phép |
| --- | --- | --- |
| [OpenListTeam/OpenList](https://github.com/OpenListTeam/OpenList) | Thông số app Android (phiên bản 1.53.2, salt, số SDK), định dạng User-Agent và chữ ký thiết bị | AGPL-3.0 |
| [rclone/rclone](https://github.com/rclone/rclone) | Cách tính mã kiểm tra GCID | MIT |
| [Quan666/PikPakAPI](https://github.com/Quan666/PikPakAPI) | Lệnh tải offline (magnet, URL) và chuyển file vào thùng rác | không ghi |
| [tonyflux/pkp](https://github.com/tonyflux/pkp) | Cách đọc gói tài khoản và lưu lượng tháng từ API hạn mức | GPL-3.0 |
| [An-Banyu/pickflow](https://github.com/An-Banyu/pickflow) | Cách kiểm tra link chia sẻ cho tải cả file hay chỉ xem trước | GPL-3.0 |

## Miễn trừ trách nhiệm

Đây không phải sản phẩm chính thức của PikPak. Bạn tự chịu trách nhiệm về token, dữ liệu và tài khoản của mình. Công cụ không thay thế gói Premium: tốc độ, dung lượng và lưu lượng vẫn theo gói tài khoản của bạn. Hãy sử dụng đúng luật và đúng điều khoản dịch vụ.

Phát triển bởi **SakerLy**. Giấy phép: [LICENSE](LICENSE).

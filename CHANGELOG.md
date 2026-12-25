# Changelog

## v0.1.2 - 2026-12-25

### Tính năng mới

- **Tải magnet và URL**: dán vào menu `2`, PikPak tải về cloud của bạn rồi tool tải về máy.
- **Cloud của tôi** (menu `7`): duyệt cloud PikPak của tài khoản chính, tải từng file hoặc cả thư mục, hoặc chuyển vào thùng rác (có hỏi lại).
- **Video không đủ chỗ trên cloud**: tool hỏi có muốn tải bản PikPak đã chuyển mã (thường là 720P) thay thế không. Bản này không cần lưu lên cloud.
- **Xem gói VIP, dung lượng cloud và lưu lượng tải** của từng tài khoản: menu `6` > `3`.
- **Kiểm tra toàn vẹn bằng mã GCID** của PikPak sau khi tải; không khớp thì cảnh báo và liệt kê file.
- Link dạng `?pwd=...` tự dùng mật khẩu trong link. Báo rõ khi link cần mật khẩu hoặc sai mật khẩu.

### Sửa lỗi

- **Có thể xóa nhầm file riêng trên cloud** khi mạng lỗi đúng lúc lưu file và bạn có sẵn file trùng tên, trùng dung lượng. Giờ tool chỉ xóa file mà PikPak xác nhận do tool tạo.
- **Mất mạng lâu làm mất toàn bộ phần đã tải.** Giờ phần đã tải được giữ lại để tải tiếp.
- **File tạm bị bỏ quên trên cloud**: xóa thất bại hoặc token hết hạn sau khi tải lâu giờ được thử lại.
- Token hết hạn giữa chừng được làm mới tự động thay vì báo lỗi.
- Hai file khác nhau trùng đường dẫn và dung lượng không còn bị ghép dữ liệu khi tải tiếp.
- Phát hiện server trả sai đoạn dữ liệu, trả trang lỗi thay cho file, hoặc trả video đã chuyển mã thay cho bản gốc.
- **Nhấn `Q` giữ lại phần đã tải** để lần sau tải tiếp, và dừng nhanh cả khi mạng treo hay khi PikPak đang lưu file lên cloud. File đang lưu dở được ghi sổ để lần mở tool sau tự dọn. Trên Termux/iSH phím `Q` không còn bị bỏ sót.
- Windows: tải được file có đường dẫn dài hơn 260 ký tự; file đích đang mở không làm mất bản vừa tải.
- Cập nhật tool lỗi giữa chừng tự khôi phục bản cũ, không để lẫn hai phiên bản.
- Dọn cloud không còn xóa nhầm file vừa lưu xong và đang chờ tải.
- File đích đang mở trong app khác thì giữ lại bản vừa tải thay vì xóa.
- Tài khoản Premium tự chuyển sang tải một kết nối khi máy không đủ bộ nhớ (iSH) hoặc máy chủ không hỗ trợ tải theo đoạn.
- PikPak đòi captcha khi gọi API thì tool tự xin token mới rồi gọi lại.
- Cập nhật thông tin app Android dùng để đăng nhập lên 1.53.2 (phiên bản, salt, SDK, User-Agent).
- Linux/Termux: đầy bộ nhớ khi tải báo lỗi thay vì làm tool bị tắt đột ngột.
- Không còn lỗi khi tên file có ký tự như `²`, khi nhập khoảng ID quá lớn, hoặc khi ghi chú bản cập nhật có ký tự đặc biệt.

### Bảo mật

- Bật kiểm tra chứng chỉ HTTPS cả khi tải file, không chỉ khi đăng nhập và gọi API.

### Tài liệu

- README chính chuyển sang tiếng Anh, bản tiếng Việt ở `README.vi.md`.

---

## v0.1.1 — 2026-11-07

### Bảo mật

- **Bật lại kiểm tra chứng chỉ HTTPS khi đăng nhập và gọi API PikPak.** Trước đây tool không kiểm tra, nên một proxy hoặc mạng Wi-Fi công cộng xấu có thể đọc được mật khẩu và token của bạn.

### Sửa lỗi

- **Tải nhiều link có file trùng tên** (vd. hai link cùng có `01.mp4`) không còn ghi đè hoặc làm hỏng nhau: file thứ hai được đặt vào thư mục riêng. Dán cùng một link hai lần cũng không tải trùng nữa.
- **Lượt tải dài hơn 20 phút** không còn bị lỗi "Auth Fail" hay bắt đăng nhập lại do nhiều file cùng làm mới token một lúc.
- **Thư mục nhiều file** bị lỗi mạng khi đang đọc danh sách giờ báo lỗi, thay vì âm thầm bỏ sót file (và nhớ danh sách thiếu đó 30 phút).
- **Không còn xóa file đã có trên máy** khi tải lỗi hoặc bấm `Q` hủy; file cũ chỉ bị thay khi bản mới tải xong.
- **Mất điện giữa lúc tải** không còn để lại file hỏng bị coi là đã xong khi tải tiếp.
- Bảng tiến trình: các lỗi "No Link", "Auth Fail", "Err 403"... hiện màu đỏ; ô Queue không đếm file lỗi.

### Cải tiến

- **Tự cập nhật tải đúng bản release** thay vì bản đang phát triển, và không làm hỏng thư mục tool nếu cập nhật lỗi giữa chừng.
- Bỏ thư viện `requests` (không cần cài nữa).
- Tự dọn file cache cũ hơn 1 ngày khi mở tool.

## v0.1.0 — 2026-10-16

### Sửa lỗi

- **File tải về có thể bị hỏng mà không báo lỗi.** Khi server ngắt kết nối giữa chừng, phần dữ liệu còn thiếu vẫn bị coi là đã tải xong. Giờ tool kiểm tra đủ dung lượng từng đoạn và tự tải lại phần thiếu.
- **Tắt tool ngay lúc vừa bắt đầu tải** có thể khiến lần chạy sau coi file tạm (chưa có dữ liệu) là đã tải xong. Đã sửa.
- **Windows:** không còn lỗi khi thư mục tải đã có sẵn file cùng tên nhưng khác dung lượng.
- Thư mục tải tự chọn (vd. `D:/Phim`) giờ được tạo ngay khi mở tool, thay vì luôn tạo thư mục `downloads` mặc định.
- Dòng "Tự tiếp tục sau Ns..." sau khi tải xong giờ đếm ngược trên cùng một dòng, không in thành nhiều dòng nữa.

### Cải tiến

- **Proxy áp dụng cho cả đăng nhập và mọi thao tác với PikPak** (phân tích link, lưu lên cloud, lấy link tải), không chỉ riêng việc tải file. Hữu ích khi mạng của bạn bị PikPak chặn.
- **Tải nhiều file nhỏ nhanh hơn**: các file trong cùng một lượt tải dùng lại kết nối, không phải kết nối lại cho từng file. Khi dùng proxy, mỗi file ảnh 1–3 MB nhanh hơn khoảng 30%.
- **Mở tool nhanh hơn khi có nhiều tài khoản phụ**: các tài khoản được đăng nhập cùng lúc thay vì lần lượt.
- Giảm số request gửi tới PikPak khi lưu video lên cloud và khi lấy link tải, giúp ít bị giới hạn tốc độ hơn khi tải nhiều file.
- Nếu server không hỗ trợ tải đa luồng, tool chuyển ngay sang tải 1 luồng thay vì thử lại nhiều lần.

### Cập nhật

- `config.json` (cài đặt, đăng nhập) được giữ nguyên, không cần đăng nhập lại.
- Nếu cập nhật bằng cách giải nén ZIP đè lên thư mục cũ, có thể xóa thư mục `core` cũ trước khi giải nén cho gọn (không bắt buộc, file cũ không còn được dùng).

### Dành cho người phát triển

- Mã nguồn được chia lại theo chức năng: `core/download`, `core/pikpak`, `core/net`; giao diện tách thành nhiều file trong `ui/`; chuỗi giao diện chuyển sang `config/i18n.py`.
- Thêm bộ test (`python -m pytest`, cài bằng `requirements-dev.txt`), không cần mạng hay tài khoản PikPak.

---

### English summary

- **Fixed:** downloads could be silently corrupted when the server closed a connection early; a freshly started temp file could be treated as finished after an abrupt exit; Windows error when a same-named file already existed; custom download folder not created at startup; the "Continuing in Ns..." countdown printing multiple lines.
- **Improved:** proxy now covers login and all PikPak API calls; connections are reused across files (≈30% faster for small files over a proxy); extra accounts log in in parallel at startup; fewer API requests per file; immediate fallback to single-stream when the server doesn't support ranges.
- **Update notes:** `config.json` is kept, no re-login needed.
- **Developers:** code reorganized into `core/download`, `core/pikpak`, `core/net`; UI split into several modules; strings moved to `config/i18n.py`; added a pytest suite.

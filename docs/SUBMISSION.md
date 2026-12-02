# Nộp bài — Lab 18

## Hình thức và tên repo

**Bài cá nhân.** Repo đề bài: `K5-L3L4-Track2-Day18-Data-Pipelines`. Repo nộp: `K5-L3L4-Track2-DAY18-HoVaTen-MSSV-Data-Pipelines`.
Ví dụ: `K5-L3L4-Track2-DAY18-NguyenVanAn-20241234-Data-Pipelines`. Dùng tên không dấu, không khoảng trắng, giữ `Track2`, `DAY18` và level `L3L4`. Không tạo TEAM.md hoặc báo cáo nhóm cho bài cá nhân.

## Sản phẩm phải nộp

1. Code tự làm trong `lab/src/template.py`, giữ nguyên tên hàm và chữ ký hàm được cấp.
2. Báo cáo đổi tên thành `report/individual/MSSV_HoTen.md`: cách làm, kết quả, bằng chứng, quyết định kỹ thuật, khó khăn, tự đánh giá và tài liệu tham khảo.
3. Log chạy thật trong `lab/results/pytest-core.txt` và `lab/results/pytest-edge.txt`. Phần Docker/dbt tham khảo không yêu cầu log pytest stretch. Đọc cả summary và lỗi, không sửa tay output.
4. Báo cáo M3 dẫn đủ bốn lượt đối chứng và phân biệt sai số do append với sai số tăng thêm do replay.

## Kiểm tra trước khi nộp

Từ root, chạy `python lab/tools/check_frozen.py` trước, rồi chạy `python lab/tools/test_lab.py lab/tests/autograder -q ` và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q`. Chi tiết lưu log cho Bash/PowerShell ở [hướng dẫn](student_guide.md). Giữ nguyên `lab/tests/conftest.py`, test và `pipeline_engine.py`.

## Nơi nộp và deadline

Push bài lên repo cá nhân/GitHub Classroom do lớp cấp, rồi **tự nộp link repo trên LMS bằng tài khoản cá nhân**; lấy link lớp từ coach/LMS. Chốt bài ở **23:59 GMT+7 ngày 02/12/2026**, theo mặc định Google Docs. Mốc 18:00 là kiểm tra tiến độ tại lớp. Thông báo riêng của coach/LMS được ưu tiên; coach có thể gia hạn tối đa 48 giờ theo quy ước. Việc nộp muộn và sửa sau hạn ở [docs/RULES.md](RULES.md).

## Hướng dẫn offline và file khóa

Mở [docs/guide/index.html](guide/index.html) để đọc toàn bộ hướng dẫn khi không có mạng. Giữ nguyên lab/config/FROZEN.sha256 và mọi file khóa được liệt kê. Không chỉnh test, engine hoặc checksum để làm xanh kết quả. Khi nộp, code học viên, báo cáo và log vẫn dùng các đường dẫn đã quy định ở trên; các ô checklist HTML không phải bằng chứng pytest.

## Checklist

- [x] `python lab/tools/check_frozen.py` báo FROZEN OK; không thay manifest để hợp thức hóa file sửa.
- [x] Repo đúng tên, đúng hình thức cá nhân.
- [x] Code nằm trong lab/src, không sửa engine/test/raw-data.
- [x] Báo cáo đã đổi tên, ghi họ tên, MSSV và dẫn đúng bằng chứng.
- [x] Log ứng với đúng code/commit; các mục chưa đạt được ghi rõ.
- [x] M3 đủ hai tiêu chí bắt buộc.
- [x] Không có secret, .env, cache, môi trường ảo hoặc lời giải supporter trong repo học viên.
- [x] Đã push và tự nộp link LMS trước deadline; có thể giải thích kết quả khi vấn đáp.

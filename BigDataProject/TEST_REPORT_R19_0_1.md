# Kiểm thử R19.0.1 — Windows self-test filename fix

## Cơ sở chẩn đoán

- Đã đọc `Official_Run_R19.ipynb` người dùng gửi: 1.658 kiểm thử,
  1 thất bại, 2 SKIPPED. Thất bại tại hậu kiểm của
  `test_reserved_archive_index_refused`; giá trị còn lại là tệp fixture
  `R18_EVIDENCE_INDEX.json` trong TEMP.
- So sánh mọi cell (loại và source) với ZIP R19 gốc: giống nhau.
- Chạy nguyên ca thử gốc trên Linux: đạt. Chỉ thay cách khớp
  `Path.glob('r18_evidence*')` bằng `PureWindowsPath.match` trong tiến trình thử:
  tái hiện đúng AssertionError do nhận nhầm tệp fixture có sẵn.
- Exporter đã từ chối đúng tên dành riêng trước khi assertion thất bại.
  Không có bằng chứng từ lỗi này rằng solver, Spark, raw hoặc RAM hỏng.

## Phần sửa và kiểm chứng

- Helper kiểm thử chỉ nhận ZIP và ZIP tạm theo tên rõ ràng, độc lập quy tắc
  hoa/thường của hệ điều hành. Tệp JSON đầu vào không được xem là archive mới.
- Ca thử gốc còn kiểm tra toàn bộ tên tệp và SHA-256 trước/sau. Không được tạo
  bất kỳ tệp mới nào, không được sửa/xóa nguồn. Hai mutation tests xác nhận các
  hậu điều kiện này thực sự bắt lỗi.
- 42 kiểm thử `LargeEvidenceExportTests` đạt (34 kế thừa + 8 mới).
- Toàn bộ 1.666 kiểm thử Python đạt trên cây mã trước đóng gói:
  `Ran 1666 tests in 93.279s`, `OK`, mã thoát 0, không SKIPPED.
- Checksum mọi tệp và danh sách thư mục của project trước/sau lần chạy trên
  giống nhau. Không có kết quả thí nghiệm giả được đóng gói.
- Cú pháp của 89 tệp Python được phân tích theo grammar Python 3.11.

Nhật ký `sealed_release/full_selftest.log` và `sealed_release/full_validation.json`
trong gói bằng chứng ghi riêng lần kiểm thử lại sau khi giải nén chính ZIP
phát hành. `patch_application.json` ghi kiểm tra áp gói vá lên R19 gốc và
đối chiếu từng byte với bộ đầy đủ. Không dùng các kiểm thử tổng hợp làm bằng
chứng nghiên cứu.

## Phạm vi giữ nguyên

109 tệp có sẵn được giữ nguyên từng byte, gồm:
`GraphXJob.scala`, `run_project.py`, `setup_environment.py`, `r18_evidence.py`,
`r9_runtime.py`, `r18_deadline.py`, `config.json`, `FORMAL_DESIGN.json` và cả
bốn notebook. Chỉ thay `test_r18.py`, `verify_package.py`, `PACKAGE_FILES.json`;
thêm hướng dẫn và báo cáo bản vá.

Không sửa ngưỡng CV/sai số, timeout, điều kiện môi trường, mapping, raw hoặc
trạng thái nghiệm thu. Không đổi release lõi hoặc buộc nâng Python.

## Giới hạn

Môi trường thực thi tại đây: Linux, CPython 3.13.5.
Chưa thực thi native Windows, Python 3.11, Spark/Java hoặc dữ liệu raw của thầy.
Mô phỏng quy tắc khớp tên Windows không thay thế kiểm thử Windows thật.
Trên máy người dùng vẫn cần self-test đầy đủ; 2 ca symlink có thể SKIPPED
nếu thiếu quyền tương ứng. Không được gán TESTED=True thủ công.

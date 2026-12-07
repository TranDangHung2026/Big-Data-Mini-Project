# Kiểm thử R19.0 — FrozenFormalProtocol

## Phạm vi

Kiểm thử thực thi: Linux, Python 3.13.5. Kiểm tra cú pháp theo grammar Python 3.11 cho 89 tệp Python. **Không chạy Windows thật, native Spark/Scala/Java 17 hoặc toàn bộ raw của người dùng trong phiên đóng gói.** Không coi những mục chưa chạy là PASS.

## Kết quả

- **1.658 kiểm thử Python: đạt**, gồm 1.576 ca kế thừa và **82 ca R19 mới**. Không lỗi, không SKIPPED trong lượt Linux cuối. Nhật ký chính nằm trong ZIP test evidence bàn giao, không lẫn với results/ nghiên cứu.
- Các ca mới kiểm tra: không nâng hạng CV, từng điều kiện cứng bắt buộc, lưới đầy đủ case/thuật toán/JVM/vòng, checksum, model/source, số đo chậm được giữ, thống kê ghi/đọc lại, khoảng có điều kiện theo block JVM, khóa giao thức, stale code/config/package/data, đồng thời, chống chạy lại, preflight chặn 0 phép đo, lưu output notebook hợp lệ.
- Tích hợp tổng hợp: freeze → main giả lập → benchmark giả lập → báo cáo → ZIP; luồng cảnh báo vẫn giữ `UNQUALIFIED_TIMING`, luồng môi trường không đạt không được coi là mô tả hợp lệ; nguồn gốc giả lập được ghi rõ, không sử dụng như thực nghiệm.
- Ca kiểm tra sử dụng `Project.finish()` thật xác nhận ledger/lock của controller không bị niêm phong nhầm vào output manifest rồi đổi sau đó.
- Cell khởi động của **cả bốn notebook** đã chạy trong kernel Jupyter thật mới. Đây là kiểm tra khởi tạo, không phải toàn bộ pipeline GraphX trong notebook.
- Thử lại thống kê trên **720 số đo R18 cũ**: kiểm checksum 5 manifest và 10 bảng run/summary đã chọn; tính lại đủ 80 tổ hợp, vẫn 4 cảnh báo, 2/5 nguồn đạt độ chính xác toàn bộ. **Chỉ tái phân tích pilot, không có số đo R19 native mới.**

Bộ xuất chẩn đoán R18 loại ảnh/JAR/cache theo thiết kế, nên không phải bản sao đầy đủ của results/ chạy thực. Reporter đầy đủ cố ý từ chối thư mục thiếu output gốc; thử trên archive chỉ dùng những manifest/bảng đã có và đã kiểm hash, không tạo các tệp bị thiếu để giả PASS.

## Tính toàn vẹn và lưu trữ

ZIP phát hành được giải nén lại để chạy toàn bộ self-test; verifier distribution/strict-config và CRC được kiểm trước bàn giao. Log kèm bộ bằng chứng ghi kết quả thực tế. Source hashes và danh sách thư mục được đối chiếu trước–sau; results/ phát hành chỉ có `.keep`.

`GraphXJob.scala` giữ SHA-256:

```
e7805bded22e70086376d45017606d4d272943798e3456f06189d8c86c54608d
```

`config.json` giữ nguyên byte so với R18.0.2; formal profile mới được khai báo riêng, không thay ngầm explore. Watchdog .0.1 và exporter .0.2 được đồng bộ. Không có raw, thí nghiệm giả lập hoặc output R18 chạy sẵn trong ZIP mã nguồn.

## Giới hạn suy luận

Unit tests chứng minh các kịch bản đã thử, không chứng minh tuyệt đối không còn lỗi. Cú pháp Python 3.11 đạt không đồng nghĩa đã thực thi trên Python 3.11. Native self-tests vẫn bắt buộc trên máy đích trước thực nghiệm. Không bảo đảm giảm CV, tăng tốc, chính xác thực địa hoặc điểm số học phần.

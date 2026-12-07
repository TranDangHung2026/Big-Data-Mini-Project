# R19.0 — FrozenFormalProtocol

Base: bộ đầy đủ R18.0.2, đối chiếu manifest hiện có trên Drive. Mã runtime thực tế trong Drive còn là R18.0; R19 khôi phục đồng bộ watchdog R18.0.1 và exporter R18.0.2, không giả định file xuất mới chứng minh lượt benchmark dùng mã mới.

Thêm r19_release.py, r19_formal.py, r19_acceptance.py, r19_report.py; FORMAL_DESIGN.json; Official_Run_R19.ipynb; kiểm thử R19. Đổi tên notebook đa nguồn sang Benchmark_Sources_R19.ipynb, đồng bộ phiên bản/code guard. Giữ ba notebook nâng cao nhưng workflow khuyến nghị chỉ dùng Official.

Formal profile thay kế hoạch 5 JVM × 5 vòng × 3 seed × 2 phân vùng trước đây bằng kế hoạch chốt 5 JVM × 3 vòng × 2 seed × 1 phân vùng; nguồn thời gian chính một nguồn theo PDF. Explore không đổi. Do giao thức đo khác, không pooling với R18.

Không đổi GraphXJob.scala, config.json, quy tắc mapping, công thức PR/PPR, target L1, ngưỡng CV 15%, RAM/nguồn, watchdog limits. Không nới ngưỡng tự động và không sửa raw.

Báo cáo mới tính lại toàn lưới phép đo, trình bày đồng thời thống kê vững/nhạy đuôi, phân nhóm JVM, phân biệt mới/cũ và nguồn cuối/toàn suite. R18 exporter thu thập thêm báo cáo R19 được niêm phong, từ chối báo cáo cũ hoặc bị sửa.

Xóa tài liệu cài vá/báo cáo kiểm thử R18 cũ khỏi gói để tránh làm theo sai hướng dẫn; giữ các mô-đun và kiểm thử kế thừa. Các METHODS_R15–R18/HISTORY là tài liệu lịch sử, không phải hướng dẫn chạy chính thức R19.

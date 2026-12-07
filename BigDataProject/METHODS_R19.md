# Phương pháp R19 — dừng phát triển tính năng, không làm đẹp kết quả

## Phạm vi từ nguồn

PDF người dùng `Project_Introduction.pdf`, trang 2, 4–6: segment-based graph; Global Structural Importance bằng PageRank; Source-specific Structural Relevance bằng PPR với một nguồn; execution time, convergence, Top-k stability, scaling theo |V|/|E|; tương quan PR–speed mang tính exploratory, không hàm ý nhân quả. PDF không đặt ngưỡng CV=15%, không yêu cầu benchmark năm nguồn, không yêu cầu tương quan lớn hoặc mọi thứ hạng duy nhất.

Không tự sửa PDF. Khu vực mẫu TomTom và đồ thị OSM không được đánh đồng thành độ phủ toàn thành phố. Các tên “đã kiểm định số học”, “mapping heuristic”, “hướng/rẽ chưa xác minh” được giữ tách biệt.

## Chính sách được đề xuất cho lần formal mới

Thay điều kiện “mọi chỉ báo phải xanh” bằng hai trục độc lập: (i) dữ liệu đo hoàn chỉnh/hợp lệ kỹ thuật để mô tả; (ii) độ chính xác thời gian theo cờ CV 15% kế thừa. Đây là thay đổi phạm vi nghiệm thu/diễn giải được chốt trước formal, không hồi tố PASS cho pilot.

Các kiểm tra cứng: nguồn/model chính xác, số hàng khớp lưới case × thuật toán × JVM × vòng; source_id đúng; công việc cố định; kiểm định số học; không sửa đầu vào; không thiếu telemetry; AC/RAM đạt; không retry tự động, không xóa hàng. Tất cả vẫn bắt buộc. Bảng có giá trị bất thường không tự bị loại hoặc điền 0.

Theo mỗi nguồn/case/thuật toán, công bố mean, median, sample SD, CV, min/max, q25/q75, IQR và MAD không chuẩn hóa. Đồng thời công bố mọi số đo. Cờ 1,5×median chỉ là chẩn đoán, không là phép kiểm định ngoại lệ hoặc quy tắc loại bỏ. GC/JIT/CPU đồng thời không chứng minh nguyên nhân chậm.

## Thiết kế lặp

Một nguồn chính mặc định được giữ từ thiết kế ban đầu, không chọn theo CV pilot. Năm JVM độc lập khởi động, mỗi JVM ba vòng đo; seed 42,2026, một số phân vùng=2. Các mức quy mô và whole-graph giữ logic lấy mẫu/dedup hiện có. Local[2] không phải cluster hai máy. Hai seed đồ thị không đại diện mẫu ngẫu nhiên độc lập của toàn bộ mạng thành phố.

Với cùng một case, trung bình của từng JVM là block. Khoảng bổ sung:

```
mean(block_means) ± t(.975, F−1) * sample_sd(block_means) / sqrt(F)
```

Chỉ xuất khi F>=5; cân bằng số vòng được kiểm tra trước. Khoảng này có điều kiện trên giả định các JVM có thể xem là các lần lặp trao đổi được, và xấp xỉ của trung bình block phù hợp. Với 5 JVM không thể chứng minh các giả định đó; không gọi đây là khoảng phi tham số/vững hoặc kết luận hiệu ứng nhân quả. Không dùng khoảng để nâng hạng CV hoặc chọn mẫu. Các vòng trong JVM không bị gán nhãn độc lập.

Số JVM/nguồn không tăng thích nghi theo kết quả; chỉ một lượt theo kế hoạch. Lỗi kỹ thuật thực sự vẫn dừng và giữ evidence. Việc khắc phục lỗi trước formal khác với thử lại để chọn thời gian tốt.

## Khóa và nguồn gốc thực thi

`r19_formal.py --freeze` khóa nội dung code/notebook source, config, FORMAL_DESIGN, PDF, requirements, phiên bản Python/thư viện và SHA-256 dữ liệu tham chiếu. Raw được chọn theo bộ lọc ngày cố định và được kiểm checksum trong main trước sử dụng; đây không phải cam kết mọi raw có trên ổ đĩa tại thời điểm freeze đã được quét payload.

Mỗi manifest lưu `r19_execution_identity` (hash mã thực thi, watchdog, manifest phát hành) và `r19_formal_protocol`. Phiên bản công cụ xuất ZIP không được dùng để suy ra phiên bản đã chạy Spark. `r19_campaign_state.json` ghi trạng thái từng giai đoạn, từ chối tự chạy lại giai đoạn thất bại hoặc hoàn tất. Nguồn dữ liệu chỉ đọc; state và output phẳng trong results/.

Đầu ra notebook không tham gia source hash, vì lưu output là hành vi sử dụng bình thường. Thay notebook code hoặc cấu hình sau khóa bị từ chối. Bảng báo cáo phái sinh có manifest riêng; không sửa manifest của thí nghiệm để chèn PASS.

## Xác minh ngữ nghĩa và điều kiện kết thúc

Việc phê duyệt toàn bộ mạng đường/rẽ là yêu cầu mạnh hơn bài toán cấu trúc trên đồ thị được khai báo. R19 không giả định ground truth; để đi vào formal, mô tả rõ quy tắc phân đoạn, hướng và quay đầu, trình bày đối chứng độ nhạy. Ưu tiên rà soát nguồn PPR, Top-k và nhóm mapping thay đổi; chưa rà soát thì không gọi là đã chứng minh đúng thực địa. Chỉ số tương quan được giới hạn trên cohort ghép và cửa sổ quan sát, công bố phụ thuộc không gian/đoạn dùng chung.

Có thể đóng giai đoạn phát triển khi bộ kiểm thử cùng native smoke tests trên máy đích đạt và workflow chạy đúng phạm vi. Thí nghiệm formal có precision warning vẫn có thể hoàn thành mục tiêu mô tả, nhưng không hỗ trợ kết luận so sánh hiệu năng chính xác hoặc ổn định thấp hơn ngưỡng. Quyết định học thuật cuối cùng thuộc giảng viên hướng dẫn; R19 không cấp chứng nhận điểm số.

## Tài liệu phương pháp tham khảo ngoài PDF

1. NIST/SEMATECH e-Handbook, §1.3.5.6, Measures of Scale. https://www.itl.nist.gov/div898/handbook/eda/section3/eda356.htm — phân biệt SD với MAD/IQR khi dữ liệu có đuôi/giá trị cực trị.
2. NIST/SEMATECH e-Handbook, §1.3.5.17, Detection of Outliers. https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h.htm — không đơn thuần loại một quan sát nếu chưa xác định nó là dữ liệu sai.
3. Tomas Kalibera, Richard Jones. Quantifying Performance Changes with Effect Size Confidence Intervals. University of Kent, Technical Report 4-12, 2012. https://www.cs.kent.ac.uk/pubs/2012/3233/ — nhiều nguồn biến thiên và bất định trong đánh giá hiệu năng hệ thống.

Đây là cơ sở để trình bày bất định và tổ chức lần lặp; không phải nguồn chứng minh 15% là ngưỡng phổ quát hoặc R19 đã đạt hiệu năng tốt hơn.

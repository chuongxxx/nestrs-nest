# Các package sau Common và Core

Đối chiếu [NestJS v12.6.3](https://github.com/nestjs/nest/tree/b05385b100593e55a5a40c26803675eb701e0b7c/packages) ngày 14/12/2026. Phạm vi là sáu package Rust trong packages. Không chạy bộ test trực tiếp của Common hoặc Core.

| Thứ tự | Package | File TS | Chưa cùng đường dẫn RS | Test đạt |
|---|---|---:|---:|---:|
| 1 | platform-node | 35 | 0 | 17 |
| 1 | websockets | 46 | 37 | 3 |
| 1 | microservices | 149 | 109 | 21 |
| 2 | testing | 13 | 7 | 4 |
| 3 | platform-ws | 4 | 1 | 1 |
| 3 | platform-socket.io | 5 | 3 | 1 |

[Đường dẫn cho từng tệp](adapters-files.csv) và [Kết quả từng test](adapters-runs.csv). Cột đường dẫn không đo số chức năng thiếu. Kiểm kê hàm ban đầu trong functions.csv chưa được làm mới. Testing phụ thuộc Hyper. Hai adapter socket phụ thuộc WebSockets và dùng Testing để kiểm tra tích hợp.

## Các hành vi đã đối chiếu và sửa

| Mã upstream | Mã Rust trong packages | Phạm vi và giới hạn |
|---|---|---|
| platform-node/adapters/configured-request.ts, node-request.ts | platform-node/adapters/configured-request.rs, node-request.rs, node-adapter.rs | compileTrust, firstValue, IP, chuỗi proxy, hostname, protocol, secure, path, query. Mặc định không tin header proxy. Query parser chạy một lần lúc chuẩn bị request thay vì chờ lần đọc đầu. Các thuộc tính bổ sung lấy qua NodeRequest::fromRequest. Chưa xác minh tất cả nhánh định tuyến host và chuyển tiếp TLS. |
| websockets/errors/ws-exception.ts và microservices/exceptions/rpc-exception.ts | websockets/exceptions/ws-exception.rs và microservices/exceptions/rpc-exception.rs | initMessage và getError giữ payload đối tượng, lấy message chuỗi hoặc dùng tên lỗi. |
| microservices/utils/transform-pattern.utils.ts | microservices/utils/transform-pattern.utils.rs | transformPatternToRoute, exceedsPatternLimits, escape, sortKeys, buildRoute, walkPattern. Giới hạn độ sâu, tổng số khóa, độ dài UTF-16, mảng theo chỉ số và số thực. Thứ tự ASCII mô phỏng localeCompare, chưa đối chiếu hết ký tự điều khiển và locale. Tên import helpers cũ vẫn dùng được. |
| testing/testing-module.builder.ts, testing-module.ts | testing/testing-module.builder.rs, testing-module.rs | overrideModule cho static và dynamic, giữ vị trí và ưu tiên lần cuối. Thêm cấu hình instrument, thuật toán ID và adapter Node mặc định. Chưa đối chiếu override lặp với forward reference. |
| testing/services/capturing-logger.service.ts, testing-logger.service.ts | testing/services/capturing-logger.service.rs, testing-logger.service.rs | Lọc level, context, message, params, predicate, snapshot, giới hạn 50 dòng chẩn đoán. Predicate chạy sau khi nhả khóa. Dùng predicate cho regex. LogSink bootstrap chỉ chuyển chuỗi và tiền tố WARN, không khôi phục đầy đủ Error JS. |
| platform-ws/adapters/ws-adapter.ts | platform-ws/adapters/ws-adapter.rs | Bỏ qua frame lỗi và event lạ, tiếp tục xử lý event hợp lệ trên cùng kết nối. |
| platform-socket.io/adapters/io-adapter.ts | platform-socket.io/adapters/io-adapter.rs | Ưu tiên phát event khi giá trị JSON có event là chuỗi khác rỗng. Kiểm tra cả ACK và data bằng false. |

## Kiểm tra bổ sung theo hành vi

| Hành vi | Bằng chứng trong lượt cuối |
|---|---|
| MulterModule.register và registerAsync qua imports, token cấu hình, giới hạn, bộ lọc | upload_registration_local_override_and_filter_reach_http chạy hai ứng dụng. Route nâng fileSize từ 3 lên 5 byte vẫn giữ giới hạn một file. File bị loại không tới selector lưu trữ của interceptor. Mảng tags[3], tags[1], user[ids][1000] được nén theo chỉ số. |
| Hàm phân biệt kiểu body và trạng thái lỗi verify | request_type_distinguishes_absent_body_and_suffixes kiểm tra không có body, vendor JSON, mã 403 và cờ expose. Chưa nối verify vào parser trên đường truyền. |
| getLiteralPrefix, hasTextDecodedByRouter, getDecodedForms | literal_prefix_and_optional_segment_decoding kiểm tra nhóm tùy chọn, wildcard, escape và ký tự dành riêng. |
| NodeResponse.redirect, send, sendFile, onClose | manual_redirect_negotiates_and_commits_once, text_response_preserves_explicit_charset, manual_file_head_ranges_and_request_cleanup kiểm tra thương lượng theo Accept, HEAD, GET Range, thư mục, đường dẫn ra ngoài root, 404 và callback đúng một lần. Đây là API phản hồi thủ công. |
| toWritableChunks | invalid_late_chunk_cancels_the_original_source kiểm tra chuỗi, byte và hủy khi gặp boolean sau hai lần đọc hợp lệ. |
| WS và Socket.IO | shares_http_listener_and_dispatches_websocket_events và routes_engine_io_frames_and_acknowledgements gửi mỗi kết nối bốn tin, giới hạn hai tác vụ. Hai handler phải gặp nhau tại barrier trước khi trả về. Kiểm tra độc lập từng ACK và không yêu cầu thứ tự trả lời. WS thay parser đang chạy, bỏ qua frame, phục hồi sau panic. |
| TCP | tcp_matches_exact_before_normalizing_json_strings thử tên 1.0 trước khi chuẩn hóa JSON. idle_resets_but_frame_deadline_does_not kiểm tra timeout giữa hai lần nhận và hạn toàn gói. send_limit_counts_bytes_and_drain_tracks_progress kiểm tra độ dài UTF-16, giới hạn byte gửi và tiến độ ghi. |
| DI WebSocket | subscribeScopedMessage dùng chung instance cho các tin đồng thời trên một kết nối. Hai kết nối có cùng tên vẫn tách biệt. Kiểm tra guard, lỗi có kiểu, hủy instance sau disconnect và từ chối sử dụng lại. |
| DI RPC | addScopedHandler tạo RequestContextHost cho từng gói TCP. Kiểm tra REQUEST, loại context của guard và vòng đời hai instance. |
| Ngoại lệ | Hai adapter gọi chung BaseWsExceptionFilter. Chỉ gửi lại một lần khi phần cause do bộ lọc tạo ra. Kiểm tra ẩn dữ liệu và giữ nguyên lỗi dạng object. |
| Gói RPC | Giữ null và phân biệt payload ngoài Nest chứa thêm trường nghiệp vụ. Kiểm tra dữ liệu kênh dạng văn bản và gói chỉ có data. |
| Gateway | WS và Socket.IO quét provider theo module. Kiểm tra socket thật qua WS với WebSocketGateway, SubscribeMessage, MessageBody theo thuộc tính, ConnectedSocket và guard DI theo kết nối. |
| Pipe và upload | Hai request RPC đồng thời nhận dữ liệu sau khi pipe biến đổi, REQUEST giữ dữ liệu ban đầu. HTTP kiểm tra removeFile lúc đóng phản hồi khi pipe từ chối và không gọi khi thành công. |
| Backpressure | Stream TCP qua hàng đợi một phần tử truyền đủ 128 giá trị cho client đọc chậm. Hàng đợi đầy tạm dừng đọc cả kết nối đến khi có chỗ hoặc hết hạn. |
| Kafka | Thử header lặp, phân biệt dữ liệu nghiệp vụ với record, giữ chuỗi số, kiểm tra giới hạn. Broker thật kiểm tra hai request, Unicode, null, metadata và event. Chỉ thử lại truy vấn leader trước khi publish. |

## Còn mở

Đã kiểm tra SHA-256 với 252 file TypeScript của bản nguồn cục bộ. 95 file có đối ứng cùng đường dẫn và 157 file chưa có. Đây là thống kê đường dẫn. Một số chức năng đã gộp trong file khác. Đối chiếu hành vi toàn bộ 1.309 khai báo của sáu package vẫn chưa hoàn tất.

- Platform Node có 35/35 đường dẫn. Chưa xác minh đầy đủ parser tùy chỉnh, nhiều MulterModule với cấu hình khác nhau trong cùng app, hay tích hợp view engine. Bộ lọc route không thể ngăn lưu trước đó nếu ứng dụng đã bật lưu multipart ở tầng transport. Rust giữ mặc định giới hạn số file và byte của Core.
- WebSockets và RPC còn cần rà lifecycle của gateway, controller RPC, durable scope và interceptor tùy chỉnh. RPC còn cần đăng ký handler tường minh. Kafka biểu diễn binary bằng mảng byte JSON, metadata chuỗi không giữ nhiều giá trị cùng khóa. Chưa kiểm tra đầy đủ backpressure và drain. TCP chặn theo số byte của một frame chờ gửi, chưa đo tổng bộ đệm socket giống Node.js. Hai adapter dùng maxConcurrentMessages, mặc định 1000. Khi đặt giới hạn 1, từng kết nối chạy tuần tự.
- Struct literal cũ khởi tạo WsAdapterOptions, IoAdapterOptions hoặc JsonSocketOptions cần bổ sung trường mới hoặc dùng ..Default::default(). Không sửa metadata phát hành crate.

Cargo trên Windows bật TLS Hyper, gRPC, MQTT, NATS, Redis, RabbitMQ và Kafka. 42 test qua trong lượt gộp. Chạy thêm 5 test ignored với Docker localhost (Mosquitto 2, NATS 2.11, Redis 8, RabbitMQ 4, Apache Kafka 4.0.1). Kafka lỗi lần đầu khi partition chưa có leader. Sau khi sửa, đã chạy lại test Kafka, scoped_rpc, scoped_gateway và ws liên quan. Tổng 47 test khác nhau đạt. Chưa xác minh riêng Common và Core.

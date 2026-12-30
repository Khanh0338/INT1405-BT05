# Lab 5: Mô phỏng Two-Phase Commit

## Đề (slide 2PC Simulator)
1 coordinator + 3 participant là socket server; ghi WAL bền; tiêm lỗi vote ABORT và khôi phục sau reboot.

## Chạy
`python main.py` (WAL nằm trong thư mục `wal/`)

## Máy trạng thái
    Coordinator: INIT -> START_2PC (WAIT) -> GLOBAL_COMMIT | GLOBAL_ABORT
    Participant: INIT -> VOTE_COMMIT (READY, giữ khoá) -> COMMIT | ABORT
                 INIT -> VOTE_ABORT

## Nguyên tắc
- Ghi log và fsync **trước** khi gửi thông điệp.
- Điểm quyết định là lúc coordinator ghi GLOBAL_*.
- Participant ở READY không được tự quyết: khôi phục thì hỏi coordinator.
- Coordinator khôi phục thấy START_2PC mà chưa có quyết định thì ABORT (presumed abort).

## Kịch bản
| Tx | Lỗi | Kết quả |
|---|---|---|
| 101 | P3 xung đột khoá | ABORT |
| 102 | không | COMMIT |
| 103 | P2 sập trước khi nhận quyết định | P2 khởi động lại, COMMIT từ log |
| 104 | P1 vote ABORT rồi reboot | ABORT, không còn khoá |
| 105 | coordinator sập sau phase 1 | participant bị chặn, sau đó ABORT |

## Giới hạn
2PC là giao thức blocking (Tx 105). Coordinator sập được mô phỏng bằng cách dừng giữa hai pha rồi chạy thủ tục
khôi phục, không kill tiến trình. Không gửi lại quyết định theo chu kỳ; participant tự hỏi khi khởi động.

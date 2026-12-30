# Bài tập 05: Two-Phase Commit (2PC) Simulator

## A. Thông tin chung

- **Trường:** Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Khoa:** Công nghệ Thông tin 2
- **Môn học phần:** INT1405 - Hệ thống Phân tán
- **Mã sinh viên:** N23DCCN097
- **Họ và tên:** Dương Quốc Khánh
- **Email trường:** n23dccn097@student.ptithcm.edu.vn

## B. Mô tả bài tập

Bài tập cuối **bài giảng 5** (nhóm bài tính điểm giữa kỳ).

**Ngôn ngữ / công nghệ yêu cầu:** Python, Java, or Go (Sockets + WAL)

**Yêu cầu:** 1 Coordinator + 3 Participant socket servers with synchronous Write-Ahead Logging (WAL) and abort/reboot recovery.

**Sản phẩm cần nộp:** Coordinator & participant code, WAL log files, failure injection trace, design report.

**Tiêu chí chấm:**

- 2PC Protocol & State Machines (40%): Correct VOTE_REQUEST, GLOBAL_COMMIT, and GLOBAL_ABORT state transitions.
- Stable Storage Write-Ahead Logging (30%): Synchronous append of state transitions to local WAL files before sending.
- Failure Injection & Log Recovery Test (20%): Simulates participant VOTE_ABORT and crash/reboot WAL recovery.
- Design Report & Documentation (10%): Well-structured documentation explaining blocking limits and recovery.

Thiết kế và giải thích chi tiết: [BAO_CAO.md](BAO_CAO.md)

## Cài đặt và chạy

Cần Python 3.10 trở lên.

Không cần cài thư viện ngoài.

```bash
python main.py
```

Chương trình không cần dữ liệu đầu vào; dữ liệu mẫu được tạo sẵn trong mã. Kết quả mẫu: [output.log](output.log). File WAL mẫu: thư mục `wal/`.

## Ảnh chụp màn hình

![Kết quả 1](images/ket-qua.png)
![Kết quả 2](images/Ket-qua2.png)
![Kết quả 3](images/ket-qua3.png)

# UI – Đợt 1 (tạo phòng / tham gia phòng)

Chỉ làm phần UI cho Đợt 1 theo file Word nhóm. Viết bằng Tkinter (có sẵn trong Python, không cần cài thêm gì).

## Files
- `ui.py`: module UI (Home, Create room, Join room, Room screen).
- `mock_backend.py`: Meeting Manager **giả**, chỉ để chạy thử UI (lưu phòng vào file JSON trong thư mục temp, chưa phải Firebase).
- `nat_traversal.py`: STUN query (có sẵn trong repo), demo dùng khi chạy với `--stun`.
- `run_demo.bat`: chạy demo trên Windows bằng double-click.

## Chạy thử
Yêu cầu: Python 3.8+ (Tkinter có sẵn khi cài Python trên Windows/macOS; Ubuntu cần `sudo apt install python3-tk`).

- Windows: double-click `run_demo.bat`
- Hoặc mở terminal trong thư mục repo:
```
python ui.py --demo          # public IP giả
python ui.py --demo --stun   # lấy public IP thật bằng query_stun() trong nat_traversal.py
```
Mở 2–3 cửa sổ (2–3 terminal) trên cùng máy: một cửa sổ tạo phòng, các cửa sổ khác nhập Room ID để tham gia. Người tạo phòng sẽ thấy thông báo khi có người mới vào.

## UI bám theo yêu cầu trong file Word
| Yêu cầu | Trên UI |
|---|---|
| Nút tạo phòng họp mới | Home → "Create new meeting" |
| Nhập tiêu đề + tên rồi ấn tạo phòng | Create form → "Create room" |
| Tạo thành công: hiện tiêu đề, tên, publicIP:port, privateIP:port, mã ID | Room screen (bảng participants + Meeting information) |
| Tạo lỗi: báo có vấn đề + hiện thông tin đang có trên Signaling Server | Room screen, dòng lỗi màu đỏ + dữ liệu đang có |
| Nhập mã ID + tên rồi ấn tham gia | Join form → "Join room" |
| Phòng không tồn tại / phòng đã đủ 5 người | Thông báo lỗi màu đỏ trên Join form |
| Người tạo phòng được báo có người mới và thông tin người đó | Thêm dòng vào bảng + dòng trong Notifications |
| Người tham gia thấy những người đang trong phòng và thông tin của họ | Bảng participants + Notifications |

## Interface UI cần từ Meeting Manager
(Đầy đủ trong docstring đầu `ui.py`.)
- `createMeeting(title, name)` → dict `{ok, error, room, self_name}`
- `joinMeeting(room_id, name)` → cùng dạng; `error` = `"ROOM_NOT_FOUND"` hoặc `"ROOM_FULL"` hoặc chuỗi lỗi khác
- `set_participant_joined_listener(callback)`: gọi `callback(peer)` khi Signaling Server báo có người mới. Gọi từ thread nào cũng được.

`room = {room_id, title, participants: [{name, public_addr, private_addr, is_host}]}`

UI gọi Meeting Manager ở thread riêng, nên STUN/Firebase có chậm thì cửa sổ cũng không bị treo.

Khi Meeting Manager thật xong, chỉ cần: `MeetingApp(MeetingManager()).mainloop()`.

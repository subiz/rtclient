# rtclient

Library để các service bắn event cho `realtime`. Nó giữ trong RAM danh sách topic đang có client nghe, và bỏ event không có ai nghe trước khi gửi.

```go
import "github.com/subiz/rtclient"

topics := []string{"user_info_updated.account.acc123.user.us135"}

// Phần lớn event: gom lại, trễ tối đa khoảng 500 ms, tự gửi lại khi lỗi
rtclient.Push(topics, event)

// Tin nhắn, đang gõ, cuộc gọi: gửi ngay, chờ tối đa 2 giây
err := rtclient.Fire(topics, event)
```

Không cần khởi tạo. Mỗi loại event chỉ nên dùng một trong hai hàm, vì hai hàm không giữ thứ tự với nhau. `event.AccountId` nên có sẵn; nếu thiếu thì lấy từ topic đầu tiên.

## Biến môi trường

| Biến | Ý nghĩa |
| --- | --- |
| `SHARD` | số shard của service, mặc định 1 |
| `REALTIME_SERVICE` | địa chỉ `realtime`, mặc định `realtime:21821` |
| `RTCLIENT_DRY_RUN=1` | chạy thử: vẫn gửi tất cả, chỉ đếm event đáng lẽ bỏ và hỏi `IsSubscribed` xem bỏ có đúng không |
| `RTCLIENT_MANUAL_CLOSE=1` | không tự bắt SIGTERM |

Pod phải nhận được kết nối từ `realtime` ở cổng `24222`.

## Tắt service

Khi nhận SIGTERM, library gửi nốt event đang gom rồi cho process thoát. Service tự xử lý SIGTERM thì đặt `RTCLIENT_MANUAL_CLOSE=1` và gọi `rtclient.Close()` ở cuối đoạn shutdown.

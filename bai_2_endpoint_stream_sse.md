# Bài 2: Đọc hiểu & Dò lỗi — Endpoint Stream “giả SSE”

## 1. Phân tích nguyên nhân lỗi cốt lõi (Blocking thay vì Streaming)
Lỗi ở đoạn mã nằm ở việc thiếu cấu hình `produces = MediaType.TEXT_EVENT_STREAM_VALUE` trong annotation `@GetMapping`.
*   Theo mặc định, khi không chỉ định `produces`, Spring MVC/WebFlux sẽ ngầm định trả về định dạng `application/json` (hoặc plain text).
*   Khi Spring thấy kiểu trả về là `Flux<String>` với HTTP Content-Type thông thường, nó sẽ thu thập (buffer) **tất cả** các phần tử được phát ra từ `Flux` cho đến khi luồng kết thúc (nhận tín hiệu `onComplete()`). Sau đó, nó mới gộp tất cả lại thành một JSON array hoặc một chuỗi dài rồi gửi trả về cho Client trong một lần duy nhất. Điều này vô tình biến luồng bất đồng bộ thành một luồng chặn (blocking) 20 giây.

## 2. Giải trình kỹ thuật về cơ chế Server-Sent Events (SSE) của WebFlux
Server-Sent Events (SSE) là một tiêu chuẩn HTML5 cho phép server đẩy (push) dữ liệu liên tục về phía client thông qua một kết nối HTTP duy nhất.
*   Trong Spring WebFlux, để kích hoạt SSE, ta phải khai báo Header `Content-Type: text/event-stream`.
*   Khi WebFlux nhận diện MediaType này, nó thay đổi hành vi xử lý `Flux`: Mỗi khi `Flux` phát ra (emit) một phần tử (chunk), WebFlux sẽ ngay lập tức *flush* (đẩy) phần tử đó qua kết nối mạng (TCP socket) xuống client. Dữ liệu được đóng gói theo chuẩn SSE: bắt đầu bằng `data: ` và kết thúc bằng `\n\n`. Nhờ đó, client nhận được từng chữ ngay khi AI sinh ra (streaming) thay vì phải chờ đợi.

## 3. Mã nguồn Java Controller tối ưu hóa (Đã sửa lỗi)

```java
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class ChatController {

    private final ChatModel chatModel;

    public ChatController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    // THÊM produces = MediaType.TEXT_EVENT_STREAM_VALUE BẮT BUỘC
    @GetMapping(value = "/api/v1/ai/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> getStreamResponse(@RequestParam String message) {
        return chatModel.stream(new Prompt(message))
                .map(response -> {
                    // Tránh lỗi NullPointerException khi chunk trả về bị null
                    String text = response.getResult().getOutput().getText();
                    return text != null ? text : "";
                })
                .filter(text -> !text.isEmpty()); // Lọc bỏ các chunk rỗng để giảm overhead mạng
    }
}
```

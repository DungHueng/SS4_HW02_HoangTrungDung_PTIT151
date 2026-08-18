# Bài 2: Đọc hiểu và dò lỗi — Endpoint Stream “giả SSE”

## 1. Đoạn mã ban đầu

@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}

## 2. Nguyên nhân cốt lõi

### 2.1. Endpoint chưa khai báo giao thức SSE

`Flux<String>` chỉ thể hiện rằng thân phản hồi là một `Publisher` phát nhiều phần tử. Nó **không tự động tuyên bố phản hồi là SSE**. Mapping ban đầu thiếu:

produces = MediaType.TEXT_EVENT_STREAM_VALUE

Nếu `Content-Type` không phải `text/event-stream`, client hoặc tầng trung gian có thể coi phản hồi như văn bản HTTP thông thường, gom/buffer dữ liệu và chỉ hiển thị sau khi stream hoàn tất.

### 2.2. Ứng dụng phải thực sự chạy bằng WebFlux

Cần có `spring-boot-starter-webflux`. Nếu dự án đồng thời chứa cả `spring-boot-starter-web` và `spring-boot-starter-webflux`, Spring Boot mặc định tự cấu hình Spring MVC thay vì WebFlux. Do đó cần bỏ `starter-web` nếu không cần, hoặc chủ động ép loại ứng dụng thành reactive.

<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-webflux</artifactId>
</dependency>

Không nên đồng thời thêm dependency sau cho bài WebFlux này:

<artifactId>spring-boot-starter-web</artifactId>

Trong trường hợp bắt buộc phải giữ cả hai starter:

SpringApplication application = new SpringApplication(Application.class);
application.setWebApplicationType(WebApplicationType.REACTIVE);
application.run(args);

### 2.3. Không được gom stream ở bất kỳ lớp nào

Các thao tác sau biến luồng thành phản hồi chặn hoặc chỉ phát một kết quả cuối:

.collectList().block();
.reduce("", String::concat).block();
.blockLast();

Đoạn mã trong đề chưa gọi các hàm trên, nhưng cần kiểm tra service/advisor/proxy khác trong dự án để chắc chắn không có bước gom dữ liệu trước khi trả về Controller.

### 2.4. Model/provider phải hỗ trợ streaming

`ChatModel.stream(Prompt)` trả về `Flux<ChatResponse>`, nhưng provider/model cấu hình bên dưới cũng phải hỗ trợ streaming. Nếu provider chỉ trả toàn bộ kết quả trong một `ChatResponse`, Controller không thể tự tách thành các token thật.

### Kết luận lỗi chính

Lỗi trực tiếp nhìn thấy trong Controller là **thiếu `produces = MediaType.TEXT_EVENT_STREAM_VALUE`**. Các điều kiện WebFlux, model hỗ trợ stream và không có `.block()` là những điều kiện bắt buộc cần kiểm tra thêm.

## 3. Cơ chế truyền dữ liệu SSE trong Spring WebFlux

1. Client gửi một HTTP GET và yêu cầu `Accept: text/event-stream`.
2. Controller trả về ngay một `Flux`, không chờ LLM hoàn thành toàn bộ câu trả lời.
3. WebFlux đăng ký (`subscribe`) vào `Flux` này.
4. Mỗi khi provider phát một `ChatResponse`, phép `map` biến phần delta thành một `ServerSentEvent<String>`.
5. Bộ mã hóa SSE ghi từng sự kiện theo khung dạng `event: ...`, `data: ...`, sau đó là một dòng trống.
6. HTTP connection tiếp tục mở; từng sự kiện được flush tới client khi xuất hiện.
7. Khi `Flux` hoàn tất, server đóng luồng. Nếu client ngắt kết nối, tín hiệu cancel được truyền ngược lên pipeline.

Ví dụ khung dữ liệu trên đường truyền:

event: token
data: Xin

event: token
data: chào

event: done
data: [DONE]

Reactive Streams còn cung cấp backpressure: phía nhận có thể kiểm soát tốc độ yêu cầu phần tử. Tuy nhiên, khả năng backpressure thực tế còn phụ thuộc SDK của provider LLM.

## 4. Controller đã sửa và tối ưu

package vn.rikke.demo.ai;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/ai")
public class AiStreamController {

    private final ChatModel chatModel;

    public AiStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
            value = "/stream",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> getStreamResponse(
            @RequestParam String message) {

        if (message == null || message.isBlank()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Query parameter 'message' must not be blank");
        }

        Flux<ServerSentEvent<String>> tokenEvents = chatModel
                .stream(new Prompt(message.trim()))
                .map(response -> {
                    if (response.getResult() == null
                            || response.getResult().getOutput() == null
                            || response.getResult().getOutput().getText() == null) {
                        return "";
                    }
                    return response.getResult().getOutput().getText();
                })
                .filter(text -> !text.isEmpty())
                .map(text -> ServerSentEvent.<String>builder(text)
                        .event("token")
                        .build());

        return tokenEvents
                .concatWithValues(ServerSentEvent.<String>builder("[DONE]")
                        .event("done")
                        .build())
                .onErrorResume(exception -> Flux.just(
                        ServerSentEvent.<String>builder(
                                        "Không thể hoàn thành câu trả lời")
                                .event("error")
                                .build()));
    }
}

### Tại sao dùng `ServerSentEvent<String>`?

WebFlux cho phép trả trực tiếp `Flux<String>` nếu mapping đã khai báo `text/event-stream`. Tuy nhiên, wrapper `ServerSentEvent` rõ nghĩa hơn và cho phép đặt `event`, `id`, `retry` hoặc comment. Bộ mã hóa của WebFlux cũng chịu trách nhiệm định dạng đúng các dòng `data:` khi nội dung chứa ký tự xuống dòng.

Trong hệ thống thật, không nên gửi nội dung chi tiết của exception ra client vì có thể làm lộ thông tin nội bộ. Có thể ghi exception vào server log và chỉ phát một thông báo chung như ví dụ trên.

## 5. Kiểm thử endpoint

### Kiểm thử bằng `curl`

Tùy chọn `-N` tắt buffer đầu ra của chính `curl`:

curl -N \
  -H "Accept: text/event-stream" \
  "http://localhost:8080/api/v1/ai/stream?message=Quy%20trinh%20thong%20quan%20la%20gi"

Kết quả phải xuất hiện dần:

event:token
data:Quy

event:token
data: trình

event:token
data: thông quan

event:done
data:[DONE]

### Kiểm thử bằng trình duyệt

Vì Controller đặt tên sự kiện là `token`, client cần đăng ký đúng tên thay vì chỉ dùng `onmessage`:

const source = new EventSource(
  "/api/v1/ai/stream?message=" + encodeURIComponent("Quy trình thông quan là gì?")
);

source.addEventListener("token", (event) => {
  document.querySelector("#answer").textContent += event.data;
});

source.addEventListener("done", () => source.close());

source.addEventListener("error", (event) => {
  console.error("SSE error", event);
  source.close();
});

## 6. Checklist nếu vẫn bị dồn thành một cục

- Response header phải có `Content-Type: text/event-stream`.
- Dự án phải chạy WebFlux, không vô tình được auto-configure thành MVC.
- Không có `.block()`, `collectList()` hoặc `reduce()` trên đường trả response.
- Model/provider phải hỗ trợ streaming thật.
- Client phải đọc stream; khi dùng `curl` cần `-N`.
- Reverse proxy/CDN không được buffer response SSE. Ví dụ với Nginx thường cần `proxy_buffering off` cho location này.
- Không bật middleware nén/buffer không phù hợp cho endpoint stream.
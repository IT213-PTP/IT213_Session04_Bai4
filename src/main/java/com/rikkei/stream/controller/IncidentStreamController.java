package com.rikkei.stream.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

/**
 * WebFlux REST Controller cung cấp API Server-Sent Events (SSE) cho Logistics AI Incident Analysis.
 * Đã được tích hợp:
 * - Dynamic ChatOptions (temperature, maxTokens cấp request).
 * - Produces MediaType.TEXT_EVENT_STREAM_VALUE.
 * - Header X-Accel-Buffering: no chống Nginx reverse proxy buffering.
 */
@RestController
@RequestMapping("/api/v1/incident")
public class IncidentStreamController {

    private static final Logger log = LoggerFactory.getLogger(IncidentStreamController.class);
    private final ChatModel chatModel;

    @Autowired
    public IncidentStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint SSE Streaming phản hồi từ AI theo thời gian thực.
     * @param rawMessage Tin nhắn sự cố thô từ tài xế
     * @param temp Tham số temperature điều chỉnh độ sáng tạo (Mặc định: 0.5)
     * @param maxTokens Giới hạn số lượng token tối đa (Mặc định: 1000)
     * @param response ServerHttpResponse dùng để thiết lập HTTP Headers cấp thấp
     * @return Flux<String> luồng SSE token phản hồi
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamIncidentAnalysis(
            @RequestParam String rawMessage,
            @RequestParam(defaultValue = "0.5") Double temp,
            @RequestParam(defaultValue = "1000") Integer maxTokens,
            ServerHttpResponse response
    ) {
        log.info("[SSE STREAM REQUEST] Nhận request stream. Temp: {}, MaxTokens: {}, Message: '{}'", 
                temp, maxTokens, rawMessage);

        // 1. Thêm Header X-Accel-Buffering: no ngăn Nginx đệm dữ liệu stream
        HttpHeaders headers = response.getHeaders();
        headers.set("X-Accel-Buffering", "no");
        headers.set(HttpHeaders.CACHE_CONTROL, "no-cache, no-transform");
        headers.set(HttpHeaders.CONNECTION, "keep-alive");

        // 2. Cấu hình Dynamic ChatOptions cấp request
        OpenAiChatOptions dynamicOptions = OpenAiChatOptions.builder()
                .withTemperature(temp)
                .withMaxTokens(maxTokens)
                .build();

        String promptText = """
                Bạn là Chuyên gia Phân tích Sự cố Logistics (AI Incident Analyst).
                Hãy phân tích tin nhắn sự cố sau và đề xuất phương án giải quyết khẩn cấp:
                ---
                %s
                ---
                """.formatted(rawMessage);

        Prompt prompt = new Prompt(promptText, dynamicOptions);

        // 3. Thực thi stream phản ứng qua Reactive ChatModel
        return chatModel.stream(prompt)
                .map(chatResponse -> {
                    String content = chatResponse.getResult().getOutput().getContent();
                    return content != null ? content : "";
                })
                .doOnSubscribe(subscription -> log.info("[SSE STREAM] Khách hàng đã kết nối luồng SSE stream thành công."))
                .doOnComplete(() -> log.info("[SSE STREAM COMPLETED] Đã truyền xong toàn bộ luồng token về client."))
                .doOnError(throwable -> log.error("[SSE STREAM ERROR] Lỗi trong quá trình stream token: {}", throwable.getMessage(), throwable));
    }
}

package com.rikkei.stream.runner;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.time.Duration;

@Component
public class StreamDemoRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(StreamDemoRunner.class);

    @Override
    public void run(String... args) {
        log.info("=================================================================");
        log.info("DEMO STREAMING REACTIVE FLUX WEBFLUX (SERVER-SENT EVENTS - SSE)");
        log.info("=================================================================");

        // Giả lập luồng token phản hồi từ AI theo thời gian thực (Non-blocking Reactive Stream)
        Flux<String> simulatedStream = Flux.just(
                "data: [BÁO CÁO SỰ CỐ LOGISTICS]\n\n",
                "data: 1. Loại sự cố: Hỏng hóc xe rơ-moóc.\n\n",
                "data: 2. Vị trí: Đèo Cả, Phú Yên (Km 1358).\n\n",
                "data: 3. Đề xuất: Điều xe cứu hộ cứu nạn số #04 từ trạm Quy Nhơn.\n\n",
                "data: 4. Ước tính thời gian xử lý: 45 phút.\n\n"
        ).delayElements(Duration.ofMillis(300));

        simulatedStream
                .doOnSubscribe(s -> log.info("[CLIENT CONNECTED] Khởi tạo kết nối SSE Stream với Client."))
                .doOnNext(token -> log.info("[SSE TOKEN EMITTED] Emitting token chunk: {}", token.trim()))
                .doOnComplete(() -> {
                    log.info("[SSE STREAM FINISHED] Kết thúc truyền dữ liệu SSE thành công.");
                    log.info("=================================================================");
                })
                .subscribe();
    }
}

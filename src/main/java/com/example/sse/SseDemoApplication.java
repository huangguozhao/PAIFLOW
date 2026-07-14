package com.example.sse;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@SpringBootApplication
@RestController
public class SseDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(SseDemoApplication.class, args);
    }

    /** 允许跨域（开发时前端 file:// 或 localhost:3000 都能访问） */
    @Bean
    public WebMvcConfigurer corsConfigurer() {
        return new WebMvcConfigurer() {
            @Override
            public void addCorsMappings(CorsRegistry registry) {
                registry.addMapping("/**")
                        .allowedOrigins("*")
                        .allowedMethods("*");
            }
        };
    }

    /**
     * SSE 接口 —— 返回类型必须是 SseEmitter，produces 必须是 text/event-stream
     *
     * 前端访问: POST http://localhost:8080/chat
     * 返回: SSE 流，每 200ms 推送一个字，模拟打字机效果
     */
    @PostMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chat(@RequestBody ChatRequest request) {

        // 1. 创建 SseEmitter，设置超时时间（毫秒）
        SseEmitter emitter = new SseEmitter(60_000L);

        // 2. 用线程池异步执行（避免阻塞 Servlet 线程）
        ExecutorService executor = Executors.newSingleThreadExecutor();
        executor.execute(() -> {
            try {
                // 模拟 LLM 返回的流式文本（逐字推送，打字机效果）
                String text = "Java 是一门面向对象的编程语言，由 Sun Microsystems 的 James Gosling 于 1995 年开发。"
                    + "它的设计理念是「一次编写，到处运行」（Write Once, Run Anywhere），这得益于 Java 虚拟机（JVM）的跨平台特性。"
                    + "Java 的主要特点包括：面向对象、平台无关、自动垃圾回收、强类型、丰富的生态系统。"
                    + "目前 Java 最新 LTS 版本是 JDK 21，引入了虚拟线程、模式匹配、Record 类等新特性。"
                    + "Java 广泛应用于企业级后端、Android 开发、大数据处理和金融系统，是全球使用最广泛的编程语言之一。";

                for (int i = 0; i < text.length(); i++) {
                    String ch = String.valueOf(text.charAt(i));
                    // 转义 JSON 特殊字符
                    if (ch.equals("\"")) ch = "\\\"";
                    if (ch.equals("\n")) ch = "\\n";

                    String json = String.format(
                        "{\"content\": \"%s\", \"index\": %d, \"total\": %d}",
                        ch, i + 1, text.length()
                    );

                    emitter.send(SseEmitter.event()
                            .name("message")
                            .data(json));

                    Thread.sleep(50); // 每个字 50ms，接近真实 LLM 速度
                }

                // 5. 发送结束标志
                String endJson = "{\"done\": true}";
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data(endJson));

                // 6. 关闭流（必须调用，否则前端一直等待）
                emitter.complete();

            } catch (IOException e) {
                // 客户端断开连接时会触发这里
                emitter.completeWithError(e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                emitter.completeWithError(e);
            } finally {
                executor.shutdown();
            }
        });

        // 7. 注册超时和错误回调
        emitter.onTimeout(() -> {
            System.out.println("SSE 连接超时");
            emitter.complete();
        });

        emitter.onError(e -> {
            System.out.println("SSE 连接错误: " + e.getMessage());
        });

        // 8. 立即返回 emitter（不阻塞！Spring 会保持 HTTP 连接打开）
        return emitter;
    }

    static class ChatRequest {
        public String message;
    }
}

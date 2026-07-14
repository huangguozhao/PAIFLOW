package com.example.sse;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@RestController
public class DeepSeekController {

    private static final String DEEPSEEK_URL = "https://api.deepseek.com/chat/completions";
    private static final String API_KEY = "sk-69cafe0ce4824047b18802f54c21861d";

    // OkHttp 客户端（复用连接，超时 5 分钟等待 LLM 长回复）
    private static final okhttp3.OkHttpClient CLIENT = new okhttp3.OkHttpClient.Builder()
            .connectTimeout(30, TimeUnit.SECONDS)
            .readTimeout(5, TimeUnit.MINUTES)
            .writeTimeout(30, TimeUnit.SECONDS)
            .build();

    /**
     * DeepSeek 聊天接口 —— 核心思路：
     *
     *   前端 ──POST──▶ Java 后端 ──POST──▶ DeepSeek API
     *   前端 ◀─SSE──  Java 后端 ◀─SSE──  DeepSeek API
     *
     * 后端做的事情就是"转发"：
     *   1. 收到前端请求，构建对 DeepSeek 的 HTTP 请求（stream: true）
     *   2. 逐行读取 DeepSeek 返回的 SSE 数据
     *   3. 解析出里面的 token 文字，用 SseEmitter 转发给前端
     */
    @PostMapping(value = "/deepseek", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter deepseek(@RequestBody DeepSeekRequest request) {

        SseEmitter emitter = new SseEmitter(300_000L); // 5 分钟超时

        ExecutorService executor = Executors.newSingleThreadExecutor();
        executor.execute(() -> {
            okhttp3.Response response = null;
            try {
                // ============================================================
                // 1. 构建对 DeepSeek 的请求
                //    关键字段: stream = true（告诉 DeepSeek 用 SSE 流式返回）
                // ============================================================
                JSONObject body = new JSONObject();
                body.put("model", "deepseek-chat");
                body.put("stream", true);

                JSONArray messages = new JSONArray();
                // 支持多轮对话：前端传 messages 数组
                for (ChatMessage msg : request.messages) {
                    JSONObject m = new JSONObject();
                    m.put("role", msg.role);
                    m.put("content", msg.content);
                    messages.add(m);
                }
                body.put("messages", messages);

                okhttp3.RequestBody reqBody = okhttp3.RequestBody.create(
                        body.toJSONString(),
                        okhttp3.MediaType.parse("application/json"));

                okhttp3.Request deepseekReq = new okhttp3.Request.Builder()
                        .url(DEEPSEEK_URL)
                        .header("Authorization", "Bearer " + API_KEY)
                        .header("Content-Type", "application/json")
                        .post(reqBody)
                        .build();

                // ============================================================
                // 2. 发送请求，获取 DeepSeek 的 SSE 流式响应
                // ============================================================
                response = CLIENT.newCall(deepseekReq).execute();

                if (!response.isSuccessful()) {
                    String errBody = response.body() != null ? response.body().string() : "unknown";
                    emitter.send("{\"error\": \"DeepSeek API 返回 " + response.code() + ": " + errBody.replace("\"", "'") + "\"}");
                    emitter.complete();
                    return;
                }

                // ============================================================
                // 3. 逐行读取 SSE 流（DeepSeek 返回的格式）
                //
                //    data: {"id":"...","choices":[{"delta":{"content":"你"}}]}
                //    data: {"id":"...","choices":[{"delta":{"content":"好"}}]}
                //    ...
                //    data: [DONE]
                //
                // ============================================================
                BufferedReader reader = new BufferedReader(
                        new InputStreamReader(response.body().byteStream(), java.nio.charset.StandardCharsets.UTF_8));

                String line;
                while ((line = reader.readLine()) != null) {
                    // 跳过空行（SSE 协议用空行分隔消息）
                    if (line.isBlank()) continue;

                    // DeepSeek 结束标志
                    if (line.equals("data: [DONE]")) break;

                    // 去掉 "data: " 前缀，解析 JSON
                    if (!line.startsWith("data: ")) continue;
                    String jsonStr = line.substring(6);

                    try {
                        JSONObject chunk = JSON.parseObject(jsonStr);
                        JSONArray choices = chunk.getJSONArray("choices");
                        if (choices == null || choices.isEmpty()) continue;

                        JSONObject delta = choices.getJSONObject(0).getJSONObject("delta");
                        if (delta == null) continue;

                        String content = delta.getString("content");
                        if (content == null) continue;

                        // ============================================================
                        // 4. 把 DeepSeek 的 token 转发给前端
                        //    前端收到的格式: data: {"content": "你"}\n\n
                        // ============================================================
                        JSONObject toClient = new JSONObject();
                        toClient.put("content", content);
                        emitter.send(SseEmitter.event()
                                .name("message")
                                .data(toClient.toJSONString()));

                    } catch (Exception e) {
                        // 解析失败的行跳过（可能是注释或格式异常）
                        System.err.println("解析 SSE 行失败: " + line);
                    }
                }

                // 5. 发送结束标志
                emitter.send(SseEmitter.event()
                        .name("message")
                        .data("{\"done\": true}"));

                emitter.complete();

            } catch (IOException e) {
                System.err.println("DeepSeek 请求异常: " + e.getMessage());
                try {
                    emitter.send("{\"error\": \"" + e.getMessage().replace("\"", "'") + "\"}");
                    emitter.complete();
                } catch (IOException ignored) {}
            } finally {
                if (response != null) response.close();
                executor.shutdown();
            }
        });

        emitter.onTimeout(() -> {
            System.out.println("DeepSeek SSE 超时");
            emitter.complete();
        });

        return emitter;
    }

    /** 请求体：支持多轮对话 */
    static class DeepSeekRequest {
        public List<ChatMessage> messages;
    }

    static class ChatMessage {
        public String role;    // "system" / "user" / "assistant"
        public String content;
    }
}

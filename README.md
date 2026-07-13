# SSE Demo —— 最简单的 Java SSE 示例

## 运行方式

```bash
cd docs/sse-demo
mvn spring-boot:run
```

然后用浏览器打开 `index.html`，输入消息点发送即可看到打字机效果。

## 文件说明

| 文件 | 作用 |
|------|------|
| `SseDemoApplication.java` | 后端：Spring Boot + SseEmitter，200ms 推一个字 |
| `index.html` | 前端：用 fetch + ReadableStream 消费 SSE 流 |
| `pom.xml` | Maven 依赖（只需 spring-boot-starter-web） |

## 核心流程

```
前端 POST /chat
     │
     ▼
后端返回 SseEmitter（HTTP 连接保持打开）
     │
     ├── data: {"content": "你", "index": 1}\n\n
     ├── data: {"content": "好", "index": 2}\n\n
     ├── ...
     └── data: {"done": true}\n\n   ← 连接关闭

前端每收到一条 data，就拼接到 answer 字符串上，实现打字机效果。
```

## 关键代码对照

### 后端（发送 SSE）

```java
// 创建发射器，60 秒超时
SseEmitter emitter = new SseEmitter(60_000L);

// 异步发送数据（JSON 字符串）
emitter.send(SseEmitter.event()
        .name("message")
        .data("{\"content\": \"你\"}"));

// 发完后关闭
emitter.complete();
```

### 前端（接收 SSE）

```js
// 发起 POST 请求
const response = await fetch('/chat', { method: 'POST', body: ... });

// 逐块读取响应体
const reader = response.body.getReader();
while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    // 解码 → 按 \n\n 分割 → 解析 data: 后面的 JSON
    buffer += decoder.decode(value, { stream: true });
    // ... parse and render
}
```

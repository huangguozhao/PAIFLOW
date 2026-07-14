# SSE 从零到一教程：手把手教你实现打字机效果

本文档记录了从零开始实现 SSE（Server-Sent Events）流式输出的完整过程。
包含后端（Java Spring Boot）和前端（原生 JS）的逐步讲解。

---

## 一、先搞清楚 SSE 是什么

SSE 就是**服务器不关连接，一直往里写数据**。你只需要知道两件事：

1. **后端**：返回 `Content-Type: text/event-stream`，然后不断写 `data: xxx\n\n`
2. **前端**：不断读，每读到一条 `data: xxx` 就处理

后端返回的原始数据长这样：

```
HTTP/1.1 200 OK
Content-Type: text/event-stream

data: {"content":"J"}\n\n
data: {"content":"a"}\n\n
data: {"content":"v"}\n\n
```

`\n\n` 是 SSE 协议规定的**消息分隔符**，两条消息之间用两个换行隔开。

---

## 二、写后端 —— 逐步构建

### 2.1 先写一个普通的 POST 接口

你肯定写过这种：

```java
@PostMapping("/chat")
public String chat(@RequestBody ChatRequest request) {
    return "你好，你说的是：" + request.message;
}
```

这是一次性返回全部结果。现在我们要改成**不一次性返回，而是一直不关连接，慢慢返回**。

### 2.2 把返回类型从 String 改成 SseEmitter

```java
// 改之前：一次返回全部
@PostMapping("/chat")
public String chat(@RequestBody ChatRequest request) {
    return "全部内容";
}

// 改后：返回一个"发射器"，后续慢慢往里发数据
@PostMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public SseEmitter chat(@RequestBody ChatRequest request) {
    SseEmitter emitter = new SseEmitter(60_000L);  // 60秒超时
    return emitter;  // 先直接返回，后面再往里塞数据
}
```

`SseEmitter` 就是一个"管道"，你往里写数据，前端就能收到。
`produces = "text/event-stream"` 告诉浏览器"这是 SSE 流"。

### 2.3 用线程异步发送数据

问题是：`return emitter` 之后，方法就结束了。但我们还想继续发数据怎么办？
**开一个新线程**：

```java
@PostMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public SseEmitter chat(@RequestBody ChatRequest request) {

    SseEmitter emitter = new SseEmitter(60_000L);

    // 开一个新线程，在后台慢慢发数据
    new Thread(() -> {
        // 这里可以慢慢发，不阻塞主线程
    }).start();

    return emitter;  // 主线程立刻返回，HTTP 连接保持打开
}
```

### 2.4 在线程里逐字发送

```java
new Thread(() -> {
    try {
        String text = "Java 是一门面向对象的编程语言...";

        for (int i = 0; i < text.length(); i++) {
            // 取第 i 个字符
            char c = text.charAt(i);

            // 包装成 JSON
            String json = "{\"content\": \"" + c + "\"}";

            // 发送！前端会收到: data: {"content": "J"}\n\n
            emitter.send(json);

            // 等 50ms，模拟 LLM 生成速度
            Thread.sleep(50);
        }

        // 全部发完了，告诉前端"结束了"
        emitter.send("{\"done\": true}");

        // 关闭连接
        emitter.complete();

    } catch (Exception e) {
        emitter.completeWithError(e);
    }
}).start();
```

### 2.5 完整后端代码

```java
@PostMapping(value = "/chat", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public SseEmitter chat(@RequestBody ChatRequest request) {

    // 1. 创建发射器
    SseEmitter emitter = new SseEmitter(60_000L);

    // 2. 开线程异步发送
    new Thread(() -> {
        try {
            String text = "Java 是一门面向对象的编程语言...";

            // 3. 逐字发送
            for (int i = 0; i < text.length(); i++) {
                String json = "{\"content\": \"" + text.charAt(i) + "\"}";
                emitter.send(SseEmitter.event().name("message").data(json));
                Thread.sleep(50);
            }

            // 4. 发送结束标志
            emitter.send(SseEmitter.event()
                    .name("message")
                    .data("{\"done\": true}"));

            // 5. 关闭
            emitter.complete();
        } catch (Exception e) {
            emitter.completeWithError(e);
        }
    }).start();

    // 3. 立刻返回（不阻塞）
    return emitter;
}
```

---

## 三、写前端 —— 消费 SSE

### 3.1 先写一个普通的 fetch 请求

你也肯定写过这种：

```js
const response = await fetch('/chat', {
    method: 'POST',
    body: JSON.stringify({ message: '你好' }),
});
const data = await response.json();  // 一次性拿到全部结果
```

这是等全部数据回来再处理。现在我们要**边收边处理**。

### 3.2 不用 response.json()，改用 response.body.getReader()

```js
const response = await fetch('/chat', { method: 'POST', ... });

// 不用 response.json()（那要等全部完成）
// 改用 getReader() 逐块读取
const reader = response.body.getReader();
```

`response.body` 是一个流（ReadableStream），`getReader()` 拿到一个读取器，
可以一块一块读。

### 3.3 循环读取

```js
while (true) {
    // 读一块（Uint8Array 二进制）
    const { done, value } = await reader.read();

    if (done) break;  // 后端关闭了连接

    // value 是二进制，要解码成文字
    const text = new TextDecoder().decode(value);

    // text 就是后端发的: "data: {\"content\":\"J\"}\n\n"
    console.log(text);
}
```

每次 `reader.read()` 返回一个对象：
- `done`: 布尔值，流是否结束
- `value`: Uint8Array，二进制数据

### 3.4 解析 JSON

后端发的是 `data: {"content":"J"}\n\n`，我们需要：
1. 去掉 `data: ` 前缀
2. 解析 JSON
3. 取出 content

```js
while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    const raw = new TextDecoder().decode(value);
    // raw = "data: {\"content\":\"J\"}\n\n"

    // 去掉 "data: " 前缀
    const jsonStr = raw.replace('data: ', '').trim();
    // jsonStr = "{\"content\":\"J\"}"

    // 解析 JSON
    const data = JSON.parse(jsonStr);
    // data = { content: "J" }

    // 拿到这个字
    const ch = data.content;
}
```

### 3.5 拼接到页面

```js
let answer = '';  // 累积所有文字

// 创建一个 div 显示 bot 回复
const botMsg = document.createElement('div');
botMsg.className = 'msg bot';
messages.appendChild(botMsg);

while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    const raw = new TextDecoder().decode(value);
    const data = JSON.parse(raw.replace('data: ', '').trim());

    if (data.done) break;  // 结束标志

    // 拼接！
    answer += data.content;
    // answer: "J" → "Ja" → "Jav" → "Java" → ...

    // 更新页面
    botMsg.innerHTML = answer;
}
```

每收到一个字，`answer` 就多一个字，页面就更新一次。
用户看到的就是打字机效果。

### 3.6 完整前端代码

```js
async function send() {
    const text = input.value.trim();

    // 1. 显示用户消息
    messages.innerHTML += `<div class="msg user">${text}</div>`;

    // 2. 创建 bot 消息占位
    const botMsg = document.createElement('div');
    botMsg.className = 'msg bot';
    messages.appendChild(botMsg);

    let answer = '';

    // 3. 发请求
    const response = await fetch('/chat', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ message: text }),
    });

    // 4. 逐块读取
    const reader = response.body.getReader();
    const decoder = new TextDecoder();

    while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        const raw = decoder.decode(value);

        // 按 \n\n 分割（一次读取可能包含多条 SSE 消息）
        const lines = raw.split('\n\n');

        for (const line of lines) {
            if (!line.trim() || !line.startsWith('data: ')) continue;

            const data = JSON.parse(line.replace('data: ', ''));

            if (data.done) break;

            // 5. 拼接 + 更新页面
            answer += data.content;
            botMsg.innerHTML = answer;
        }
    }
}
```

---

## 四、前后端怎么连起来

完整的数据流：

```
后端 Java                              前端 JS
──────────                             ──────────

String text = "Java是...";
for (char c : text) {
    emitter.send(c);                   while (true) {
    sleep(50);           ──HTTP──→         const c = await read();
}                                          answer += c;
                                           botMsg.innerHTML = answer;
emitter.send(done);      ──HTTP──→     }
emitter.complete();                        // 结束
```

**后端 for 循环发，前端 while 循环收**，中间是一个不断开的 HTTP 连接。

---

## 五、打字机效果的原理

```
后端 for 循环                    网络 (HTTP 流)               前端 while 循环
─────────────                  ──────────────              ──────────────

text.charAt(0) = "J"    ──→   data: {"content":"J"}   ──→   answer = "J"
  sleep(50ms)                                                    ↓
text.charAt(1) = "a"    ──→   data: {"content":"a"}   ──→   answer = "Ja"
  sleep(50ms)                                                    ↓
text.charAt(2) = "v"    ──→   data: {"content":"v"}   ──→   answer = "Jav"
  sleep(50ms)                                                    ↓
text.charAt(3) = "a"    ──→   data: {"content":"a"}   ──→   answer = "Java"
  sleep(50ms)                                                    ↓
text.charAt(4) = " "    ──→   data: {"content":" "}   ──→   answer = "Java "
  sleep(50ms)                                                    ↓
text.charAt(5) = "是"   ──→   data: {"content":"是"}  ──→   answer = "Java 是"
  ...                                                          ...

                              data: {"done":true}     ──→   结束，移除光标
```

**本质就是：后端把一大段文字拆成一个个字符，通过一个不断开的 HTTP 连接，
一个一个发给前端。前端收到一个就拼一个，页面实时更新。**

没有魔法，就是字符串拼接 + DOM 更新。

---

## 六、连接真实 LLM（DeepSeek）

模拟数据会了，接真实 LLM 只需要把"遍历字符串"换成"调 API"：

### 后端变化

```java
// 改之前：遍历本地字符串
for (int i = 0; i < text.length(); i++) {
    emitter.send(text.charAt(i));
    Thread.sleep(50);
}

// 改后：读取 DeepSeek 的 SSE 流
BufferedReader reader = new BufferedReader(
    new InputStreamReader(response.body().byteStream(), UTF_8));

String line;
while ((line = reader.readLine()) != null) {
    if (line.equals("data: [DONE]")) break;     // DeepSeek 结束标志
    if (!line.startsWith("data: ")) continue;

    String json = line.substring(6);              // 去掉 "data: " 前缀
    JSONObject chunk = JSON.parseObject(json);
    String content = chunk.getJSONArray("choices")
        .getJSONObject(0)
        .getJSONObject("delta")
        .getString("content");                    // 取出 token

    emitter.send("{\"content\": \"" + content + "\"}");  // 转发给前端
}
```

### 前端变化

**完全不用改！** 前端不关心数据是来自本地字符串还是 LLM API，
它只管"收到 JSON → 取 content → 拼接 → 更新页面"。

这就是 SSE 的好处：**前后端解耦，后端随便换数据源，前端不用动。**

---

## 七、完整数据流（接入 DeepSeek 后）

```
用户输入 "你好"
    │
    ▼
前端 fetch POST /deepseek
    │
    ▼
Java 后端收到请求
    │
    ▼
Java 用 OkHttp POST https://api.deepseek.com/chat/completions
请求体: { "model": "deepseek-chat", "stream": true, "messages": [...] }
    │
    ▼
DeepSeek API 返回 SSE 流:
  data: {"choices":[{"delta":{"content":"你"}}]}
  data: {"choices":[{"delta":{"content":"好"}}]}
  data: {"choices":[{"delta":{"content":"！"}}]}
  data: [DONE]
    │
    ▼
Java 逐行读取，解析出 content，通过 SseEmitter 转发给前端:
  data: {"content":"你"}\n\n
  data: {"content":"好"}\n\n
  data: {"content":"！"}\n\n
  data: {"done":true}\n\n
    │
    ▼
前端逐条读取，拼接到 answer，更新页面:
  "你" → "你好" → "你好！"
    │
    ▼
用户看到打字机效果
```

---

## 八、你需要记住的只有 3 件事

| # | 后端 | 前端 |
|---|------|------|
| 1 | 返回 `SseEmitter`，不是 `String` | 用 `response.body.getReader()`，不是 `response.json()` |
| 2 | 开新线程异步发，`emitter.send(json)` | `while` 循环 `reader.read()` |
| 3 | 发完调 `emitter.complete()` 关闭 | `done === true` 时 `break` |

其他都是细节：JSON 格式、错误处理、UI 美化。核心就是这三行。

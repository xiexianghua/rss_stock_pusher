## 项目介绍

这是一个用来定时监控RSS更新，并调用bark推送的web应用，配合IOS端使用可以做到系统级推送。

*   可以为每个订阅设置检查的时间间隔
*   搭配RSShub食用更佳

### 网页预览效果如下：
<img src="image.png" alt="网页预览" width="500">

### 推送效果如下：
<img src="IOS.png" alt="推送效果" width="300">

### Bark key:
<img src="IMG_3570.JPG" alt="Bark key" width="300">

### 可以查看任务日志：
<img src="image-1.png" alt="任务日志" width="600">

## 使用方式如下：

1.  **拉取本仓库：**
    ```bash
    git clone https://github.com/xiexianghua/rss_bark_pusher.git
    cd rss_bark_pusher/
    ```

2.  **编译docker镜像：**
    ```bash
    docker build -t rss-bark-pusher .
    ```

3.  **运行容器：**
    ```bash
    docker run -d --restart always -p 5000:5000 --name my-rss-pusher -v /root/rss_mine:/app/data rss-bark-pusher:latest
    ```
    **说明：** `/root/rss_mine` 为你的数据库存放位置，可自定义。

4.  **查看日志：**
    ```bash
    docker logs my-rss-pusher
    ```

## AI 分析配置

进入首页的 **AI 分析配置** 页面后，可以选择行业分析使用的模型服务商：

- **Gemini**：沿用原来的 Gemini API Key、模型和 Google Search Grounding 配置。
- **OpenAI 兼容 API**：适用于 OpenAI、第三方中转或其他支持 `/v1/chat/completions` 的服务商。

Gemini 和 OpenAI 兼容 API 的 API Key 会分别保存；切换服务商不会覆盖另一个服务商已经配置好的 Key。

切换到 OpenAI 兼容 API 时需要填写：

- **API Key**：当前服务商提供的密钥。
- **模型**：服务商提供的模型名，例如 `gpt-4o-mini`、`deepseek-chat` 等。
- **OpenAI 兼容 Base URL**：需要包含 `/v1`，例如 `https://api.openai.com/v1` 或第三方服务商给出的兼容地址。
- **请求超时（秒）**：默认 60 秒，可按服务商响应速度调整。

保存有效的 API Key 和 Base URL 后，页面会自动尝试请求 `{Base URL}/models` 获取可用模型并提供下拉选择；如果服务商不支持模型列表接口，也可以继续手动填写模型名。

这样当免费的 Gemini API 出现额度不足、资源紧张或超时时，可以在页面中直接切换到 OpenAI 兼容服务继续完成行业分析。

## Bark 推送长度

行业分析报告较长时，程序会按段发送 Bark Markdown，避免单条推送内容过大导致 Bark/APNs 拒收。默认每段最多约 1000 个字符，可通过环境变量调整：

```bash
BARK_MARKDOWN_CHUNK_SIZE=1000
```

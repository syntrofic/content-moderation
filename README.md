# 内网内容审核服务

Rust HTTP 服务，接收一段文字或一张图片，通过 OpenRouter Decisions API 调用 `liquid/d1.2`。沿用图片服务的异步提交、轮询和后台并发处理方式。任务完成时，响应正文为 `合格` 或 `不合格`。 [模型文档](https://openrouter.ai/liquid/d1.2/)

## 运行

使用 Rust 1.100 或更新版本。参照 [.env.example](.env.example) 通过运行环境提供 `OPENROUTER_API_KEY` 和 `MODERATION_API_TOKEN`。服务直接读取环境变量。

```sh
cargo build --locked --release
./target/release/content-moderation
```

默认监听 `127.0.0.1:18181`。跨主机调用通过受控的内网入口转发。调用方使用共享的 `MODERATION_API_TOKEN`，持有该令牌的调用方可以查询已知 ID 的任务。`GET /healthz` 返回 `204`，用于进程探活。

| 环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `OPENROUTER_API_KEY` | 必填 | OpenRouter API 密钥 |
| `MODERATION_API_TOKEN` | 必填 | 内网服务 Bearer 令牌 |
| `MODERATION_LISTEN` | `127.0.0.1:18181` | HTTP 监听地址 |
| `MODERATION_DATA` | `data` | SQLite 数据目录，每个目录由一个进程独占 |
| `MODERATION_WORKERS` | `4` | OpenRouter 最大并发，范围 `1–64` |
| `MODERATION_CAPACITY` | `32` | 排队、执行和等待重试的任务总上限，范围 `1–1024`，至少等于并发数 |
| `MODERATION_RESULT_TTL_SECS` | `1800` | 终态可查询时长，范围 `1–86400` 秒 |
| `MODERATION_UPSTREAM_TIMEOUT_SECS` | `20` | 单次 OpenRouter 调用超时，范围 `1–120` 秒 |
| `MODERATION_POLICY_FILE` | [内置规则](policy.txt) | 可选 UTF-8 规则文件，最多 8192 字节，重启后应用于新任务 |

默认规则覆盖露骨色情、严重暴力与威胁、仇恨与骚扰、诈骗和隐私泄露。

## 接口

文字用 JSON 提交，`text` 最多 16,000 UTF-8 字节。

```sh
curl -i http://127.0.0.1:18181/v1/jobs \
  -H "Authorization: Bearer $MODERATION_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary '{"text":"团队例会改到周四下午。"}'
```

图片以原始字节提交，支持静态 JPEG、PNG、WebP。单张最多 3,250,000 字节，按每边向上取整划分后最多 10,000 个 32×32 像素块。 [OpenRouter 图片限制](https://openrouter.ai/docs/guides/community/multimodal-decisions#limits)

```sh
curl -i http://127.0.0.1:18181/v1/jobs \
  -H "Authorization: Bearer $MODERATION_API_TOKEN" \
  -H 'Content-Type: image/jpeg' \
  --data-binary @photo.jpg
```

提交成功返回 `202`，JSON 包含 `id` 和 `status_url`，`Location` 也提供查询路径。用同一令牌请求 `GET` 查询路径，并按响应的 `Retry-After` 轮询。

| HTTP | 查询响应 |
| --- | --- |
| `202` | `{"status":"queued"}` 或 `{"status":"running"}` |
| `200` | `text/plain; charset=utf-8`，正文为 `合格` 或 `不合格` |
| `502` | 审核执行失败，正文为 `{"error":"错误码"}` |
| `404` | 任务未知或已过期 |

输入无效、太大或媒体类型不支持时，提交分别返回 `400`、`413`、`415`。队列满或上传并发已满时返回 `503` 和 `Retry-After`，此次提交未入队。每次成功提交创建一个任务。

服务将原始内容和审核规则发送给 OpenRouter。原始内容存入本地 SQLite 供重启恢复，任务进入终态时清除内容和规则，只保留结果或错误码。临时上游错误最多执行三次，重试期间释放 worker；进程异常退出时，正在执行的任务会重新入队，可能再次调用上游。

## 验证

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

测试用本地模拟上游验证请求格式、二分类响应、并发上限、重试、错误处理和任务恢复。

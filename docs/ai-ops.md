# AI 运维摘要与钉钉/飞书机器人

Jync 的 AI 默认只在页面里做运维助手。另外提供三种触达方式：**定时运维报告**（日报 / 周报 / 月报，出站推送）与**钉钉 / 飞书机器人只读问答**（入站回调 + 出站回复）。三者互相独立、默认关闭，与同步链路完全解耦；保持关闭时不产生任何外部请求。

| 能力 | 方向 | 默认 | 前置条件 |
|---|---|---|---|
| 定时运维报告 | 出站（Webhook / 邮件） | 关闭 | 已配置的告警 Webhook 或邮件通道；AI 摘要可选 |
| 钉钉机器人只读问答 | 入站回调 + 出站回复 | 关闭 | 企业内部应用机器人 + 公网 HTTPS 回调地址 + 已启用的 AI 提供方 |
| 飞书机器人只读问答 | 入站回调 + 出站回复 | 关闭 | 飞书企业自建应用机器人 + 公网 HTTPS 回调地址 + 已启用的 AI 提供方 |

## 1. 定时运维报告

### 1.1 它会发什么

在「配置管理 → 定时报告」页面新增多条报告，每条可独立配置日报 / 周报 / 月报、报告范围（全部 / 指定同步项目 / ETL 任务 / 批次 / 工作流）、通知渠道（Webhook / 邮件）与模板。日报统计最近 24 小时，周报统计最近 7 天，月报统计上一个自然月（固定整月，不是滚动近 30 天；建议每月 1 日或月初发送）：

- **项目**：总数、启用数、任务处于 ERROR 的项目名（最多列 5 个）；
- **同步**：变更对象数、周期同步行数、累计同步行数、成功 / 失败次数，以及与上一周期的对比；失败最多的对象 Top 5；
- **ETL**：任务、批次、工作流各自的运行 / 成功 / 失败统计，任务与上期对比、失败任务 Top 5；
- **告警**：未恢复告警总数与主要条目 Top 5，以及统计周期内已恢复告警数。

报告开头会生成一段总结（`{conclusion}`）：优先由 AI 按事实生成；关闭 AI、未启用提供方或调用失败时，由程序根据非零异常项自动生成简短结论，不会因为模型故障漏发或出现“异常项目 0 个”之类的空项。报告可按需关闭同步 / ETL / 告警章节。

报告支持可选的自定义消息模板，变量包括 `{header}`、`{period}`、`{periodCode}`、`{range}`、`{conclusion}`、`{summary}`、`{facts}`、`{time}`、`{timeIso}`；`{conclusion}` 为总结（AI 或按事实自动生成），`{facts}` 为按项目/同步/ETL/告警分类分条的结构化明细，`{summary}` 保留旧版兼容（有 AI 时为摘要，否则为明细）。页面提供日报 / 周报 / 月报三个示例模板可一键填入与「预览模板」（按当前配置和事实渲染，不发送也不调用 AI），留空使用内置排版。

告警 / 完成通知的模板变量包括 `{kind}`、`{kindCode}`、`{category}`、`{categoryCode}`、`{group}`、`{projectId}`、`{subject}`、`{object}`、`{detail}`、`{time}`、`{timeIso}`。

报告通过**告警设置里已有的 Webhook 与邮件通道**发送，沿用告警的加签与消息格式，语言跟随「设置 → 告警」里配置的消息语言；两个通道都配置时各发一份，任一路成功即视为已送达。关闭「AI 生成摘要」、未启用 AI 提供方或 AI 调用失败时，直接发送结构化事实与程序生成的结论，不会因为模型故障漏发。

摘要只使用计数与对象名，不含表内数据、SQL 原文、连接串或凭据；报告正文（AI 回答与事实文本）不写入元数据库。元数据库只保存每个报告的周期去重标记、发送历史（触发方式、周期、结果与失败详情）以及告警恢复记录。

### 1.2 开关与配置

「配置管理 → 定时报告」提供分页列表与新增 / 编辑页面：名称、描述、周期、时间、周几 / 每月几号、时区、范围、渠道、章节开关、AI 摘要与报告模板；列表支持按名称筛选、立即发送、复制、删除、查看发送历史与下次发送时间。报告使用告警设置里已有的 Webhook / 邮件通道，不需要另外配置接收方；Webhook 与邮件共用同一份报告模板。

旧的配置文件方式仍保留：

| yml 键 | 环境变量 | 默认 | 说明 |
|---|---|---|---|
| `sync.ai.digest-enabled` | `SYNC_AI_DIGEST_ENABLED` | `false` | 旧的每日 AI 摘要总开关；关闭时旧调度不发送 |
| `sync.ai.digest-cron` | `SYNC_AI_DIGEST_CRON` | `0 30 9 * * *` | 旧每日摘要的 Spring 六段 cron |
| `sync.ai.digest-zone` | `SYNC_AI_DIGEST_ZONE` | `Asia/Shanghai` | 未填报告时区时的默认时区，也用于旧调度 |

前提条件：

1. 告警 Webhook 或告警邮件至少配置一个，否则返回 `ai.report.noChannel` / `ai.digest.noChannel`；
2. 勾选「AI 生成摘要」时需要 `sync.ai.enabled` 未硬关且至少有一个启用的 AI 提供方；未启用或调用失败时仍发送结构化事实。

运行细节：

- **按周期去重与失败重试**：每个报告发送成功后写入 `ai.digest.report.last-sent.<报告ID>`（值为日 / ISO 周 / 上月周期标记），同一周期不重复；删除报告时一并清理。定时/重试发送失败会在同一周期内按 5 / 15 / 30 分钟最多重试 3 次，重试预算按周期隔离；手动发送不写入周期标记，且立即返回并在后台执行（同报告已有发送任务时返回忙碌）；手动发送成功会清除待执行的失败重试，失败则保留原有自动重试计划。每次尝试写入 `scheduled_report_run`，发送历史分页查看最近记录，并可按结果 / 触发方式筛选、查看失败详情、导出 CSV。
- **报告内容与预览**：报告可按需关闭同步、ETL、告警章节；同步与 ETL 任务包含上期环比，ETL 失败列出失败任务 Top 5，告警章节包含期间恢复告警数。表单支持「预览模板」，按当前配置和事实渲染，不发送也不调用 AI。
- **发送历史与下次发送**：定时报告列表与发送历史均分页；历史页支持按成功/失败与定时/重试/手动筛选，失败行保留 Webhook / SMTP 返回的失败详情（最多 1000 字符），并可按当前筛选导出 CSV；报告列表显示下次发送时间，只有属于当前周期且未超出预算的失败重试才标记「失败重试」，过期重试不会遮住下一次正常调度。每个报告保留条数（默认 100，可设 10–5000）与保留天数（默认 180，可设 1–3650）可在定时报告页右上角「历史保留设置」弹窗调整；告警恢复历史固定保留 180 天，由每日清理任务统一维护。
- **告警恢复日志与 AI 查询**：`alert_recovery` 记录已恢复告警，「日志管理 → 告警恢复日志」分页查看已恢复告警（固定保留 180 天）；AI 运维助手提供只读工具 `scheduled_reports`，可查询报告列表、下次发送、待重试状态及最近发送历史。
- **手动触发**：定时报告列表的「立即发送」使用已保存设置并忽略周期标记，不占用自动发送；若自动发送同一分钟到期，会排在手动发送之后执行，不会因为手动发送正在运行而漏发。旧的 `POST /api/ai/digest`（仅管理员）仍可用于手动触发旧版每日 AI 摘要。
- **失败排查**：日志关键字 `Scheduled report` / `AI digest`；典型返回值 `ai.report.sent` / `alreadySent` / `noChannel` / `dispatchFailed`。投递失败时不写周期标记，按 5 / 15 / 30 分钟自动重试（最多 3 次），也可查看发送历史中的失败详情或手动触发。
- **配置包**：`ai.digest.*`（包括各报告的周期标记）属于运行态数据，不随配置包导入导出；定时报告定义随 `config/scheduled-reports.json` 导出导入，项目 / 任务 / 批次 / 工作流范围 ID 会在导入时重新映射。

## 2. 聊天机器人只读问答（钉钉 / 飞书）

### 2.1 能力与边界

钉钉**企业内部应用**机器人收到消息后，把问题交给 Jync 的 AI 助手（只读工具集、VIEWER 身份），并把答案回发到会话：

- 只接受 `text` 类型的消息，图片、富文本、文件等一律忽略；
- 回答固定为简体中文，最长 3000 字，超出截断；
- **只读**：只下发显式声明为只读（`ReadOnlyTool`）的工具，写工具默认不可见、不执行；模型尝试写操作时回答「该问题涉及写操作；聊天入口为只读模式，未执行任何变更」，不会生成确认卡；
- 多轮上下文为空：每条钉钉消息是一次独立提问，不延续会话历史。

群自定义机器人**收不到消息**，不能用于此功能；必须用企业内部应用机器人并开启「机器人接收消息」。

### 2.2 配置步骤

1. 在钉钉开发者后台创建**企业内部应用**，添加机器人并开启「机器人接收消息」；
2. 准备公网可达的 **HTTPS** 回调地址：`https://<你的域名>/api/integrations/dingtalk/robot`，由反向代理转发到 Jync；若设置了 `server.servlet.context-path`，地址前面要带上该前缀；
3. 打开「系统配置 → 诊断与开关 → AI 聊天机器人（钉钉）」，填写 AppKey / AppSecret / 白名单 / 限流，保存后立即生效（各节点本地缓存最多 5 秒）；
4. 把第 2 步的地址填到企业应用机器人的消息接收地址。

页面保存的值存在元数据库，优先于配置文件；从未在页面保存过的键回落到 `sync.ai.bridge.*`。

| 项 | yml 键 | 默认 | 说明 |
|---|---|---|---|
| 启用 | `sync.ai.bridge.enabled` | `false` | 关闭时回调返回 404 |
| AppKey | `sync.ai.bridge.app-key` | 空 | 仅留档；验签使用 AppSecret |
| AppSecret | `sync.ai.bridge.app-secret` | 空 | 加密存储，页面只回显固定掩码；留空提交保留已存值 |
| 白名单 | `sync.ai.bridge.allowed-conversations` | 空 | `conversationId` 或 `senderStaffId`，逗号分隔；**留空 = 全部拒绝** |
| 限流 | `sync.ai.bridge.rate-limit-per-minute` | `6` | 每个会话每分钟允许的问题数（1–60） |

> AppSecret 与白名单是访问控制的一部分：白名单每次变更都会写审计（只含变更前后的 ID），AppSecret 不随配置包导出，换实例后需要在页面上重新填写。飞书机器人的 App Secret / Verification Token / Encrypt Key 同样不随配置包导出，换实例后需重新填写。

### 2.3 回调的安全门槛

入口是公开的（钉钉服务器没有 Jync 会话），安全完全由下面几层承担：

- **验签**：`sign = Base64(HMAC-SHA256(timestamp + "\n" + AppSecret))`，常量时间比较；时间戳与服务器时间偏差超过 1 小时拒绝；
- **请求体上限** 64 KB（含 chunked 传输），避免未认证请求让节点缓冲任意报文；
- **失败限流**：验签失败按来源地址限制每分钟 20 次，避免 401 变成免费探测；
- **白名单默认拒绝**：被拒的 `conversationId` / `senderStaffId` 会打在日志里，便于加入白名单；
- **按会话限流**与 **msgId 去重**：钉钉重试只回答一次（保留最近 1024 条）；
- **回发地址固定**：只允许 `https://oapi.dingtalk.com/`，防止用一对合法签名把答案 POST 到任意地址；
- **身份固定 VIEWER**：即使提问人是管理员，也只拿到只读工具。

回调先立即返回 200（钉钉要求秒回），答案由后台线程经 sessionWebhook 异步回发；生成期间节点宕机则该问题不会重答。

### 2.4 多实例部署

- 设置存元数据库，各节点缓存 5 秒，保存后短暂不一致属正常；
- 限流窗口、msgId 去重、验签失败计数都在**进程内存**：多实例 + 负载均衡下，钉钉重试可能落到另一节点而被再答一次。需要严格一次时请对回调地址做会话粘滞，或接受偶发重复。

### 2.5 排障

日志关键字：`DingTalk question refused` / `throttled` / `retry ignored` / `queue full` / `reply refused`。

- `refused`：白名单没有放行，按日志里的 `conversationId` / `senderStaffId` 加白；
- `throttled`：超过该会话每分钟上限；
- `queue full`：两个回答线程都在忙，该问题被丢弃（钉钉不会重试，因为已经返回 200）；
- `reply refused`：sessionWebhook 不是钉钉域名，通常是伪造或异常报文；
- 被限流或回答队列满时，机器人会异步回一条简短提示（提问过于频繁 / 当前排队较多），不会静默无响应；
- AI 不可用时回答「AI 暂时不可用，请稍后再试」；AI 返回空内容时提示换个问法或到 Jync 页面查看。

### 2.6 关闭

- 页面关闭开关，或设 `sync.ai.bridge.enabled=false`，回调立即返回 404；
- 需要彻底移除 AI 能力：`SYNC_AI_ENABLED=false`，菜单与接口一并下线，机器人不再回答。

### 2.7 飞书机器人

飞书**企业自建应用**机器人收到消息后，同样以 VIEWER 只读身份提问并通过飞书开放平台回复：

1. 在飞书开放平台创建企业自建应用，启用机器人能力，订阅 `im.message.receive_v1` 事件，并授予 `im:message` 等收发消息权限后发布版本；
2. 准备公网可达 HTTPS 回调地址：`https://<你的域名>/api/integrations/feishu/robot`；
3. 在「系统配置 → 诊断与开关 → AI 聊天机器人（飞书）」填写 App ID、App Secret、Verification Token、Encrypt Key（推荐）、白名单与限流，保存后各节点最多 5 秒生效；
4. 将回调地址填入事件订阅配置。飞书保存回调时的 `url_verification` challenge 会校验验签/Token 后原样返回。

| 项 | 元数据库键 / yml 键 | 默认 | 说明 |
|---|---|---|---|
| 启用 | `ai.feishu-bridge.enabled` / `sync.ai.bridge.feishu.enabled` | `false` | 关闭时回调返回 404 |
| App ID / App Secret | `ai.feishu-bridge.app-id` / `-app-secret` | 空 | 换取 `tenant_access_token` 调用消息接口；Secret 加密存储、掩码回显 |
| Verification Token | `ai.feishu-bridge.verification-token` | 空 | 校验 challenge 与事件 `header.token`；加密存储 |
| Encrypt Key | `ai.feishu-bridge.encrypt-key` | 空 | 配置后回调按飞书规则校验 `X-Lark-Signature` 并解密 `encrypt`；加密存储 |
| 白名单 | `ai.feishu-bridge.allowed-conversations` | 空 | `chat_id` / `open_id` / `user_id`，逗号分隔；**留空 = 全部拒绝** |
| 限流 | `ai.feishu-bridge.rate-limit-per-minute` | `6` | 每个会话每分钟问题数（1–60） |

- 安全：签名使用 `SHA-256(timestamp + nonce + encryptKey + rawBody)` 常量时间比较；未配置 Encrypt Key 时必须配置 Verification Token，两者都为空时拒绝所有回调；请求体同样限制 64 KB，验签/Token 失败按来源 IP 限流；白名单、event_id 去重、只读工具过滤、`{rateLimited,busy}` 提示与钉钉一致。
- 回复只调用固定域名 `https://open.feishu.cn/`（不跟随重定向），token 在内存中缓存到过期前 60 秒；飞书返回 token 失效码时会刷新一次重试。日志不记录 App Secret/Token/Encrypt Key。
- 多实例部署与钉钉相同：设置共享，限流/去重窗口在节点内存；需要严格一次请对回调地址做会话粘滞。
- 日志关键字：`Feishu callback signature refused` / `verification token refused` / `question refused` / `throttled` / `queue full` / `reply failed`。
- 关闭：页面开关或 `sync.ai.bridge.feishu.enabled=false`，回调返回 404。

## 3. 数据边界与离线部署

- 三种能力默认关闭；air-gap 部署保持默认即可，不会产生任何出站请求。
- 摘要的 AI 调用会发往已配置的 AI 提供方（OpenAI 兼容 / Anthropic / Ollama），内容见 1.1；机器人回复只发往钉钉 `https://oapi.dingtalk.com/` 或飞书 `https://open.feishu.cn/`。
- 完整的出网点清单、入站回调说明与关闭方式见[安全与数据边界](security-data-boundary.md)。

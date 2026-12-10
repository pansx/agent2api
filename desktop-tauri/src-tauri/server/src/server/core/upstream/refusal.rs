//! **流内拒绝**的门控：HTTP 200 也可能是一次拒绝。
//!
//! ── 为什么需要它 ────────────────────────────────────────────
//! 有些上游（实测 OfficeAce / 华为 AgentArts 网关）把「内容审核拒绝」包装成一次
//! 正常答复：`HTTP 200`、SSE 正常收尾，但正文是一句固定的拒绝话术（如
//! 「作为一个人工智能语言模型，我还没学习如何回答这个问题…」），并且终帧的
//! `choices[].finish_reason` 是 `content_filter`。
//!
//! 只看 HTTP 状态，这就成了一次**假成功**：编排层不会换家，客户端拿到的
//! 「答案」是一句套话 —— 用户以为网关坏了（真实现象：ZCode 的 agentic 请求打到
//! 本家条条如此）。
//!
//! ── 判据与代价都在 provider 那边声明，本模块只负责「等」 ──────
//! 「哪些 `finish_reason` 算拒绝」是**上游侧知识**（与 81004/11-128 同类），
//! 由适配器的 `stream_refusal_finishes` 回答；本模块只做一件事：把响应流
//! **拉到能判定为止**，把预读到的字节、剩余流、以及看到的 `finish_reason`
//! 一起交回。**没有 provider 声明时本模块一个字节都不碰** —— 调用点在
//! `provider_loop` 的账号循环里（响应头记账之后、Anthropic / chat 两条下行分支之前），
//! 声明为空时直接走原始响应，本模块不参与。
//!
//! ── 两种终止条件（都必要）────────────────────────────────────
//!   1. **看到 `finish_reason`**：终帧一到就能判定，不必再等。
//!   2. **缓冲到上限**：真答案可能很长，不能无限缓冲（否则等于把流式改成非流式）。
//! 拒绝话术只有几百字节，远在上限之内 ⇒ 这种「先缓冲再放行」对**拒绝**是必中的。
//!
//! ── 代价（审计指出原注释把它写轻了，这里按实际形状说）──────────
//! 正常流的 `finish_reason` 只出现在**末帧**，所以条件 1 对普通答复等价于
//! 「等整条流讲完」：不足上限的答案会被**整段缓冲**，下发形态从「逐段流式」退化成
//! 「完成才给」；超过上限的答案才由条件 2 提前放行，首字节延迟 ≈ 上游产出这么多
//! 字节的耗时。这不是实现取巧，是判据本身决定的 —— 拒绝也是一条**带正文**的 200，
//! 在它说完之前，没有任何字节能把「拒绝」与「正常答复」分开。
//!
//! ── 为什么上限取 32 KiB（2026-10-10 用户明确定：不压小）─────────
//! 实测上游的拒绝正文约 50 token（≈300 字节），32 KiB 对拒绝绰绰有余，同时给
//! 「拒绝前可能先有一段长前言」的形态留余量（那种形态本仓没观测过）。压小上限能
//! 换来更小的首字节延迟，代价是漏拦这种未观测形态 —— 用户选了不压，保持 32 KiB。
//!
//! ── 读不出来就当没看见（fail-open）────────────────────────────
//! 传输错误 / 空闲超时 / 流结束都没看到 `finish_reason` 时返回 `None`，调用点
//! 按「正常答案」放行 —— 门控判错的代价必须是「漏拦一次拒绝」，绝不能是
//! 「把一个正常答案判死」（那会把用户真能用的家挡在门外，比漏拦更坏）。
//!
//! ── 硬约束 ──────────────────────────────────────────────────
//! release 是 `panic=abort`：本文件零 unwrap/expect/panic。

use std::time::Duration;

use axum::http::HeaderMap;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::StreamExt;
use serde_json::Value;

use crate::server::config;
use crate::server::core::upstream::stall;

/// 门控在「看到 `finish_reason`」或「缓冲区达到上限」时结束（见模块头）。
const HOLD_CAP_BYTES: usize = 32 * 1024;
// WorkBuddy 有时先发送很多思考帧，最后才发正文或 content_filter。按原始帧
// 字节计的 32 KiB 在正文出现前就可能用完，因为每个增量都带完整的 SSE 信封。
const WORKBUDDY_HOLD_CAP_BYTES: usize = 4 * 1024 * 1024;
const WORKBUDDY_REFUSAL: &str = "Sorry, I can't respond to this question.";
pub(super) const WORKBUDDY_REFUSAL_ERROR: &str = "WorkBuddy 截断或拒绝了本次答复";

/// 一次预读的产物。
pub struct HeldHead {
    /// 上游 HTTP 状态码（预读前取，之后 `Response` 已被消费）
    pub status: u16,
    /// 上游响应头（同上；调试采集要它）
    pub headers: HeaderMap,
    /// 预读到的字节（**原样**，一个字节不丢）
    pub buffered: Vec<u8>,
    /// 剩余的上游字节流（预读之后的那部分）
    pub rest: BoxStream<'static, Result<Bytes, std::io::Error>>,
    /// 预读窗口内看到的 `finish_reason`（`None` = 没看到 / 读不出来）
    pub finish_reason: Option<String>,
}

/// `finish_reason` 是否在本家声明的「拒答」集合里（大小写不敏感）。
///
/// 集合来自适配器的 `stream_refusal_finishes`；空集恒为 `false`（默认不认）。
pub fn is_refusal(finishes: &[&str], finish: &str) -> bool {
    finishes
        .iter()
        .any(|marker| marker.eq_ignore_ascii_case(finish))
}

/// 预读窗口里是否出现任一「**正文**拒绝标记」（逐字子串，大小写敏感）。
///
/// 集合来自适配器的 `stream_refusal_markers`；空集恒为 `None`（默认不认）。
/// 与 [`is_refusal`] 是同一道门控的两个判据：那条看 `finish_reason`，
/// 这条看正文 —— 有些上游的拒绝在正文里、`finish_reason` 干脆不存在
/// （见 trait 上该方法的长注释）。
///
/// 代价方向与整条门控一致：宁可漏拦（继续当正常答复发出去），不可误拦
/// （把正常答复判死）。所以只做**字面子串**匹配，不做任何宽泛推断 ——
/// 标记串由各家按实测逐字写。
pub fn matched_refusal_marker<'a>(bytes: &[u8], markers: &'a [&'a str]) -> Option<&'a str> {
    markers
        .iter()
        .copied()
        .find(|marker| !marker.is_empty() && contains_bytes(bytes, marker.as_bytes()))
}

/// `haystack` 里是否包含 `needle`（空 needle 恒假）。
///
/// 与 `api::pipeline` 里那个同名函数同形但**故意不共用**：那个在 `api` 层、
/// 只为收尾帧特征服务；这里在 `upstream` 层、为正文标记服务。两处的
/// 「最长特征/窗口」语义不同，合到一起会把两条独立演进的判据绑死。
fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack.len() >= needle.len()
        && haystack.windows(needle.len()).any(|window| window == needle)
}

impl HeldHead {
    /// WorkBuddy 发出的固定拒答可能拆在多帧中，且前面可能有思考内容。
    pub(super) fn is_workbuddy_refusal(&self) -> bool {
        let text = String::from_utf8_lossy(&self.buffered);
        workbuddy_refusal(&text)
    }

    /// 把「预读到的字节 + 剩余流」拼成一条**完整**的下游字节流。
    ///
    /// 预读的字节原样在前（一个字节不丢），剩余流在后 —— 调用方拿到它就与
    /// 从未预读过视同上游流。`capture` 非空时逐片旁路给调试采集器（含预读
    /// 那一片）：预读发生在 `ForwardStream` 之前，采集得在这里补上，否则调试
    /// 模式会漏掉这一段的原始报文。
    pub fn into_stream(
        self,
        capture: Option<std::sync::Arc<crate::server::core::debug_traffic::TrafficCapture>>,
    ) -> BoxStream<'static, Result<Bytes, std::io::Error>> {
        let head = (!self.buffered.is_empty()).then(|| Bytes::from(self.buffered));
        if let (Some(bytes), Some(capture)) = (head.as_ref(), capture.as_ref()) {
            capture.push(bytes);
        }
        let rest = self.rest.map(move |item| {
            if let (Ok(bytes), Some(capture)) = (&item, &capture) {
                capture.push(bytes);
            }
            item
        });
        futures::stream::iter(head.into_iter().map(Ok)).chain(rest).boxed()
    }
}

pub(super) fn workbuddy_refusal(text: &str) -> bool {
    #[derive(Default)]
    struct Choice {
        content: String,
        filtered: bool,
        has_tools: bool,
    }

    let mut choices = std::collections::BTreeMap::<u64, Choice>::new();
    let completion = serde_json::from_str::<Value>(text).ok();
    let frames = completion.into_iter().chain(
        frame_payloads(text).filter_map(|data| serde_json::from_str::<Value>(data).ok()),
    );
    for frame in frames {
        let Some(items) = frame.get("choices").and_then(Value::as_array) else {
            continue;
        };
        for (position, item) in items.iter().enumerate() {
            let index = item.get("index").and_then(Value::as_u64).unwrap_or(position as u64);
            let choice = choices.entry(index).or_default();
            let message = item.get("delta").or_else(|| item.get("message"));
            for key in ["content", "refusal"] {
                if let Some(content) = message.and_then(|value| value.get(key)).and_then(Value::as_str) {
                    choice.content.push_str(content);
                }
            }
            choice.has_tools |= message.is_some_and(|value| {
                value.get("tool_calls").and_then(Value::as_array).is_some_and(|calls| !calls.is_empty())
                    || value.get("function_call").is_some_and(Value::is_object)
            });
            choice.filtered |= item.get("finish_reason").and_then(Value::as_str) == Some("content_filter");
        }
    }

    !choices.is_empty() && choices.values().all(|choice| {
        let content = choice.content.trim();
        choice.filtered || (!choice.has_tools && (content == WORKBUDDY_REFUSAL
            || content.lines().last().is_some_and(|line| line.trim() == WORKBUDDY_REFUSAL)))
    })
}

/// 一段（可能不完整的）SSE 文本里的 `data:` 载荷，逐帧交出来（**不解析**，
/// 交出去的还是文本）。
///
/// 只认**成对换行结束**的块里的 `data:` 行，且载荷要 trim 后以 `{` 开头 ——
/// 尾部没结束的那半截不算一帧（当成一帧解析失败，会把「还没读到终帧」读成
/// 「没有终帧」）。`[DONE]` 哨兵与注释行（`: keepalive`）跳过。
///
/// 抽出来共用是有意的：本层的两条识别路径读的是**同一批字节** —— 「找
/// `finish_reason`」（这里）与「攒出这一轮的正文/终帧」（`continuation` 的
/// `TurnAccumulator`）。切帧口径写两份，就会出现一份算一帧、另一份算两帧的分歧，
/// 而这种分歧只会表现为「偶尔少判一次 / 多判一次」，查不出根因。
///
/// 它对 `core::upstream` 内部可见（`pub(super)`）而不是全开：切帧口径是这一层的
/// 私有约定，外层不该按它解析字节。
pub(super) fn frame_payloads(text: &str) -> impl Iterator<Item = &str> {
    text.split("\n\n")
        .flat_map(|block| block.lines())
        .filter_map(|line| line.strip_prefix("data:"))
        .map(str::trim)
        .filter(|data| !data.is_empty() && *data != "[DONE]" && data.starts_with('{'))
}

// Once the head has been sent, fallback would mix two responses. Keep inspecting complete
// SSE lines and surface a terminal filter as a stream error, without delivering the refusal.
fn guard_workbuddy_tail(
    source: BoxStream<'static, Result<Bytes, std::io::Error>>,
    pending: Vec<u8>,
) -> BoxStream<'static, Result<Bytes, std::io::Error>> {
    fn rejects(bytes: &[u8]) -> bool {
        String::from_utf8_lossy(bytes).lines().any(|line| {
            (line.contains("content_filter") || line.contains(WORKBUDDY_REFUSAL))
                && workbuddy_refusal(line)
        })
    }
    futures::stream::try_unfold((source, pending), |(mut source, mut pending)| async move {
        loop {
            let (bytes, next) = match source.next().await {
                Some(Ok(chunk)) => {
                    pending.extend_from_slice(&chunk);
                    let Some(last) = pending.iter().rposition(|&b| b == b'\n') else {
                        if pending.len() > WORKBUDDY_HOLD_CAP_BYTES {
                            return Err(std::io::Error::other("WorkBuddy SSE line exceeds the inspection limit"));
                        }
                        continue;
                    };
                    let remainder = pending.split_off(last + 1);
                    (pending, Some((source, remainder)))
                }
                Some(Err(error)) => return Err(error),
                None if pending.is_empty() => return Ok(None),
                None => (pending, Some((futures::stream::empty().boxed(), Vec::new()))),
            };
            if rejects(&bytes) {
                return Err(std::io::Error::other(WORKBUDDY_REFUSAL_ERROR));
            }
            return Ok(next.map(|state| (Bytes::from(bytes), state)));
        }
    }).boxed()
}

/// 从一段（可能不完整的）SSE 文本里找**第一个**非空 `choices[].finish_reason`。
///
/// 切帧口径见 [`frame_payloads`]（与本模块的预读窗口、`continuation` 的判定同源）。
///
/// 大小写保留原值（判定由适配器按大小写不敏感比较）；非 JSON 帧跳过。
pub fn scan_finish_reason(text: &str) -> Option<String> {
    for data in frame_payloads(text) {
        let Ok(frame) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        let Some(choices) = frame.get("choices").and_then(Value::as_array) else {
            continue;
        };
        for choice in choices {
            if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
                if !reason.is_empty() {
                    return Some(reason.to_string());
                }
            }
        }
    }
    None
}

/// 把上游流拉到「能判定是否被拒」为止（见模块头）。
///
/// 入参是**未消费**的 `reqwest::Response`（调用点在本函数之后不再需要它）：
/// 状态码与响应头在这里取出，字节流被包上进空闲守卫（与 `ForwardStream::new`
/// 同一件事，只是提前到这里 —— 预读期间上游卡住也不能把请求挂死）。
pub async fn hold_head(response: reqwest::Response, workbuddy: bool) -> HeldHead {
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    // 与 `ForwardStream::new` / 聚合器同款：reqwest 错误就地描述成文案折进 io::Error
    let inner = response.bytes_stream().map(|item| {
        item.map_err(|error| {
            std::io::Error::other(crate::server::core::egress::describe_error_detail(&error))
        })
    });
    let source = stall::idle_guard(
        Box::pin(inner),
        Duration::from_millis(config::timeout_settings().stream_idle_ms()),
    );
    hold_stream(status, headers, source, workbuddy).await
}

pub(super) async fn hold_workbuddy_stream(
    status: u16,
    source: BoxStream<'static, Result<Bytes, std::io::Error>>,
) -> HeldHead {
    hold_stream(status, HeaderMap::new(), source, true).await
}

async fn hold_stream(
    status: u16,
    headers: HeaderMap,
    mut source: BoxStream<'static, Result<Bytes, std::io::Error>>,
    workbuddy: bool,
) -> HeldHead {
    let mut buffered: Vec<u8> = Vec::new();
    let mut finish_reason: Option<String> = None;
    let mut scanned = 0;
    let cap = if workbuddy { WORKBUDDY_HOLD_CAP_BYTES } else { HOLD_CAP_BYTES };
    loop {
        // 只检查新增的完整行。长思考流有很多很小的分片，反复扫描整个缓冲会
        // 随帧数平方增长。SSE 的完整 JSON 数据行可以独立解析（也兼容 CRLF）。
        let unscanned = &buffered[scanned..];
        if let Some(newline) = unscanned.iter().rposition(|&byte| byte == b'\n') {
            let text = String::from_utf8_lossy(&unscanned[..=newline]);
            finish_reason = scan_finish_reason(&text);
            if finish_reason.is_some() || text.lines().any(|line| {
                line.strip_prefix("data:").is_some_and(|data| data.trim() == "[DONE]")
            }) {
                break;
            }
            scanned += newline + 1;
        }
        if buffered.len() >= cap {
            if workbuddy {
                let pending = buffered.split_off(scanned);
                source = guard_workbuddy_tail(source, pending);
            }
            break;
        }
        match source.next().await {
            None => break,
            // 预读遇到传输错误时，放行后仍把错误交给原来的下游处理。
            Some(Err(error)) => {
                source = futures::stream::once(async move { Err(error) }).chain(source).boxed();
                break;
            }
            Some(Ok(chunk)) => {
                buffered.extend_from_slice(&chunk);
            }
        }
    }
    HeldHead {
        status,
        headers,
        buffered,
        rest: source,
        finish_reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn scans_the_first_non_empty_finish_reason() {
        // 普通流帧 finish_reason 为 null = 不算终结；终帧给出 stop
        let text = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
        );
        assert_eq!(Some("stop".to_string()), scan_finish_reason(text));
        // content_filter 原样取出（判定在适配器侧）
        let text = "data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":\"content_filter\"}]}\n\n";
        assert_eq!(Some("content_filter".to_string()), scan_finish_reason(text));
    }

    #[test]
    fn ignores_incomplete_trailing_frame_and_noise() {
        // 尾部没结束的那行不算一帧（半截 JSON 不能解析），这里因此看不到 finish
        let text = "data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":\"content_fil";
        assert_eq!(None, scan_finish_reason(text));
        // 只有 null / 空串 / 非 data 行 / [DONE]：都不算终结
        let text = concat!(
            ": keepalive\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":\"\"}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"b\"},\"finish_reason\":null}]}\n\n",
            "data: [DONE]\n\n",
            "data: 不是一个 json\n\n",
        );
        assert_eq!(None, scan_finish_reason(text));
        // 多个 choice、终结在第二个时也能取到
        let text = "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":null},{\"index\":1,\"delta\":{},\"finish_reason\":\"length\"}]}\n\n";
        assert_eq!(Some("length".to_string()), scan_finish_reason(text));
    }

    #[test]
    fn scan_tolerates_real_chunk_shape_with_usage_tail() {
        // 收尾 usage 帧（choices 空数组）不该打断扫描
        let text = concat!(
            "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"好\"},\"finish_reason\":\"content_filter\"}],\"usage\":null}\n\n",
            "data: {\"id\":\"c1\",\"choices\":[],\"usage\":{\"prompt_tokens\":711006,\"completion_tokens\":47}}\n\n",
            "data: [DONE]\n\n",
        );
        assert_eq!(Some("content_filter".to_string()), scan_finish_reason(text));
        // 顺带钉住 usage 帧的形状不会误报
        assert_eq!(
            None,
            scan_finish_reason("data: {\"choices\":[],\"usage\":{\"completion_tokens\":1}}\n\n")
        );
        let _ = json!({});
    }

    #[test]
    fn recognizes_workbuddy_content_filter_refusal_after_reasoning() {
        let text = concat!(
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"分析\"},\"finish_reason\":null}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"Sorry, I can't\"}}]}\r\n\r\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\" respond to this question.\"},\"finish_reason\":\"content_filter\"}]}\n\n",
        );
        assert!(workbuddy_refusal(text));
    }

    #[test]
    fn does_not_treat_a_normal_answer_as_workbuddy_refusal() {
        let text = "data: {\"choices\":[{\"delta\":{\"content\":\"Example: Sorry, I can't respond to this question.\"},\"finish_reason\":\"stop\"}]}\n\n";
        assert!(!workbuddy_refusal(text));
    }

    #[test]
    fn recognizes_workbuddy_terminal_filter_after_long_reasoning_without_visible_text() {
        let frame = "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"analysis\"},\"finish_reason\":null}]}\n\n";
        let mut text = frame.repeat(HOLD_CAP_BYTES / frame.len() + 1);
        assert!(!workbuddy_refusal(&text));
        text.push_str("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"content_filter\"}]}\r\n\r\n");
        assert!(text.len() < WORKBUDDY_HOLD_CAP_BYTES);
        assert!(workbuddy_refusal(&text));
    }

    #[tokio::test]
    async fn catches_filter_after_tools_and_long_reasoning_before_downstream() {
        let reasoning = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"analysis\"}}]}\n\n");
        let tool = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0}]}}]}\n\n");
        let filter = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"Sorry, I can't respond to this question.\"},\"finish_reason\":\"content_filter\"}]}\n\n");
        let chunks = std::iter::repeat_n(reasoning.clone(), 2_000_000 / reasoning.len())
            .chain([tool, filter]).map(Ok);
        let held = hold_workbuddy_stream(200, futures::stream::iter(chunks).boxed()).await;
        assert!(held.is_workbuddy_refusal());
    }

    #[tokio::test]
    async fn late_filter_becomes_stream_error_while_healthy_bytes_are_preserved() {
        let frame = b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"analysis\"}}]}\n\n";
        let prefix = Bytes::from(frame.repeat(WORKBUDDY_HOLD_CAP_BYTES / frame.len() + 1));
        for (ending, filtered) in [
            (b"data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"content_filter\"}]}\n\n".as_slice(), true),
            (b"data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\n".as_slice(), false),
        ] {
            let source = futures::stream::iter([Ok(prefix.clone()), Ok(Bytes::copy_from_slice(&ending[..24])), Ok(Bytes::copy_from_slice(&ending[24..]))]).boxed();
            let held = hold_workbuddy_stream(200, source).await;
            assert!(!held.is_workbuddy_refusal());
            let mut output = held.into_stream(None);
            assert_eq!(output.next().await.unwrap().unwrap(), prefix);
            if filtered {
                assert_eq!(output.next().await.unwrap().unwrap_err().to_string(), WORKBUDDY_REFUSAL_ERROR);
            } else {
                assert_eq!(output.next().await.unwrap().unwrap(), ending);
            }
            assert!(output.next().await.is_none());
        }
    }

    #[test]
    fn recognizes_workbuddy_refusal_field_without_finish_reason() {
        let text = "data: {\"choices\":[{\"delta\":{\"refusal\":\"Sorry, I can't respond to this question.\"}}]}\n\ndata: [DONE]\n\n";
        assert!(workbuddy_refusal(text));
    }
}

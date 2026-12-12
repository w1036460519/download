//! HTTP 请求、Range 探测和响应头校验。

use std::{error::Error, ops::Range, time::Instant};

use reqwest::{
    Response, StatusCode, Url,
    header::{self, HeaderValue},
};

use super::{CancellationToken, DownloadError, HttpEngine, Metadata};

/// reqwest 的 Display 只包含外层错误，沿 source 保留 DNS、TLS 和操作系统错误。
pub(super) fn network_causes(error: &reqwest::Error) -> Vec<String> {
    let mut chain = vec![error.to_string()];
    let mut cause = error.source();
    while let Some(inner) = cause {
        chain.push(inner.to_string());
        cause = inner.source();
    }
    chain
}

pub(super) fn log_network_error(
    error: &reqwest::Error,
    stage: &str,
    url: &Url,
    range: &str,
    started: Instant,
) {
    let chain = network_causes(error);
    tracing::error!(operation="http_network", stage, %url, range,
        elapsed_ms=started.elapsed().as_millis() as u64,
        is_connect=error.is_connect(), is_timeout=error.is_timeout(),
        is_request=error.is_request(), is_redirect=error.is_redirect(), is_body=error.is_body(),
        root_cause=chain.last().map(String::as_str).unwrap_or_default(),
        error_chain=%chain.join(" -> "), detail=?error, "HTTP 网络异常");
}

impl HttpEngine {
    /// 发送可取消的 GET 请求，按需携带 Range 和 If-Range 请求头。
    pub(super) async fn send(
        &self,
        url: Url,
        range: Option<Range<u64>>,
        etag: Option<HeaderValue>,
        cancel: &CancellationToken,
    ) -> Result<Response, DownloadError> {
        if !matches!(url.scheme(), "http" | "https") {
            return Err(DownloadError::InvalidResponse("仅支持 HTTP 和 HTTPS"));
        }
        let started = Instant::now();
        let mut request = self
            .client
            .get(url.clone())
            .header(header::ACCEPT_ENCODING, "identity");
        let range = match range {
            Some(r) => {
                let value = format!("bytes={}-{}", r.start, r.end - 1);
                request = request.header(header::RANGE, &value);
                value
            }
            None => "full".to_owned(),
        };
        let if_range = etag.is_some();
        if let Some(tag) = etag {
            request = request.header(header::IF_RANGE, tag);
        }
        tracing::debug!(operation="http_send", %url, %range, if_range, "发起 HTTP GET");
        let response = tokio::select! {
            _ = cancel.cancelled() => {
                tracing::debug!(operation="http_cancel", %url, %range, "等待响应头时取消");
                return Err(DownloadError::Cancelled);
            },
            result = request.send() => result.inspect_err(|e| log_network_error(e,"send",&url,&range,started))?,
        };
        // 只记录下载决策依赖的响应头，避免输出 Cookie 等无关凭据。
        let headers = response.headers();
        let field = |name| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
        };
        tracing::debug!(operation="http_response", %url, effective_url=%response.url(), %range,
            status=response.status().as_u16(), version=?response.version(),
            elapsed_ms=started.elapsed().as_millis() as u64,
            content_range=field(header::CONTENT_RANGE), content_length=field(header::CONTENT_LENGTH),
            encoding=field(header::CONTENT_ENCODING), accept_ranges=field(header::ACCEPT_RANGES),
            etag=field(header::ETAG), disposition=field(header::CONTENT_DISPOSITION),
            content_type=field(header::CONTENT_TYPE), "收到 HTTP 响应头");
        Ok(response)
    }

    /// 创建可入队的 HTTP 任务。添加时即使离线也可成功。
    pub(crate) fn draft_task(
        params: &crate::task::TaskParams,
    ) -> Result<crate::manager::task::Task, DownloadError> {
        let id = params
            .task_id
            .as_ref()
            .ok_or(DownloadError::InvalidResponse("缺少任务地址"))?;
        let url =
            Url::parse(id).map_err(|_| DownloadError::InvalidResponse("无效 HTTP 下载地址"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(DownloadError::InvalidResponse("仅支持 HTTP 和 HTTPS"));
        }
        let name = url
            .path_segments()
            .and_then(|mut path| path.next_back())
            .filter(|value| !value.is_empty())
            .unwrap_or("download")
            .to_owned();
        Ok(crate::manager::task::Task::draft(
            params,
            crate::task::Protocol::Http,
            id.clone(),
            name,
        ))
    }

    /// 探测 HTTP 元数据并创建唯一的任务文件。已知长度时初始化待下载区间。
    pub(crate) async fn parse_task(
        &self,
        params: &crate::task::TaskParams,
    ) -> Result<crate::manager::task::Task, DownloadError> {
        let mut task = Self::draft_task(params)?;
        let url = Url::parse(&task.task_id)
            .map_err(|_| DownloadError::InvalidResponse("无效 HTTP 下载地址"))?;
        let metadata = self.probe(url, &CancellationToken::new()).await?;
        task.name = metadata.file_name;
        task.total_size = metadata.size;
        task.supports_range = metadata.supports_range;
        task.files.push(crate::task::TaskFile {
            index: 0,
            relative_path: task.name.clone().into(),
            size: metadata.size,
            selected: true,
            segments: metadata
                .size
                .map(|size| crate::task::cover(size, Vec::new())),
        });
        Ok(task)
    }

    /// 获取元数据。探测返回后不保留正文流。
    pub async fn probe(
        &self,
        url: Url,
        cancel: &CancellationToken,
    ) -> Result<Metadata, DownloadError> {
        Ok(self.prepare(url, cancel).await?.metadata)
    }

    /// 如果探测得到 200，把正文交给顺序下载，省去第二次 GET。
    pub(super) async fn inspect(
        &self,
        url: Url,
        cancel: &CancellationToken,
    ) -> Result<(Metadata, Option<Response>), DownloadError> {
        let response = self.send(url.clone(), Some(0..1), None, cancel).await?;
        let status = response.status();
        if status == StatusCode::PARTIAL_CONTENT {
            if let Some((_, size)) = content_range(&response).filter(|(range, _)| *range == (0..1))
            {
                return Ok((metadata(&response, Some(size), true), None));
            }
        } else if status == StatusCode::RANGE_NOT_SATISFIABLE
            && response
                .headers()
                .get(header::CONTENT_RANGE)
                .is_some_and(|v| v == "bytes */0")
        {
            return Ok((metadata(&response, Some(0), false), None));
        } else if status == StatusCode::OK {
            return Ok((
                metadata(&response, response.content_length(), false),
                Some(response),
            ));
        }
        tracing::warn!(operation="http_probe_fallback", %url, %status, "Range 探测响应不可用，改用普通 GET");
        drop(response);
        let response = self.send(url, None, None, cancel).await?;
        if response.status() != StatusCode::OK {
            return Err(DownloadError::HttpStatus(response.status()));
        }
        Ok((
            metadata(&response, response.content_length(), false),
            Some(response),
        ))
    }
}

/// 从响应提取文件元数据，只保留可用于续传校验的强 ETag。
fn metadata(response: &Response, size: Option<u64>, supports_range: bool) -> Metadata {
    let etag = response
        .headers()
        .get(header::ETAG)
        .filter(|v| {
            v.as_bytes().first() == Some(&b'"')
                && v.as_bytes().last() == Some(&b'"')
                && v.len() >= 2
        })
        .cloned();
    Metadata {
        file_name: file_name(
            response.headers().get(header::CONTENT_DISPOSITION),
            response.url(),
        ),
        size,
        supports_range,
        effective_url: response.url().clone(),
        content_disposition: response.headers().get(header::CONTENT_DISPOSITION).cloned(),
        etag,
    }
}

/// 判断响应正文是否未经过内容编码，以便按字节偏移写入。
pub(super) fn identity(response: &Response) -> bool {
    response
        .headers()
        .get(header::CONTENT_ENCODING)
        .is_none_or(|v| v.as_bytes().eq_ignore_ascii_case(b"identity"))
}

/// 把 HTTP 的闭区间转换成 Rust 半开区间，并核对长度。
pub(super) fn content_range(response: &Response) -> Option<(Range<u64>, u64)> {
    if !identity(response) {
        return None;
    }
    let value = response
        .headers()
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    let (range, size) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (first, last) = range.split_once('-')?;
    let (first, last, size) = (
        first.parse::<u64>().ok()?,
        last.parse::<u64>().ok()?,
        size.parse::<u64>().ok()?,
    );
    let end = last.checked_add(1)?;
    (first < end
        && end <= size
        && response
            .content_length()
            .is_none_or(|len| len == end - first))
    .then_some((first..end, size))
}

// 文件名只能作为目标目录下的单个文件名使用。
/// 清理候选文件名，使其可以作为本地目标文件名。
fn safe_file_name(value: &str) -> Option<String> {
    let name = value.rsplit(['/', '\\']).next()?.trim();
    let name = name.replace(
        |ch: char| ch.is_control() || matches!(ch, '<' | '>' | ':' | '"' | '|' | '?' | '*'),
        "_",
    );
    let name = name.trim_end_matches([' ', '.']);
    if name.is_empty() {
        return None;
    }
    let stem = name.split('.').next()?.trim_end().to_ascii_uppercase();
    let reserved = matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) || ["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|suffix| {
            matches!(
                suffix,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    });
    Some(if reserved {
        format!("_{name}")
    } else {
        name.to_owned()
    })
}

/// 依次尝试 filename*、filename 和重定向后的 URL，最后使用 download。
fn file_name(disposition: Option<&HeaderValue>, url: &Url) -> String {
    use percent_encoding::percent_decode_str;

    let mut plain = None;
    if let Some(header) = disposition.and_then(|value| std::str::from_utf8(value.as_bytes()).ok()) {
        let mut quoted = false;
        let mut escaped = false;
        // 带引号的文件名可以包含分号。
        let fields = header.split(|ch| {
            if escaped {
                escaped = false;
                return false;
            }
            match ch {
                '\\' if quoted => escaped = true,
                '"' => quoted = !quoted,
                ';' if !quoted => return true,
                _ => {}
            }
            false
        });
        for field in fields.skip(1) {
            let Some((key, value)) = field.split_once('=') else {
                continue;
            };
            let key = key.trim();
            let value = value.trim();
            if key.eq_ignore_ascii_case("filename*") {
                if let Some((charset, rest)) = value.split_once('\'')
                    && charset.eq_ignore_ascii_case("UTF-8")
                    && let Some((_, encoded)) = rest.split_once('\'')
                    && let Ok(decoded) = percent_decode_str(encoded).decode_utf8()
                    && let Some(name) = safe_file_name(&decoded)
                {
                    return name;
                }
            } else if key.eq_ignore_ascii_case("filename") {
                let value = value
                    .strip_prefix('"')
                    .and_then(|v| v.strip_suffix('"'))
                    .unwrap_or(value);
                plain = safe_file_name(value);
            }
        }
    }
    plain
        .or_else(|| {
            let segment = url.path_segments()?.rfind(|s| !s.is_empty())?;
            let decoded = percent_decode_str(segment).decode_utf8_lossy();
            safe_file_name(&decoded)
        })
        .unwrap_or_else(|| "download".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parses_task_with_pending_file_segments() {
        use crate::task::{Segment, SegmentStatus, TaskParams};
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/ignored", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = BufReader::new(&socket);
            let mut line = String::new();
            loop {
                line.clear();
                if request.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
            }
            socket
                .write_all(
                    concat!(
                        "HTTP/1.1 206 Partial Content\r\n",
                        "Content-Range: bytes 0-0/100\r\n",
                        "Content-Length: 1\r\n",
                        "Content-Disposition: attachment; filename=chosen.bin\r\n",
                        "Connection: close\r\n\r\na",
                    )
                    .as_bytes(),
                )
                .unwrap();
        });
        let engine = HttpEngine::new(1).unwrap();
        let task = engine
            .parse_task(&TaskParams {
                task_id: Some(url),
                ..TaskParams::default()
            })
            .await
            .unwrap();
        server.join().unwrap();
        assert_eq!(task.total_size, Some(100));
        assert_eq!(task.total_done, 0);
        assert!(task.supports_range);
        assert_eq!(task.files.len(), 1);
        assert_eq!(
            task.files[0].relative_path,
            std::path::Path::new("chosen.bin")
        );
        assert_eq!(
            task.files[0].segments.as_deref(),
            Some(
                [Segment {
                    start: 0,
                    end: 100,
                    status: SegmentStatus::Pending,
                }]
                .as_slice()
            )
        );
    }

    #[test]
    /// 验证下载文件名的解析和回退规则。
    fn resolves_download_filename() {
        let url = Url::parse("https://example.com/files/my%20archive.zip?token=abc").unwrap();
        let disposition = HeaderValue::from_static(
            "attachment; filename=\"fallback.zip\"; filename*=UTF-8''%E6%B5%8B%E8%AF%95.zip",
        );
        assert_eq!(file_name(Some(&disposition), &url), "测试.zip");
        let disposition = HeaderValue::from_static("attachment; filename=\"../archive;2026.zip\"");
        assert_eq!(file_name(Some(&disposition), &url), "archive;2026.zip");
        assert_eq!(file_name(None, &url), "my archive.zip");
    }
}

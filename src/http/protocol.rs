//! HTTP 请求、Range 探测和响应头校验。

use std::ops::Range;

use reqwest::{
    Response, StatusCode, Url,
    header::{self, HeaderValue},
};

use super::{CancellationToken, DownloadError, HttpEngine, Metadata, permit};

impl HttpEngine {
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
        let mut request = self
            .client
            .get(url)
            .header(header::ACCEPT_ENCODING, "identity");
        if let Some(range) = range {
            request = request.header(
                header::RANGE,
                format!("bytes={}-{}", range.start, range.end - 1),
            );
        }
        if let Some(tag) = etag {
            request = request.header(header::IF_RANGE, tag);
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(DownloadError::Cancelled),
            response = request.send() => Ok(response?),
        }
    }

    /// 获取元数据。探测返回后不保留正文流。
    pub async fn probe(
        &self,
        url: Url,
        cancel: &CancellationToken,
    ) -> Result<Metadata, DownloadError> {
        let _permit = permit(&self.requests, cancel).await?;
        Ok(self.inspect(url, cancel).await?.0)
    }

    // 如果探测得到 200，把正文交给顺序下载，省去第二次 GET。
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
            let segment = url.path_segments()?.filter(|s| !s.is_empty()).next_back()?;
            let decoded = percent_decode_str(segment).decode_utf8_lossy();
            safe_file_name(&decoded)
        })
        .unwrap_or_else(|| "download".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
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

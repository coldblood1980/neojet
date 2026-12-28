use crate::error::{CoreError, CoreResult};

/// 单次批量任务最大允许展开数量，防止误填超大区间耗尽内存
pub const MAX_BATCH_EXPAND_COUNT: usize = 500;

#[derive(Debug, Clone)]
pub struct WildcardStarSpec {
    pub start: u32,
    pub end: u32,
    pub pad_width: usize,
}

/// 展开批量下载模板 URL，支持两种经典语法：
/// 1. 内联数字或字母区间：`https://example.com/vol_[01..12].zip` 或 `https://example.com/part_[a..f].rar`
///    （若起始数字带前导零如 `001..020`，自动按 `3` 位补零）
/// 2. 经典 FlashGet 星号占位符：`https://example.com/img_(*).jpg` 配合 `WildcardStarSpec`
pub fn expand_batch_urls(
    pattern: &str,
    star_spec: Option<WildcardStarSpec>,
) -> CoreResult<Vec<String>> {
    let trimmed = pattern.trim();
    if trimmed.is_empty() {
        return Err(CoreError::Internal("批量链接模板不能为空".into()));
    }

    // 1. 优先识别经典 `(*)` 占位符
    if trimmed.contains("(*)") {
        let spec = star_spec.unwrap_or(WildcardStarSpec {
            start: 1,
            end: 10,
            pad_width: 2,
        });
        let (lo, hi) = if spec.start <= spec.end {
            (spec.start, spec.end)
        } else {
            (spec.end, spec.start)
        };
        let count = (hi - lo) as usize + 1;
        if count > MAX_BATCH_EXPAND_COUNT {
            return Err(CoreError::Internal(format!(
                "单次批量生成数量 ({count}) 超过安全上限 {MAX_BATCH_EXPAND_COUNT}"
            )));
        }
        let width = spec.pad_width.clamp(1, 10);
        let mut out = Vec::with_capacity(count);
        for n in lo..=hi {
            let formatted = format!("{n:0width$}");
            let candidate = trimmed.replacen("(*)", &formatted, 1);
            validate_http_url(&candidate)?;
            out.push(candidate);
        }
        return Ok(out);
    }

    // 2. 识别内联 `[start..end]` 区间语法
    if let Some((prefix, range_expr, suffix)) = split_bracket_range(trimmed) {
        if let Some((start_str, end_str)) = range_expr.split_once("..") {
            let s_trim = start_str.trim();
            let e_trim = end_str.trim();

            // 2a. 单字母区间 [a..z] 或 [A..Z]
            if s_trim.len() == 1 && e_trim.len() == 1 {
                let c1 = s_trim.chars().next().unwrap();
                let c2 = e_trim.chars().next().unwrap();
                if (c1.is_ascii_lowercase() && c2.is_ascii_lowercase())
                    || (c1.is_ascii_uppercase() && c2.is_ascii_uppercase())
                {
                    let (lo, hi) = if c1 <= c2 { (c1 as u8, c2 as u8) } else { (c2 as u8, c1 as u8) };
                    let count = (hi - lo) as usize + 1;
                    let mut out = Vec::with_capacity(count);
                    for ch in lo..=hi {
                        let candidate = format!("{prefix}{}{suffix}", ch as char);
                        validate_http_url(&candidate)?;
                        out.push(candidate);
                    }
                    return Ok(out);
                }
            }

            // 2b. 数字区间 [01..99]
            if let (Ok(n1), Ok(n2)) = (s_trim.parse::<u32>(), e_trim.parse::<u32>()) {
                let (lo, hi) = if n1 <= n2 { (n1, n2) } else { (n2, n1) };
                let count = (hi - lo) as usize + 1;
                if count > MAX_BATCH_EXPAND_COUNT {
                    return Err(CoreError::Internal(format!(
                        "单次批量生成数量 ({count}) 超过安全上限 {MAX_BATCH_EXPAND_COUNT}"
                    )));
                }
                let pad_width = if (s_trim.starts_with('0') && s_trim.len() > 1)
                    || (e_trim.starts_with('0') && e_trim.len() > 1)
                {
                    s_trim.len().max(e_trim.len()).clamp(1, 10)
                } else {
                    1
                };

                let mut out = Vec::with_capacity(count);
                for n in lo..=hi {
                    let num_txt = format!("{n:0pad_width$}");
                    let candidate = format!("{prefix}{num_txt}{suffix}");
                    validate_http_url(&candidate)?;
                    out.push(candidate);
                }
                return Ok(out);
            }
        }
    }

    Err(CoreError::Internal(
        "未检测到通配符：请在链接中使用 (*) 或区间 [01..10] / [a..z]".into(),
    ))
}

fn split_bracket_range(s: &str) -> Option<(&str, &str, &str)> {
    // 跳过 IPv6 主机部分 `http://[::1]/...`，查找包含 `..` 的方括号对
    let mut search_offset = 0;
    while let Some(rel_open) = s[search_offset..].find('[') {
        let open_idx = search_offset + rel_open;
        let after_open = open_idx + 1;
        let Some(rel_close) = s[after_open..].find(']') else {
            break;
        };
        let close_idx = after_open + rel_close;
        let inside = &s[after_open..close_idx];
        if inside.contains("..") {
            return Some((&s[..open_idx], inside, &s[close_idx + 1..]));
        }
        search_offset = close_idx + 1;
    }
    None
}

fn validate_http_url(raw: &str) -> CoreResult<()> {
    if !raw.starts_with("http://") && !raw.starts_with("https://") {
        return Err(CoreError::Internal(format!(
            "链接必须以 http:// 或 https:// 开头: {raw}"
        )));
    }
    url::Url::parse(raw).map_err(|e| CoreError::InvalidUrl(raw.to_string(), e))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_expand_star_wildcard() {
        let urls = expand_batch_urls(
            "https://mirror.example.com/archive/part_(*).rar",
            Some(WildcardStarSpec {
                start: 1,
                end: 3,
                pad_width: 3,
            }),
        )
        .unwrap();
        assert_eq!(
            urls,
            vec![
                "https://mirror.example.com/archive/part_001.rar",
                "https://mirror.example.com/archive/part_002.rar",
                "https://mirror.example.com/archive/part_003.rar",
            ]
        );
    }

    #[test]
    fn test_expand_inline_numeric_and_alpha_ranges() {
        let num_urls =
            expand_batch_urls("https://cdn.example.com/ep[08..10].mp4", None).unwrap();
        assert_eq!(
            num_urls,
            vec![
                "https://cdn.example.com/ep08.mp4",
                "https://cdn.example.com/ep09.mp4",
                "https://cdn.example.com/ep10.mp4",
            ]
        );

        let alpha_urls =
            expand_batch_urls("https://cdn.example.com/split_[a..c].bin", None).unwrap();
        assert_eq!(
            alpha_urls,
            vec![
                "https://cdn.example.com/split_a.bin",
                "https://cdn.example.com/split_b.bin",
                "https://cdn.example.com/split_c.bin",
            ]
        );
    }
}

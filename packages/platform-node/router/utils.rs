pub fn loosen(path: &str) -> &str {
    if path == "/" {
        path
    } else {
        path.trim_end_matches('/')
    }
}
pub fn getCommonPrefix<'a>(prefixes: &[&'a str]) -> &'a str {
    let Some(&first) = prefixes.first() else {
        return "";
    };
    prefixes.iter().skip(1).fold(first, |a, b| {
        let length = a
            .chars()
            .zip(b.chars())
            .take_while(|(x, y)| x == y)
            .map(|(c, _)| c.len_utf8())
            .sum::<usize>();
        &a[..length]
    })
}
pub fn getPrefixSkips(prefixes: &[Option<&str>]) -> Vec<usize> {
    let mut skips = vec![0; prefixes.len()];
    for i in (0..prefixes.len()).rev() {
        let mut j = i + 1;
        if let Some(prefix) = prefixes[i] {
            while j < prefixes.len() && prefixes[j].is_some_and(|s| s.starts_with(prefix)) {
                j = skips[j]
            }
        }
        skips[i] = j;
    }
    skips
}
fn path_start(url: &str) -> Result<usize, String> {
    if let Some((scheme, tail)) = url.split_once("://")
        && (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
    {
        let end = tail.find(['/', '?']).unwrap_or(tail.len());
        if end == 0 {
            return Err("Invalid request target".into());
        }
        return Ok(scheme.len() + 3 + end);
    }
    Ok(0)
}
pub fn getPathFromAbsoluteUrl(url: &str) -> Result<std::borrow::Cow<'_, str>, String> {
    let start = path_start(url)?;
    let path = &url[start..];
    if start != 0 && (path.is_empty() || path.starts_with('?')) {
        Ok(format!("/{path}").into())
    } else {
        Ok(path.into())
    }
}
fn decode_path(path: &str, reserved: bool) -> Result<String, String> {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        let hex = path
            .get(i + 1..i + 3)
            .filter(|v| v.bytes().all(|c| c.is_ascii_hexdigit()))
            .ok_or("Invalid percent escape")?;
        let byte = u8::from_str_radix(hex, 16).map_err(|_| "Invalid percent escape")?;
        if b"#$%&+,:;=?@".contains(&byte) == reserved && byte != b'/' {
            out.push(byte)
        } else {
            out.extend_from_slice(&bytes[i..i + 3])
        }
        i += 3;
    }
    String::from_utf8(out).map_err(|_| "Invalid UTF-8 in path".into())
}
pub fn getRoutingPath(url: &str) -> Result<String, String> {
    if url.contains('#') {
        return Err("Invalid request target".into());
    }
    let target = getPathFromAbsoluteUrl(url)?;
    decode_path(target.split('?').next().unwrap_or_default(), false)
}
pub fn getDecodedForms(path: &str) -> Result<(String, String), String> {
    let decoded = decode_path(path, true)?;
    let folded = decoded.replace("%25", "%");
    Ok((decoded, folded))
}
/// Return a byte index suitable for slicing the original Rust string.
pub fn getRawPrefixEnd(url: &str, routing_prefix: &str) -> Result<usize, String> {
    let start = path_start(url)?;
    let mut slashes = routing_prefix.matches('/').count();
    for (index, c) in url[start..].char_indices() {
        if c == '?' || c == '#' || (c == '/' && slashes == 0) {
            return Ok(start + index);
        }
        if c == '/' {
            slashes -= 1
        }
    }
    Ok(url.len())
}

/// A literal '%' is represented by an escape on the routing path.
/// Track both branches of an optional group without expanding its alternatives.
fn inspect_tokens(path: &str) -> Option<(String, bool)> {
    let mut chars = path.chars().peekable();
    let mut prefix = String::new();
    let mut literal = true;
    let mut decoded = false;
    let mut param = false;
    let mut stack = Vec::new();
    while let Some(c) = chars.next() {
        let ch = match c {
            '\\' => chars.next()?,
            '{' => {
                literal = false;
                stack.push(param);
                continue;
            }
            '}' => {
                param |= stack.pop()?;
                continue;
            }
            ':' | '*' => {
                literal = false;
                if chars.peek() == Some(&'"') {
                    chars.next();
                    let mut any = false;
                    loop {
                        match chars.next()? {
                            '"' => break,
                            '\\' => {
                                chars.next()?;
                            }
                            _ => {}
                        }
                        any = true;
                    }
                    if !any {
                        return None;
                    }
                } else {
                    let first = chars.next()?;
                    if first != '_' && first != '$' && !first.is_alphabetic() {
                        return None;
                    }
                    while chars
                        .next_if(|v| v.is_alphanumeric() || matches!(*v, '_' | '$'))
                        .is_some()
                    {}
                }
                param = true;
                continue;
            }
            '(' | ')' | '[' | ']' | '?' | '+' | '!' => return None,
            other => other,
        };
        if ch == '%' {
            literal = false;
            decoded = true;
        }
        if ch == '/' {
            param = false
        }
        if param && "#$%&+,:;=?@".contains(ch) {
            decoded = true;
        }
        if literal {
            prefix.push(ch)
        }
    }
    stack.is_empty().then_some((prefix, decoded))
}
pub fn getLiteralPrefix(path: &str) -> String {
    inspect_tokens(path).map_or_else(String::new, |v| v.0)
}
pub fn hasTextDecodedByRouter(path: &str) -> bool {
    inspect_tokens(path).is_some_and(|v| v.1)
}

#[test]
fn literal_prefix_and_optional_segment_decoding() {
    for (path, expected) in [
        ("/users/:id", "/users/"),
        ("/files/*path", "/files/"),
        ("/users{/:id}", "/users"),
        ("{/:lang}/users", ""),
        (r"/a\:b/:id", "/a:b/"),
        ("/a%b/:id", "/a"),
        ("/users/:", ""),
    ] {
        assert_eq!(getLiteralPrefix(path), expected);
    }
    for path in [
        "/avatars/:user-avatar@2x.png",
        "/skus/:sku-color=:color",
        "/geo/:lat-:lng,:zoom",
        "/files/:name{.:ext}@2x",
        "/discounts/100%",
        "/a%b/:id",
    ] {
        assert!(hasTextDecodedByRouter(path), "{path}")
    }
    for path in [
        "/users/@me",
        "/users/:id/@me",
        "/files/:name.:ext",
        "/users/:id-:slug",
        "/files/*path",
        "/users/:",
    ] {
        assert!(!hasTextDecodedByRouter(path), "{path}")
    }
    assert_eq!(
        getDecodedForms("/a/b%40c%3D%2Fd%2525").unwrap(),
        ("/a/b@c=%2Fd%25".into(), "/a/b@c=%2Fd%".into())
    );
}

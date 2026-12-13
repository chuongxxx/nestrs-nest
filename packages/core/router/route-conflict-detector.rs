use crate::{adapters::HttpValue, router::legacy_route_converter::LegacyRouteConverter};
use std::collections::BTreeMap;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentKind {
    Literal,
    Mixed,
    Param,
    Wildcard,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathSegment {
    pub kind: SegmentKind,
    pub value: String,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Literal(String),
    Param(String),
    Wildcard(String),
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Segment {
    Parts(Vec<Part>),
    Wildcard(String),
}
#[derive(Clone, Debug)]
pub struct RoutePattern {
    variants: Vec<Vec<Segment>>,
    exactTrailing: Vec<bool>,
    casedSuffix: bool,
}
fn expand_groups(path: &str) -> Result<Vec<String>, String> {
    if path.len() > 8192 {
        return Err("route pattern too long".into());
    }
    // A recursive optional-group grammar, with strict bounds on nesting and
    // number of alternatives. Quoted parameter names and escapes are opaque.
    fn parse(
        chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
        groups: &mut usize,
        depth: usize,
    ) -> Result<Vec<String>, String> {
        let mut variants = vec![String::new()];
        let mut quoted = false;
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                let next = chars.next().ok_or("dangling route escape")?;
                for v in &mut variants {
                    v.push(ch);
                    v.push(next);
                }
            } else if matches!(ch, ':' | '*') && !quoted {
                // Parse the name BEFORE expanding optional groups. Otherwise
                // /:id{suffix} becomes /:idsuffix and loses a literal token.
                // Quoting the already-validated name preserves its boundary
                // when adjacent group text is concatenated.
                let name = parse_name(chars)?;
                for v in &mut variants {
                    v.push(ch);
                    v.push('"');
                    for c in name.chars() {
                        if matches!(c, '"' | '\\') {
                            v.push('\\');
                        }
                        v.push(c);
                    }
                    v.push('"');
                }
            } else if ch == '"' {
                quoted = !quoted;
                for v in &mut variants {
                    v.push(ch);
                }
            } else if ch == '{' && !quoted {
                *groups += 1;
                if *groups > 128 || depth >= 32 {
                    return Err("too many optional groups".into());
                }
                let optional = parse(chars, groups, depth + 1)?;
                let count = variants
                    .len()
                    .checked_mul(optional.len() + 1)
                    .ok_or("too many route combinations")?;
                if count > 256 {
                    return Err("too many route combinations".into());
                }
                let mut present = Vec::with_capacity(count);
                for prefix in &variants {
                    for suffix in &optional {
                        present.push(format!("{prefix}{suffix}"));
                    }
                }
                present.extend(variants);
                variants = present;
            } else if ch == '}' && !quoted {
                if depth == 0 {
                    return Err("unexpected closing brace".into());
                }
                return Ok(variants);
            } else {
                for v in &mut variants {
                    v.push(ch);
                }
            }
        }
        if quoted {
            return Err("unterminated quoted parameter".into());
        }
        if depth != 0 {
            return Err("unclosed optional group".into());
        }
        Ok(variants)
    }
    let mut variants = parse(&mut path.chars().peekable(), &mut 0, 0)?;
    let mut seen = std::collections::HashSet::new();
    variants.retain(|v| seen.insert(v.clone()));
    Ok(variants)
}
fn name_start(ch: char) -> bool {
    ch == '_' || ch == '$' || unicode_ident::is_xid_start(ch)
}
fn name_continue(ch: char) -> bool {
    name_start(ch) || unicode_ident::is_xid_continue(ch) || matches!(ch, '\u{200c}' | '\u{200d}')
}
fn valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(name_start) && chars.all(name_continue)
}
fn parse_name(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Result<String, String> {
    let mut name = String::new();
    if chars.peek() == Some(&'"') {
        chars.next();
        loop {
            match chars.next() {
                Some('"') => break,
                Some('\\') => name.push(chars.next().ok_or("dangling quoted parameter escape")?),
                Some(ch) => name.push(ch),
                None => return Err("unterminated quoted parameter".into()),
            }
        }
        if name.is_empty() || name.chars().any(char::is_control) {
            return Err("invalid quoted parameter name".into());
        }
    } else {
        while chars.peek().is_some_and(|ch| name_continue(*ch)) {
            name.push(chars.next().unwrap());
        }
        if !valid_name(&name) {
            return Err("invalid parameter name".into());
        }
    }
    Ok(name)
}
fn parse_segment(segment: &str) -> Result<Segment, String> {
    parse_segment_for(segment, false)
}
fn parse_segment_for(segment: &str, middleware: bool) -> Result<Segment, String> {
    let mut chars = segment.chars().peekable();
    if chars.peek() == Some(&'*') {
        chars.next();
        let name = parse_name(&mut chars)?;
        if chars.next().is_none() {
            return Ok(Segment::Wildcard(name));
        }
        chars = segment.chars().peekable();
    }
    let mut parts = vec![];
    let mut literal = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                let escaped = chars.next().ok_or("dangling route escape")?;
                if escaped == '/' || escaped.is_control() {
                    return Err("invalid escaped route character".into());
                }
                literal.push(escaped);
            }
            ':' | '*' => {
                if !literal.is_empty() {
                    parts.push(Part::Literal(std::mem::take(&mut literal)));
                }
                if matches!(parts.last(), Some(Part::Param(_) | Part::Wildcard(_))) {
                    return Err("adjacent parameters require a literal separator".into());
                }
                let name = parse_name(&mut chars)?;
                parts.push(if ch == '*' {
                    Part::Wildcard(name)
                } else {
                    Part::Param(name)
                });
            }
            '?' | '+' | '(' | ')' | '[' | ']' | '!' | '"' | '{' | '}' => {
                return Err(format!("unsupported unescaped route character {ch:?}"));
            }
            ch if ch.is_control() => return Err("control character in route pattern".into()),
            _ => literal.push(ch),
        }
    }
    if !literal.is_empty() || parts.is_empty() {
        parts.push(Part::Literal(literal));
    }
    if !middleware && parts.len() > 64 {
        return Err("too many parts in segment".into());
    }
    Ok(Segment::Parts(parts))
}
pub(crate) fn decode(s: &str) -> Result<String, String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let hex = b.get(i + 1..i + 3).ok_or("invalid percent escape")?;
            let a = (hex[0] as char)
                .to_digit(16)
                .ok_or("invalid percent escape")?;
            let d = (hex[1] as char)
                .to_digit(16)
                .ok_or("invalid percent escape")?;
            out.push((a * 16 + d) as u8);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "invalid UTF-8 in path".into())
}
/// The matcher, overlap checker and containment checker use the same flattened
/// language. Keep the capture names here; path_atoms discards only the names.
#[derive(Clone, Copy)]
enum PathPart<'a> {
    Text(&'a str),
    Slash,
    Capture { name: &'a str, wildcard: bool },
}
fn flatten(segments: &[Segment]) -> Vec<PathPart<'_>> {
    let mut result = Vec::new();
    for (index, segment) in segments.iter().enumerate() {
        if index != 0 {
            result.push(PathPart::Slash);
        }
        match segment {
            Segment::Wildcard(name) => result.push(PathPart::Capture {
                name,
                wildcard: true,
            }),
            Segment::Parts(parts) => {
                for part in parts {
                    result.push(match part {
                        Part::Literal(text) => PathPart::Text(text),
                        Part::Param(name) => PathPart::Capture {
                            name,
                            wildcard: false,
                        },
                        Part::Wildcard(name) => PathPart::Capture {
                            name,
                            wildcard: true,
                        },
                    });
                }
            }
        }
    }
    result
}
/// Whole-path dynamic programming on Unicode scalar boundaries. A row answers
/// whether the remaining pattern can match from each input boundary. A capture
/// consumes at least one scalar and stays within its delimiter domain. The
/// reconstruction prefers the shortest feasible capture before a same-segment
/// literal or an earlier wildcard, and the longest terminal capture. Only the
/// winning path is percent-decoded. No recursive backtracking.
fn match_variant(
    parts: &[PathPart<'_>],
    path: &str,
    boundaries: &[usize],
    case_sensitive: bool,
    optional_trailing_slash: bool,
    max_param_length: Option<usize>,
    exclusion: bool,
    budget: &mut usize,
) -> Result<Option<BTreeMap<String, HttpValue>>, String> {
    // Static variants do not need a dynamic-programming table.
    if !parts.iter().any(|p| matches!(p, PathPart::Capture { .. })) {
        let mut cursor = 0;
        for part in parts {
            let text = match part {
                PathPart::Text(text) => *text,
                PathPart::Slash => "/",
                PathPart::Capture { .. } => unreachable!(),
            };
            let end = cursor + text.len();
            let Some(actual) = path.get(cursor..end) else {
                return Ok(None);
            };
            if if case_sensitive {
                actual != text
            } else {
                !actual.eq_ignore_ascii_case(text)
            } {
                return Ok(None);
            }
            cursor = end;
        }
        // The default native route grammar accepts one optional trailing
        // delimiter. Do not trim it from the input: a greedy wildcard may
        // legitimately capture it.
        return Ok((cursor == path.len()
            || (optional_trailing_slash && path.get(cursor..) == Some("/")))
        .then(BTreeMap::new));
    }
    let n = boundaries.len();
    let cells = parts
        .len()
        .checked_add(1)
        .and_then(|rows| rows.checked_mul(n))
        .ok_or("route matching complexity exceeded")?;
    *budget = budget
        .checked_sub(cells)
        .ok_or("route matching complexity exceeded")?;
    let mut reachable = vec![vec![false; n]; parts.len() + 1];
    reachable[parts.len()][n - 1] = true;
    if optional_trailing_slash && n >= 2 && path.ends_with('/') {
        reachable[parts.len()][n - 2] = true;
    }
    fn literal_end(
        text: &str,
        path: &str,
        boundaries: &[usize],
        i: usize,
        sensitive: bool,
    ) -> Option<usize> {
        let start = boundaries[i];
        let end = start.checked_add(text.len())?;
        let actual = path.get(start..end)?;
        if if sensitive {
            actual != text
        } else {
            !actual.eq_ignore_ascii_case(text)
        } {
            return None;
        }
        boundaries.binary_search(&end).ok()
    }
    fn consume(path: &str, boundaries: &[usize], i: usize, wildcard: bool) -> bool {
        i + 1 < boundaries.len() && (wildcard || path.as_bytes()[boundaries[i]] != b'/')
    }
    for row in (0..parts.len()).rev() {
        let (before, after) = reachable.split_at_mut(row + 1);
        let current = &mut before[row];
        let next = &after[0];
        match parts[row] {
            PathPart::Text(text) => {
                for (i, slot) in current.iter_mut().enumerate() {
                    *slot = literal_end(text, path, boundaries, i, case_sensitive)
                        .is_some_and(|end| next[end]);
                }
            }
            PathPart::Slash => {
                for i in 0..n - 1 {
                    current[i] = path.as_bytes()[boundaries[i]] == b'/' && next[i + 1];
                }
            }
            PathPart::Capture { wildcard, .. } => {
                for i in (0..n - 1).rev() {
                    current[i] =
                        consume(path, boundaries, i, wildcard) && (next[i + 1] || current[i + 1]);
                }
            }
        }
    }
    if !reachable[0][0] {
        return Ok(None);
    }
    let mut cursor = 0;
    let mut captures = BTreeMap::new();
    let mut length = super::utils::ParamLength::default();
    for (row, part) in parts.iter().enumerate() {
        match *part {
            PathPart::Text(text) => {
                cursor = literal_end(text, path, boundaries, cursor, case_sensitive)
                    .expect("reachable literal")
            }
            PathPart::Slash => cursor += 1,
            PathPart::Capture { name, wildcard } => {
                let start = cursor;
                let mut end = cursor;
                let mut chosen = None;
                // Match the modern path grammar's capture precedence without
                // introducing regex backtracking. For earlier captures, pick
                // the first *feasible* boundary; for terminal captures, the
                // last. The DP table already proves the remainder can match.
                let remainder = &parts[row + 1..];
                let shortest = if wildcard {
                    remainder
                        .iter()
                        .any(|p| matches!(p, PathPart::Capture { wildcard: true, .. }))
                } else {
                    remainder
                        .iter()
                        .take_while(|p| !matches!(p, PathPart::Slash))
                        .any(|p| matches!(p, PathPart::Text(text) if !text.is_empty()))
                };
                while consume(path, boundaries, end, wildcard) {
                    end += 1;
                    if reachable[row + 1][end] {
                        chosen = Some(end);
                        if shortest {
                            break;
                        }
                    }
                }
                cursor = chosen.expect("reachable capture");
                let raw = &path[boundaries[start]..boundaries[cursor]];
                if exclusion && (wildcard || max_param_length.is_none()) {
                    continue;
                }
                // Decode each occurrence before replacing a repeated key. An
                // invalid percent escape must not be hidden by a later capture
                // with the same name.
                let value = if wildcard {
                    HttpValue::Array(
                        raw.split('/')
                            .map(|s| decode(s).map(HttpValue::String))
                            .collect::<Result<Vec<_>, _>>()?,
                    )
                } else {
                    let decoded = decode(raw)?;
                    if let Some(limit) = max_param_length {
                        // Count every ordinary capture in the same segment, even
                        // repeated names; a platform may split decoded delimiters
                        // differently. Wildcards are exempt. UTF-16 units match
                        // the upstream maxParamLength contract.
                        if length.exceedsMaxParamLength(
                            path,
                            boundaries[start],
                            boundaries[cursor],
                            &decoded,
                            limit,
                        ) {
                            // The first syntactic alternative already matched.
                            // Never retry a less restrictive branch for exclusions.
                            if exclusion {
                                return Err("excluded parameter exceeds maximum length".into());
                            }
                            return Ok(None);
                        }
                    }
                    HttpValue::String(decoded)
                };
                if !exclusion {
                    captures.insert(name.to_owned(), value);
                }
            }
        }
    }
    Ok(Some(captures))
}
// Conflict diagnostics follow Nest's segment rules, which intentionally
// differ from the full pattern intersection used for middleware coverage.
fn split_path(path: &str) -> Vec<PathSegment> {
    path.split('/')
        .filter(|s| !s.is_empty())
        .map(|raw| {
            let (kind, value) = if let Some(name) = raw
                .strip_prefix('*')
                .or_else(|| raw.strip_prefix("{*")?.strip_suffix('}'))
            {
                (SegmentKind::Wildcard, name)
            } else if let Some(name) = raw.strip_prefix(':') {
                (SegmentKind::Param, name)
            } else {
                (SegmentKind::Literal, raw)
            };
            PathSegment {
                kind,
                value: value.into(),
            }
        })
        .collect()
}

#[derive(PartialEq)]
enum ShapeToken {
    Text(char),
    Param,
    Wildcard,
    Open,
    Close,
}
fn shape(path: &str) -> Option<Vec<ShapeToken>> {
    let mut tokens = Vec::new();
    let mut depth = 0usize;
    let mut chars = path.chars().peekable();
    while let Some(ch) = chars.next() {
        tokens.push(match ch {
            '\\' => ShapeToken::Text(chars.next()?),
            ':' | '*' => {
                parse_name(&mut chars).ok()?;
                if ch == ':' {
                    ShapeToken::Param
                } else {
                    ShapeToken::Wildcard
                }
            }
            '{' => {
                depth += 1;
                ShapeToken::Open
            }
            '}' => {
                depth = depth.checked_sub(1)?;
                ShapeToken::Close
            }
            '?' | '+' | '(' | ')' | '[' | ']' | '!' => return None,
            _ => ShapeToken::Text(ch),
        });
    }
    (depth == 0).then_some(tokens)
}
fn comparable(path: &str) -> (String, Vec<Vec<Segment>>) {
    let fallback = || {
        (
            String::new(),
            vec![
                split_path(path)
                    .into_iter()
                    .map(|item| match item.kind {
                        SegmentKind::Wildcard => Segment::Wildcard(item.value),
                        SegmentKind::Param => Segment::Parts(vec![Part::Param(item.value)]),
                        _ => Segment::Parts(vec![Part::Literal(item.value)]),
                    })
                    .collect(),
            ],
        )
    };
    let Some(tokens) = shape(path) else {
        return fallback();
    };
    if tokens
        .iter()
        .filter(|t| matches!(t, ShapeToken::Open))
        .count()
        > 6
    {
        return fallback();
    }
    let Ok(mut pattern) = RoutePattern::compile(path) else {
        return fallback();
    };
    let mut leading = String::from("/");
    for token in tokens {
        let ShapeToken::Text(c) = token else { break };
        if c != '/' || !leading.ends_with('/') {
            leading.push(c);
        }
    }
    for variant in &mut pattern.variants {
        variant.retain(|segment| {
            !matches!(segment, Segment::Parts(parts)
            if matches!(parts.as_slice(), [Part::Literal(text)] if text.is_empty()))
        });
        for segment in variant {
            if let Segment::Parts(parts) = segment
                && let Some(Part::Wildcard(name)) = parts.first()
            {
                *segment = Segment::Wildcard(name.clone());
            }
        }
    }
    (leading, pattern.variants)
}
fn segments_overlap(a: &Segment, b: &Segment) -> bool {
    let (Segment::Parts(left), Segment::Parts(right)) = (a, b) else {
        return true;
    };
    match (left.as_slice(), right.as_slice()) {
        ([Part::Param(_)], _) | (_, [Part::Param(_)]) => true,
        ([Part::Literal(x)], [Part::Literal(y)]) => x == y,
        ([Part::Literal(_)], _) | (_, [Part::Literal(_)]) => mixed_paths_overlap(
            std::slice::from_ref(a),
            std::slice::from_ref(b),
            &mut 200_000,
        ),
        _ => {
            fn text(part: Option<&Part>) -> &str {
                if let Some(Part::Literal(s)) = part {
                    s
                } else {
                    ""
                }
            }
            let (x, y) = (text(left.first()), text(right.first()));
            let (u, v) = (text(left.last()), text(right.last()));
            (x.starts_with(y) || y.starts_with(x)) && (u.ends_with(v) || v.ends_with(u))
        }
    }
}
fn comparable_overlap(a: &(String, Vec<Vec<Segment>>), b: &(String, Vec<Vec<Segment>>)) -> bool {
    if !a.0.starts_with(&b.0) && !b.0.starts_with(&a.0) {
        return false;
    }
    a.1.iter().any(|left| {
        b.1.iter().any(|right| {
            let shorter = if left.len() < right.len() {
                left
            } else {
                right
            };
            (left.len() == right.len() || matches!(shorter.last(), Some(Segment::Wildcard(_))))
                && left.iter().zip(right).all(|(x, y)| segments_overlap(x, y))
        })
    })
}
// A slash inside a quoted parameter is part of its key, not a path
// delimiter. Escaped slashes outside names are literal path separators.
fn split_pattern(path: &str) -> Result<(Vec<String>, bool), String> {
    let mut parts = vec![String::new()];
    let mut quoted = false;
    let mut chars = path.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            let next = chars.next().ok_or("dangling route escape")?;
            if next == '/' && !quoted {
                parts.push(String::new());
            } else {
                let current = parts.last_mut().expect("pattern segment");
                current.push(ch);
                current.push(next);
            }
        } else if ch == '/' && !quoted {
            parts.push(String::new());
        } else {
            if ch == '"' {
                quoted = !quoted;
            }
            parts.last_mut().expect("pattern segment").push(ch);
        }
    }
    if quoted {
        return Err("unterminated quoted parameter".into());
    }
    if parts.first().is_some_and(String::is_empty) {
        parts.remove(0);
    }
    // An absent optional group can leave a literal delimiter (e.g.
    // /hooks/{*path} -> /hooks/). The literal slash remains required even
    // when the router accepts an additional optional trailing delimiter.
    let exactTrailing = parts.len() > 1 && parts.last().is_some_and(String::is_empty);
    if parts.last().is_some_and(String::is_empty) {
        parts.pop();
    }
    Ok((parts, exactTrailing))
}
impl RoutePattern {
    /// Optional groups have already been expanded. A slash starts a new
    /// segment, so text in the following segment never counts as a suffix.
    pub fn hasCasedTextAfterParam(&self) -> bool {
        self.casedSuffix
    }
    fn detectCasedSuffix(variants: &[Vec<Segment>]) -> bool {
        variants.iter().flatten().any(|segment| {
            let Segment::Parts(parts) = segment else {
                return false;
            };
            let mut after = false;
            for part in parts {
                match part {
                    Part::Param(_) | Part::Wildcard(_) => after = true,
                    Part::Literal(text) if after && text.to_lowercase() != text.to_uppercase() => {
                        return true;
                    }
                    _ => {}
                }
            }
            false
        })
    }
    pub fn compile(path: &str) -> Result<Self, String> {
        Self::compileFor(path, false)
    }
    // Middleware patterns are not inserted into the router conflict graph.
    // Retain the shared byte, expansion and DP budgets instead of imposing
    // the graph's per-segment and per-pattern limits on middleware.
    pub(crate) fn compileMiddleware(path: &str) -> Result<Self, String> {
        Self::compileFor(path, true)
    }
    fn compileFor(path: &str, middleware: bool) -> Result<Self, String> {
        if path.len() > 8192 {
            return Err("route pattern too long".into());
        }
        let normalized = LegacyRouteConverter::tryConvert(path, false);
        let mut variants = vec![];
        let mut exactTrailing = vec![];
        for p in expand_groups(&normalized)? {
            let (parts, trailing) = split_pattern(&p)?;
            exactTrailing.push(trailing);
            if !middleware && parts.len() > 128 {
                return Err("too many path segments".into());
            }
            variants.push(
                parts
                    .into_iter()
                    .map(|part| parse_segment_for(&part, middleware))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        Ok(Self {
            casedSuffix: Self::detectCasedSuffix(&variants),
            variants,
            exactTrailing,
        })
    }
    /// Prove that every path accepted by `target` is accepted by this
    /// pattern (native case-sensitive grammar). `prefix` applies only to a
    /// static source path; dynamic callers should use an explicit wildcard.
    pub fn covers(&self, target: &Self, prefix: bool) -> bool {
        if prefix && self.variants.iter().flatten().any(|segment| {
            !matches!(segment, Segment::Parts(parts) if parts.iter().all(|p| matches!(p, Part::Literal(_))))
        }) { return false; }
        patterns_cover(self, target, prefix)
    }
    /// Prove coverage by the union of several exclusions. Optional route
    /// alternatives may each be covered by a different exclusion.
    pub fn coveredByAny(target: &Self, sources: &[Self]) -> bool {
        let count = sources.iter().map(|s| s.variants.len()).sum::<usize>();
        if count == 0 || count > 256 {
            return false;
        }
        let union = Self {
            casedSuffix: sources.iter().any(Self::hasCasedTextAfterParam),
            variants: sources
                .iter()
                .flat_map(|s| s.variants.iter().cloned())
                .collect(),
            exactTrailing: sources
                .iter()
                .flat_map(|s| s.exactTrailing.iter().copied())
                .collect(),
        };
        patterns_cover(&union, target, false)
    }
    fn asciiFolded(&self) -> Self {
        let mut folded = self.clone();
        for part in folded.variants.iter_mut().flatten() {
            if let Segment::Parts(parts) = part {
                for part in parts {
                    if let Part::Literal(text) = part {
                        text.make_ascii_lowercase();
                    }
                }
            }
        }
        folded
    }
    pub fn overlapsWithSensitivity(&self, other: &Self, case_sensitive: bool) -> bool {
        if case_sensitive {
            self.overlaps(other)
        } else {
            self.asciiFolded().overlaps(&other.asciiFolded())
        }
    }
    pub fn coversWithSensitivity(&self, target: &Self, prefix: bool, case_sensitive: bool) -> bool {
        if case_sensitive {
            self.covers(target, prefix)
        } else {
            self.asciiFolded().covers(&target.asciiFolded(), prefix)
        }
    }
    /// A static mount matches the exact route and segment descendants. Use the
    /// parsed literal rather than comparing raw pattern syntax (escaped
    /// punctuation in a mount is not present in a request URL).
    pub fn matchesStaticPrefix(&self, path: &str, case_sensitive: bool) -> bool {
        let path = path.split('?').next().unwrap_or(path);
        let path = path.strip_prefix('/').unwrap_or(path);
        self.variants.iter().any(|variant| {
            let mut literal = String::new();
            for part in flatten(variant) {
                match part {
                    PathPart::Text(text) => literal.push_str(text),
                    PathPart::Slash => literal.push('/'),
                    PathPart::Capture { .. } => return false,
                }
            }
            if literal.is_empty() {
                return true;
            }
            let Some(head) = path.get(..literal.len()) else {
                return false;
            };
            let equal = if case_sensitive {
                head == literal
            } else {
                head.eq_ignore_ascii_case(&literal)
            };
            equal
                && (path.len() == literal.len()
                    || path.as_bytes().get(literal.len()) == Some(&b'/'))
        })
    }
    /// Check intersection of compiled patterns without reparsing.
    pub fn overlaps(&self, other: &Self) -> bool {
        let mut budget = 200_000;
        self.variants.iter().any(|a| {
            other
                .variants
                .iter()
                .any(|b| mixed_paths_overlap(a, b, &mut budget))
        })
    }
    pub fn matches(
        &self,
        path: &str,
        case_sensitive: bool,
    ) -> Result<Option<BTreeMap<String, HttpValue>>, String> {
        self.matchesWithOptions(path, case_sensitive, true, None)
    }
    pub(crate) fn matchesExclusion(
        &self,
        path: &str,
        case_sensitive: bool,
        optional_trailing_slash: bool,
        max_param_length: Option<usize>,
    ) -> Result<bool, String> {
        self.matchPath(
            path,
            case_sensitive,
            optional_trailing_slash,
            max_param_length,
            true,
        )
        .map(|matched| matched.is_some())
    }
    pub(crate) fn matchesWithOptions(
        &self,
        path: &str,
        case_sensitive: bool,
        optional_trailing_slash: bool,
        max_param_length: Option<usize>,
    ) -> Result<Option<BTreeMap<String, HttpValue>>, String> {
        self.matchPath(
            path,
            case_sensitive,
            optional_trailing_slash,
            max_param_length,
            false,
        )
    }
    fn matchPath(
        &self,
        path: &str,
        case_sensitive: bool,
        optional_trailing_slash: bool,
        max_param_length: Option<usize>,
        exclusion: bool,
    ) -> Result<Option<BTreeMap<String, HttpValue>>, String> {
        let path = path.split('?').next().unwrap_or(path);
        if path.len() > 16384 {
            return Err("request path too long".into());
        }
        // Strip the conventional leading delimiter, but keep the trailing
        // delimiter for capture reconstruction. The terminal DP row handles
        // the optional trailing delimiter for non-wildcard patterns.
        let canonical = path.strip_prefix('/').unwrap_or(path);
        if canonical.split('/').count() > 257 {
            return Err("too many request segments".into());
        }
        let boundaries = canonical
            .char_indices()
            .map(|(i, _)| i)
            .chain(std::iter::once(canonical.len()))
            .collect::<Vec<_>>();
        let mut budget = 8_000_000usize;
        for (index, pattern) in self.variants.iter().enumerate() {
            let mut parts = flatten(pattern);
            if self.exactTrailing[index] {
                parts.push(PathPart::Slash);
            }
            if let Some(captures) = match_variant(
                &parts,
                canonical,
                &boundaries,
                case_sensitive,
                optional_trailing_slash,
                max_param_length,
                exclusion,
                &mut budget,
            )? {
                return Ok(Some(captures));
            }
        }
        Ok(None)
    }
}
#[derive(Clone, Copy)]
enum PathAtom {
    Exact(char),
    OptionalSlash,
    Consume { slash: bool, repeat: bool },
}
fn path_atoms(segments: &[Segment]) -> Vec<PathAtom> {
    let mut atoms = Vec::new();
    for part in flatten(segments) {
        match part {
            PathPart::Slash => atoms.push(PathAtom::Exact('/')),
            PathPart::Text(text) => atoms.extend(text.chars().map(PathAtom::Exact)),
            PathPart::Capture { wildcard, .. } => atoms.extend([
                PathAtom::Consume {
                    slash: wildcard,
                    repeat: false,
                },
                PathAtom::Consume {
                    slash: wildcard,
                    repeat: true,
                },
            ]),
        }
    }
    atoms.push(PathAtom::OptionalSlash);
    atoms
}
/// Native language inclusion for middleware mount coverage. Each variant is a
/// concatenation of literal characters and bounded one-or-more character sets.
/// Explore the pair of reachable subsets, using a finite alphabet partition:
/// all explicit literal characters, the delimiter, and one representative of
/// all remaining characters. No generated regex or backtracking is executed.
/// An exhausted proof budget returns false (never broaden a mount).
fn patterns_cover(source: &RoutePattern, target: &RoutePattern, prefix: bool) -> bool {
    use std::collections::{BTreeSet, HashSet, VecDeque};
    let mut source = source
        .variants
        .iter()
        .map(|s| path_atoms(s))
        .collect::<Vec<_>>();
    let target = target
        .variants
        .iter()
        .map(|s| path_atoms(s))
        .collect::<Vec<_>>();
    // A bare static string mount includes the exact path and all descendants.
    // An empty normalized path is the root mount.
    if prefix {
        let descendants = source
            .iter()
            .cloned()
            .map(|mut v| {
                if matches!(v.last(), Some(PathAtom::OptionalSlash)) {
                    v.pop();
                }
                if !v.is_empty() {
                    v.push(PathAtom::Exact('/'));
                }
                v.push(PathAtom::Consume {
                    slash: true,
                    repeat: true,
                });
                v
            })
            .collect::<Vec<_>>();
        source.extend(descendants);
    }
    let mut alphabet = BTreeSet::from(['/']);
    for atom in source.iter().chain(&target).flatten() {
        if let PathAtom::Exact(ch) = atom {
            alphabet.insert(*ch);
        }
    }
    // All other characters have identical behavior in these automata. Choose a
    // real non-delimiter scalar not already represented by a literal.
    if let Some(other) = (1..=0x10ffff)
        .filter_map(char::from_u32)
        .find(|c| !alphabet.contains(c))
    {
        alphabet.insert(other);
    }
    // Bounds apply to the product proof, not to actual routing. Large or
    // pathological definitions are conservatively not proven to be covered.
    if alphabet.len() > 1024 {
        return false;
    }
    type State = Vec<(usize, usize)>;
    fn closure(patterns: &[Vec<PathAtom>], states: State) -> State {
        let mut result = BTreeSet::new();
        for (variant, mut index) in states {
            result.insert((variant, index));
            while matches!(
                patterns[variant].get(index),
                Some(PathAtom::Consume { repeat: true, .. } | PathAtom::OptionalSlash)
            ) {
                index += 1;
                result.insert((variant, index));
            }
        }
        result.into_iter().collect()
    }
    fn start(patterns: &[Vec<PathAtom>]) -> State {
        closure(patterns, (0..patterns.len()).map(|i| (i, 0)).collect())
    }
    fn accepts(patterns: &[Vec<PathAtom>], state: &State) -> bool {
        state
            .iter()
            .any(|(variant, index)| *index == patterns[*variant].len())
    }
    fn advance(patterns: &[Vec<PathAtom>], state: &State, ch: char) -> State {
        let next = state
            .iter()
            .filter_map(|&(variant, index)| match patterns[variant].get(index) {
                Some(PathAtom::Exact(expected)) if *expected == ch => Some((variant, index + 1)),
                Some(PathAtom::OptionalSlash) if ch == '/' => Some((variant, index + 1)),
                Some(PathAtom::Consume { slash, repeat }) if *slash || ch != '/' => {
                    Some((variant, if *repeat { index } else { index + 1 }))
                }
                _ => None,
            })
            .collect();
        closure(patterns, next)
    }
    let initial = (start(&source), start(&target));
    let mut seen = HashSet::from([initial.clone()]);
    let mut work = VecDeque::from([initial]);
    let mut budget = 200_000usize;
    while let Some((a, b)) = work.pop_front() {
        if accepts(&target, &b) && !accepts(&source, &a) {
            return false;
        }
        for &ch in &alphabet {
            let cost = a.len().saturating_add(b.len()).max(1);
            let Some(next_budget) = budget.checked_sub(cost) else {
                return false;
            };
            budget = next_budget;
            let b_next = advance(&target, &b, ch);
            if b_next.is_empty() {
                continue;
            }
            let next = (advance(&source, &a, ch), b_next);
            if seen.insert(next.clone()) {
                if seen.len() > 4096 {
                    return false;
                }
                work.push_back(next);
            }
        }
    }
    true
}

fn mixed_paths_overlap(a: &[Segment], b: &[Segment], budget: &mut usize) -> bool {
    let a = path_atoms(a);
    let b = path_atoms(b);
    let mut pending = vec![(0usize, 0usize)];
    let mut seen = std::collections::HashSet::new();
    while let Some((i, j)) = pending.pop() {
        if !seen.insert((i, j)) {
            continue;
        }
        if *budget == 0 {
            return true;
        }
        *budget -= 1;
        if i == a.len() && j == b.len() {
            return true;
        }
        let left = a.get(i);
        let right = b.get(j);
        let lr = matches!(left, Some(PathAtom::Consume { repeat: true, .. }));
        let rr = matches!(right, Some(PathAtom::Consume { repeat: true, .. }));
        if lr || matches!(left, Some(PathAtom::OptionalSlash)) {
            pending.push((i + 1, j));
        }
        if rr || matches!(right, Some(PathAtom::OptionalSlash)) {
            pending.push((i, j + 1));
        }
        let (Some(left), Some(right)) = (left, right) else {
            continue;
        };
        let compatible = match (left, right) {
            (PathAtom::Exact(l), PathAtom::Exact(r)) => l == r,
            (PathAtom::OptionalSlash, PathAtom::Exact(c))
            | (PathAtom::Exact(c), PathAtom::OptionalSlash) => *c == '/',
            (PathAtom::OptionalSlash, PathAtom::Consume { slash, .. })
            | (PathAtom::Consume { slash, .. }, PathAtom::OptionalSlash) => *slash,
            (PathAtom::OptionalSlash, PathAtom::OptionalSlash) => true,
            (PathAtom::Exact(c), PathAtom::Consume { slash, .. })
            | (PathAtom::Consume { slash, .. }, PathAtom::Exact(c)) => *slash || *c != '/',
            _ => true,
        };
        if compatible {
            pending.push((if lr { i } else { i + 1 }, if rr { j } else { j + 1 }));
        }
    }
    false
}
pub struct RouteConflictDetector;
impl RouteConflictDetector {
    pub fn tokenizePath(rawPath: &str) -> Vec<PathSegment> {
        if shape(rawPath).is_none() || RoutePattern::compile(rawPath).is_err() {
            return split_path(rawPath);
        }
        let path = rawPath;
        // Matching expands optional groups into alternatives. Ranking keeps the
        // groups in their original position and marks which parts are optional.
        // For example, :id{.:format} has only one required parameter.
        let mut segments = Vec::new();
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut depth = 0usize;
        let mut chars = path.chars().peekable();
        while let Some(character) = chars.next() {
            if character == '\\' {
                literal.push(chars.next().expect("validated route escape"));
                continue;
            }
            if !matches!(character, '/' | '{' | '}' | ':' | '*') {
                literal.push(character);
                continue;
            }
            if !literal.is_empty() {
                parts.push((Part::Literal(std::mem::take(&mut literal)), depth != 0));
            }
            match character {
                '/' if !parts.is_empty() => {
                    segments.push(Self::classifySegment(&parts));
                    parts.clear();
                }
                '{' => depth += 1,
                '}' => depth -= 1,
                ':' | '*' => {
                    let name = parse_name(&mut chars).expect("validated route parameter");
                    let part = if character == ':' {
                        Part::Param(name)
                    } else {
                        Part::Wildcard(name)
                    };
                    parts.push((part, depth != 0));
                }
                _ => {}
            }
        }
        if !literal.is_empty() {
            parts.push((Part::Literal(literal), depth != 0));
        }
        if !parts.is_empty() {
            segments.push(Self::classifySegment(&parts));
        }
        segments
    }
    fn classifySegment(parts: &[(Part, bool)]) -> PathSegment {
        if let Some((Part::Wildcard(name), _)) = parts.first() {
            return PathSegment {
                kind: SegmentKind::Wildcard,
                value: name.clone(),
            };
        }
        let all_optional = parts.iter().all(|(_, optional)| *optional);
        let mut required = parts
            .iter()
            .filter(|(_, optional)| all_optional || !optional);
        if let (Some((Part::Param(name), _)), None) = (required.next(), required.next()) {
            return PathSegment {
                kind: SegmentKind::Param,
                value: name.clone(),
            };
        }
        let mut kind = SegmentKind::Literal;
        let mut value = String::new();
        for (part, _) in parts {
            match part {
                Part::Literal(text) => value.push_str(text),
                Part::Param(name) | Part::Wildcard(name) => {
                    kind = SegmentKind::Mixed;
                    value.push(if matches!(part, Part::Param(_)) {
                        ':'
                    } else {
                        '*'
                    });
                    if valid_name(name) {
                        value.push_str(name);
                    } else {
                        value.push_str(&serde_json::to_string(name).expect("parameter name"));
                    }
                }
            }
        }
        if matches!(parts, [(Part::Param(_), _)]) {
            kind = SegmentKind::Param;
        }
        PathSegment { kind, value }
    }
    pub fn pathsHaveSameShape(leftPath: &str, rightPath: &str) -> bool {
        matches!((shape(leftPath),shape(rightPath)), (Some(a),Some(b)) if a == b)
    }
    pub fn pathsCanOverlap(leftPath: &str, rightPath: &str) -> bool {
        comparable_overlap(&comparable(leftPath), &comparable(rightPath))
    }
}

impl RouteConflictDetector {
    /// Native overlap diagnostics for registered route patterns. Host matching
    /// uses the same supported grammar as registration; version overlap is conservative.
    pub fn detect(
        routes: &[super::interfaces::resolved_route_interface::ResolvedRoute],
        versioningOptions: Option<&crate::application_config::VersioningOptions>,
        caseSensitive: bool,
    ) -> Vec<super::interfaces::route_conflict_interface::RouteConflict> {
        use super::interfaces::route_conflict_interface::{RouteConflict, RouteConflictKind};
        let mut compiled = std::collections::HashMap::new();
        for route in routes {
            compiled.entry(route.path.as_str()).or_insert_with(|| {
                if caseSensitive {
                    comparable(&route.path)
                } else {
                    comparable(&route.path.to_lowercase())
                }
            });
        }
        let mut out = vec![];
        use super::interfaces::resolved_route_interface::HostValue::{Matcher, Pattern};
        let hosts: Vec<_> = routes.iter().map(|r| r.hostValues()).collect();
        let same = |x, y| match (x, y) {
            (Pattern(a), Pattern(b)) => a == b,
            (Matcher(a), Matcher(b)) => a.sameMatcher(b),
            _ => false,
        };
        let overlap = |x, y| match (x, y) {
            (Pattern(a), Pattern(b)) => Self::hostsCanOverlap(Some(a), Some(b)),
            (Matcher(_), Matcher(_)) => true,
            (Matcher(m), Pattern(h)) | (Pattern(h), Matcher(m)) => {
                Self::regExpCanMatchHost(m, Some(h))
            }
        };
        for (i, a) in routes.iter().enumerate() {
            for (j, b) in routes.iter().enumerate().skip(i + 1) {
                if !a.method.eq_ignore_ascii_case(&b.method)
                    && !a.method.eq_ignore_ascii_case("ALL")
                    && !b.method.eq_ignore_ascii_case("ALL")
                {
                    continue;
                }
                if !Self::versionsCanOverlap(&a.version, &b.version, versioningOptions) {
                    continue;
                }
                let (overlaps, same_hosts) = match (&hosts[i], &hosts[j]) {
                    (None, None) => (true, true),
                    (Some(left), Some(right)) => (
                        left.iter().any(|&x| right.iter().any(|&y| overlap(x, y))),
                        left.iter().all(|&x| right.iter().any(|&y| same(x, y)))
                            && right.iter().all(|&y| left.iter().any(|&x| same(x, y))),
                    ),
                    _ => (true, false),
                };
                if !overlaps {
                    continue;
                }
                if !comparable_overlap(&compiled[a.path.as_str()], &compiled[b.path.as_str()]) {
                    continue;
                }
                let same_path = a.path == b.path
                    || (!caseSensitive && a.path.to_lowercase() == b.path.to_lowercase());
                let identical = a.method.eq_ignore_ascii_case(&b.method)
                    && same_path
                    && same_hosts
                    && Self::versionsAreIdentical(&a.version, &b.version, versioningOptions);
                let label = |route: &super::interfaces::resolved_route_interface::ResolvedRoute| {
                    match &route.instanceWrapper {
                        Some(wrapper) => format!("{}#{}", wrapper.name, route.methodName),
                        None => route.controllerName.as_ref().map_or_else(
                            || route.methodName.clone(),
                            |name| format!("{}#{}", name, route.methodName),
                        ),
                    }
                };
                let winner = label(a);
                let shadowed = label(b);
                out.push(RouteConflict {
                    winner: i,
                    shadowed: j,
                    kind: if identical {
                        RouteConflictKind::Duplicate
                    } else {
                        RouteConflictKind::Shadow
                    },
                    path: if identical {
                        crate::errors::messages::DUPLICATE_ROUTE_MESSAGE(
                            &a.method, &a.path, &winner, &shadowed,
                        )
                    } else {
                        crate::errors::messages::SHADOWED_ROUTE_MESSAGE(
                            &a.method, &b.path, &shadowed, &a.path, &winner,
                        )
                    },
                });
            }
        }
        out
    }
    fn regExpCanMatchHost(
        matcher: &super::interfaces::resolved_route_interface::HostMatcher,
        host: Option<&str>,
    ) -> bool {
        let Some(host) = host.filter(|s| !s.is_empty()) else {
            return true;
        };
        // A failed custom matcher cannot establish disjointness.
        let test = |name: &str| !matches!(matcher.matches(name), Ok(None));
        if test(host) {
            return true;
        }
        let Ok(variants) = expand_groups(host) else {
            return test(&host.to_lowercase());
        };
        variants.into_iter().any(|variant| {
            let mut name = String::new();
            match parse_segment(&variant) {
                Ok(Segment::Wildcard(key)) => name = format!("*{key}"),
                Ok(Segment::Parts(parts)) => {
                    for part in parts {
                        match part {
                            Part::Literal(text) => name.push_str(&text),
                            Part::Param(key) => {
                                name.push(':');
                                name.push_str(&key);
                            }
                            Part::Wildcard(key) => {
                                name.push('*');
                                name.push_str(&key);
                            }
                        }
                    }
                }
                Err(_) => name = variant,
            }
            let folded = name.to_lowercase();
            folded != host && test(&folded)
        })
    }
    fn hostsHaveSameShape(a: Option<&str>, b: Option<&str>) -> bool {
        match (a.filter(|s| !s.is_empty()), b.filter(|s| !s.is_empty())) {
            (None, None) => true,
            (Some(a), Some(b)) if a.eq_ignore_ascii_case(b) => true,
            (Some(a), Some(b)) if a.starts_with('[') && b.starts_with('[') => {
                crate::adapters::http_adapter::requestHostname(a)
                    == crate::adapters::http_adapter::requestHostname(b)
            }
            (Some(a), Some(b)) if !a.starts_with('[') && !b.starts_with('[') => {
                Self::pathsHaveSameShape(
                    &format!("/{}", a.to_ascii_lowercase()),
                    &format!("/{}", b.to_ascii_lowercase()),
                )
            }
            _ => false,
        }
    }
    fn hostsCanOverlap(a: Option<&str>, b: Option<&str>) -> bool {
        let (Some(a), Some(b)) = (a.filter(|s| !s.is_empty()), b.filter(|s| !s.is_empty())) else {
            return true;
        };
        if a.eq_ignore_ascii_case(b) {
            return true;
        }
        if a.starts_with('[') || b.starts_with('[') {
            return a.starts_with('[')
                && b.starts_with('[')
                && Self::hostsHaveSameShape(Some(a), Some(b));
        }
        // Conservative overlap check for parameterized/optional hosts. A literal
        // pair remains disjoint; dynamic patterns are compared as route patterns.
        Self::pathsCanOverlap(
            &format!("/{}", a.to_ascii_lowercase()),
            &format!("/{}", b.to_ascii_lowercase()),
        )
    }
    fn versionsAreIdentical(
        left: &Option<Vec<Option<String>>>,
        right: &Option<Vec<Option<String>>>,
        options: Option<&crate::application_config::VersioningOptions>,
    ) -> bool {
        if options.is_none_or(|v| v.strategy.is_uri()) {
            return true;
        }
        match (left, right) {
            (None, None) => true,
            (Some(a), Some(b)) => a.len() == b.len() && a.iter().all(|v| b.contains(v)),
            _ => false,
        }
    }
    fn versionsCanOverlap(
        left: &Option<Vec<Option<String>>>,
        right: &Option<Vec<Option<String>>>,
        options: Option<&crate::application_config::VersioningOptions>,
    ) -> bool {
        if options.is_none_or(|v| v.strategy.is_uri()) {
            return true;
        }
        let (Some(a), Some(b)) = (left, right) else {
            return true;
        };
        (a.len() == 1 && a[0].is_none())
            || (b.len() == 1 && b[0].is_none())
            || a.iter().any(|v| b.contains(v))
    }
    pub fn filterSortResolvedShadows(
        conflicts: Vec<super::interfaces::route_conflict_interface::RouteConflict>,
        declarationOrder: &[usize],
    ) -> Vec<super::interfaces::route_conflict_interface::RouteConflict> {
        conflicts
            .into_iter()
            .filter(|c| {
                c.kind != super::interfaces::route_conflict_interface::RouteConflictKind::Shadow
                    || declarationOrder.get(c.winner) < declarationOrder.get(c.shadowed)
            })
            .collect()
    }
    pub fn handle(
        conflicts: &[super::interfaces::route_conflict_interface::RouteConflict],
        policy: Option<crate::application_config::RouteConflictPolicy>,
    ) -> Result<(), String> {
        Self::handleWithLogger(conflicts, policy, |message| {
            nest_common::Logger::new("RouterExplorer").warn(message);
        })
    }
    pub fn handleWithLogger(
        conflicts: &[super::interfaces::route_conflict_interface::RouteConflict],
        policy: Option<crate::application_config::RouteConflictPolicy>,
        mut warn: impl FnMut(&str),
    ) -> Result<(), String> {
        use crate::application_config::RouteConflictPolicyLevel;
        let Some(policy) = policy else {
            return Ok(());
        };
        let mut errors = Vec::new();
        for conflict in conflicts {
            match policy.level(conflict.kind) {
                RouteConflictPolicyLevel::Off => {}
                RouteConflictPolicyLevel::Warn => warn(&conflict.path),
                RouteConflictPolicyLevel::Error => errors.push(conflict.path.clone()),
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(crate::errors::exceptions::RouteConflictException::new(&errors).to_string())
        }
    }
}

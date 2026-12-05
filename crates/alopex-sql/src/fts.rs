#[cfg(not(target_family = "wasm"))]
mod plugin;
use std::collections::{BTreeMap, BTreeSet};

const MAX_DOCUMENT_BYTES: usize = 1024 * 1024;
const MAX_QUERY_BYTES: usize = 4096;
const MAX_TOKENS: usize = 65_536;
const MAX_QUERY_TERMS: usize = 1024;
const MAX_QUERY_DEPTH: usize = 64;

pub const INDEX_FORMAT_VERSION: &str = "1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub text: String,
    pub position: usize,
    pub position_length: usize,
    pub start: usize,
    pub end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Query {
    Term { text: String, prefix: bool },
    Not(Box<Query>),
    And(Box<Query>, Box<Query>),
    Or(Box<Query>, Box<Query>),
    Phrase(Box<Query>, Box<Query>),
}

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenizePurpose {
    Document = 1,
    Query = 2,
    Prefix = 3,
    Highlight = 4,
}

pub fn tokenize(config: &str, input: &str) -> Result<Vec<Token>, String> {
    tokenize_for(config, input, TokenizePurpose::Document)
}

pub fn tokenize_for(
    config: &str,
    input: &str,
    purpose: TokenizePurpose,
) -> Result<Vec<Token>, String> {
    let analyzer = analyzer(config)?;
    if input.len() > MAX_DOCUMENT_BYTES {
        return Err("document exceeds 1048576 bytes".into());
    }
    let tokens = match analyzer.tokens {
        AnalyzerFn::Legacy(tokens) => tokens(analyzer.name, input)?,
        AnalyzerFn::WithPurpose(tokens) => tokens(analyzer.name, input, purpose)?,
    };
    if tokens.len() > MAX_TOKENS {
        return Err("document exceeds 65536 tokens".into());
    }
    let mut previous = 0usize;
    for token in &tokens {
        let invalid_query_position =
            matches!(purpose, TokenizePurpose::Query | TokenizePurpose::Prefix)
                && (token.position_length != 1 || token.position > previous.saturating_add(1));
        if token.position == 0
            || token.position < previous
            || token.position_length == 0
            || token.position.checked_add(token.position_length).is_none()
            || invalid_query_position
            || token.text.is_empty()
            || token.start >= token.end
            || input.get(token.start..token.end).is_none()
        {
            return Err(format!("invalid token from analyzer '{}'", analyzer.name));
        }
        previous = token.position;
    }
    Ok(tokens)
}

type TokenizeFn = fn(&str, &str) -> Result<Vec<Token>, String>;

#[derive(Clone, Copy)]
enum AnalyzerFn {
    Legacy(TokenizeFn),
    WithPurpose(fn(&str, &str, TokenizePurpose) -> Result<Vec<Token>, String>),
}

#[derive(Clone, Copy)]
struct Analyzer {
    version: &'static str,
    name: &'static str,
    tokens: AnalyzerFn,
}

const ANALYZERS: &[Analyzer] = &[
    Analyzer {
        name: "simple",
        version: "1",
        tokens: AnalyzerFn::Legacy(unicode_runs),
    },
    Analyzer {
        name: "english",
        version: "1",
        tokens: AnalyzerFn::Legacy(unicode_runs),
    },
];

static EXTENSIONS: std::sync::RwLock<BTreeMap<&'static str, Analyzer>> =
    std::sync::RwLock::new(BTreeMap::new());

/// Register a deterministic, versioned analyzer for the lifetime of this process.
/// Names are lowercase ASCII identifiers and cannot replace an existing analyzer.
/// Token positions start at one and are emitted in nondecreasing order.
/// Offsets refer to original UTF-8 spans and may overlap.
/// Analyzers with compound expansions should use purpose-specific registration.
pub fn register_analyzer(
    name: &'static str,
    version: &'static str,
    tokens: fn(&str, &str) -> Result<Vec<Token>, String>,
) -> Result<(), String> {
    register(name, version, AnalyzerFn::Legacy(tokens))
}

/// Register an analyzer that distinguishes indexing, query terms, prefixes and highlights.
/// Query and prefix output use consecutive unit-length positions with optional alternatives.
/// Document and highlight output may use longer edges and must describe the same spans.
pub fn register_analyzer_with_purpose(
    name: &'static str,
    version: &'static str,
    tokens: fn(&str, &str, TokenizePurpose) -> Result<Vec<Token>, String>,
) -> Result<(), String> {
    register(name, version, AnalyzerFn::WithPurpose(tokens))
}

fn register(name: &'static str, version: &'static str, tokens: AnalyzerFn) -> Result<(), String> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        || version.is_empty()
    {
        return Err("invalid analyzer name or version".into());
    }
    let mut extensions = EXTENSIONS
        .write()
        .map_err(|_| "analyzer registry unavailable")?;
    if ANALYZERS.iter().any(|a| a.name == name) || extensions.contains_key(name) {
        return Err(format!("analyzer '{name}' is already registered"));
    }
    extensions.insert(
        name,
        Analyzer {
            name,
            version,
            tokens,
        },
    );
    Ok(())
}

fn analyzer(config: &str) -> Result<Analyzer, String> {
    if let Some(analyzer) = ANALYZERS
        .iter()
        .find(|a| a.name.eq_ignore_ascii_case(config))
    {
        return Ok(*analyzer);
    }
    if let Some(analyzer) = EXTENSIONS
        .read()
        .map_err(|_| "analyzer registry unavailable")?
        .get(config.to_ascii_lowercase().as_str())
        .copied()
    {
        return Ok(analyzer);
    }
    #[cfg(not(target_family = "wasm"))]
    if let Some(analyzer) = plugin::find(config)? {
        return Ok(analyzer);
    }
    Err(format!("unsupported text search configuration '{config}'"))
}

pub(crate) fn analyzer_version(config: &str) -> Result<&'static str, String> {
    Ok(analyzer(config)?.version)
}

fn unicode_runs(config: &str, input: &str) -> Result<Vec<Token>, String> {
    let mut output = Vec::new();
    let mut start = None;
    for (offset, ch) in input.char_indices() {
        if ch.is_alphanumeric() || ch == '_' {
            start.get_or_insert(offset);
        } else if let Some(token_start) = start.take() {
            push_token(config, input, token_start, offset, &mut output)?;
        }
    }
    if let Some(token_start) = start {
        push_token(config, input, token_start, input.len(), &mut output)?;
    }
    Ok(output)
}

fn push_token(
    config: &str,
    input: &str,
    start: usize,
    end: usize,
    output: &mut Vec<Token>,
) -> Result<(), String> {
    if output.len() >= MAX_TOKENS {
        return Err("document exceeds 65536 tokens".into());
    }
    output.push(Token {
        text: normalize(config, &input[start..end]),
        position: output.len() + 1,
        position_length: 1,
        start,
        end,
    });
    Ok(())
}

fn validate_config(config: &str) -> Result<(), String> {
    analyzer(config).map(|_| ())
}

fn normalize(config: &str, token: &str) -> String {
    let mut token = token.to_lowercase();
    if config.eq_ignore_ascii_case("english") && token.is_ascii() {
        for suffix in ["ing", "ed", "es", "s"] {
            if token.len() > suffix.len() + 2 && token.ends_with(suffix) {
                token.truncate(token.len() - suffix.len());
                break;
            }
        }
    }
    token
}

pub fn to_tsvector(config: &str, document: &str) -> Result<String, String> {
    let mut terms = BTreeMap::<String, Vec<usize>>::new();
    for token in tokenize(config, document)? {
        if token.position_length != 1 {
            return Err("TSVECTOR cannot represent tokens spanning multiple positions".into());
        }
        terms.entry(token.text).or_default().push(token.position);
    }
    Ok(terms
        .into_iter()
        .map(|(term, positions)| {
            format!(
                "'{}':{}",
                term.replace('\'', "''"),
                positions
                    .into_iter()
                    .map(|position| position.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            )
        })
        .collect::<Vec<_>>()
        .join(" "))
}

pub fn parse_tsquery(config: &str, input: &str) -> Result<Query, String> {
    validate_config(config)?;
    validate_query_input(input)?;
    let tokens = lex_query(config, input)?;
    if tokens.is_empty() {
        return Err("TSQUERY is empty".into());
    }
    if tokens
        .iter()
        .filter(|token| matches!(token, QueryToken::Term(_, _)))
        .count()
        > MAX_QUERY_TERMS
    {
        return Err("TSQUERY exceeds 1024 terms".into());
    }
    let mut parser = QueryParser { tokens, index: 0 };
    let query = parser.parse_or(0)?;
    if parser.index != parser.tokens.len() {
        return Err("TSQUERY contains an unexpected token".into());
    }
    validate_phrase_operands(&query, false)?;
    Ok(query)
}

fn validate_phrase_operands(query: &Query, in_phrase: bool) -> Result<(), String> {
    match query {
        Query::And(..) | Query::Not(_) if in_phrase => {
            return Err("TSQUERY phrase operands cannot contain AND or NOT".into());
        }
        Query::Phrase(left, right) => {
            validate_phrase_operands(left, true)?;
            validate_phrase_operands(right, true)?;
        }
        Query::And(left, right) | Query::Or(left, right) => {
            validate_phrase_operands(left, in_phrase)?;
            validate_phrase_operands(right, in_phrase)?;
        }
        Query::Not(inner) => validate_phrase_operands(inner, in_phrase)?,
        Query::Term { .. } => {}
    }
    Ok(())
}

pub fn plainto_tsquery(config: &str, input: &str) -> Result<Query, String> {
    validate_query_input(input)?;
    let tokens = tokenize_for(config, input, TokenizePurpose::Query)?;
    if tokens.len() > MAX_QUERY_TERMS {
        return Err("TSQUERY exceeds 1024 terms".into());
    }
    position_queries(&tokens, false)
}

pub fn websearch_to_tsquery(config: &str, input: &str) -> Result<Query, String> {
    validate_config(config)?;
    validate_query_input(input)?;
    let mut groups = Vec::<Vec<Query>>::new();
    let mut current = Vec::new();
    let mut chars = input.char_indices().peekable();
    while let Some((offset, ch)) = chars.next() {
        if ch.is_whitespace() {
            continue;
        }
        if matches!(ch, 'O' | 'o')
            && input[offset..]
                .get(..2)
                .is_some_and(|value| value.eq_ignore_ascii_case("OR"))
            && input[offset + 2..]
                .chars()
                .next()
                .is_none_or(char::is_whitespace)
        {
            chars.next();
            if current.is_empty() {
                return Err("TSQUERY has an empty OR branch".into());
            }
            groups.push(std::mem::take(&mut current));
            continue;
        }
        let negated = ch == '-';
        let first = if negated {
            chars
                .next()
                .ok_or_else(|| "TSQUERY has a dangling '-'".to_string())?
        } else {
            (offset, ch)
        };
        let query = if first.1 == '"' {
            let start = first.0 + first.1.len_utf8();
            let mut end = None;
            for (position, next) in chars.by_ref() {
                if next == '"' {
                    end = Some(position);
                    break;
                }
            }
            let end = end.ok_or_else(|| "TSQUERY has an unterminated quote".to_string())?;
            let terms = tokenize_for(config, &input[start..end], TokenizePurpose::Query)?;
            position_queries(&terms, true)?
        } else {
            let start = first.0;
            let mut end = input.len();
            while let Some(&(position, next)) = chars.peek() {
                if next.is_whitespace() {
                    end = position;
                    break;
                }
                chars.next();
            }
            let terms = tokenize_for(config, &input[start..end], TokenizePurpose::Query)?;
            position_queries(&terms, false)?
        };
        current.push(if negated {
            Query::Not(Box::new(query))
        } else {
            query
        });
    }
    if !current.is_empty() {
        groups.push(current);
    }
    if groups.is_empty() {
        return Err("TSQUERY is empty".into());
    }
    let query = groups
        .into_iter()
        .map(|group| and_queries(group.into_iter()))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .reduce(|left, right| Query::Or(Box::new(left), Box::new(right)))
        .ok_or_else(|| "TSQUERY is empty".to_string())?;
    if query_term_count(&query) > MAX_QUERY_TERMS {
        return Err("TSQUERY exceeds 1024 terms".into());
    }
    Ok(query)
}

fn validate_query_input(input: &str) -> Result<(), String> {
    if input.len() > MAX_QUERY_BYTES {
        Err("TSQUERY exceeds 4096 bytes".into())
    } else {
        Ok(())
    }
}

fn query_term_count(query: &Query) -> usize {
    match query {
        Query::Term { .. } => 1,
        Query::Not(query) => query_term_count(query),
        Query::And(left, right) | Query::Or(left, right) | Query::Phrase(left, right) => {
            query_term_count(left) + query_term_count(right)
        }
    }
}

fn position_queries(tokens: &[Token], phrase: bool) -> Result<Query, String> {
    if tokens.len() > MAX_QUERY_TERMS {
        return Err("TSQUERY exceeds 1024 terms".into());
    }
    tokens
        .chunk_by(|a, b| a.position == b.position)
        .map(|group| {
            group
                .iter()
                .map(|t| Query::Term {
                    text: t.text.clone(),
                    prefix: false,
                })
                .reduce(|a, b| Query::Or(Box::new(a), Box::new(b)))
                .unwrap()
        })
        .reduce(|a, b| {
            if phrase {
                Query::Phrase(Box::new(a), Box::new(b))
            } else {
                Query::And(Box::new(a), Box::new(b))
            }
        })
        .ok_or_else(|| "TSQUERY is empty".into())
}

fn and_queries(queries: impl Iterator<Item = Query>) -> Result<Query, String> {
    queries
        .reduce(|left, right| Query::And(Box::new(left), Box::new(right)))
        .ok_or_else(|| "TSQUERY is empty".into())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum QueryToken {
    Term(String, bool),
    And,
    Or,
    Not,
    Phrase,
    Left,
    Right,
}

fn lex_query(config: &str, input: &str) -> Result<Vec<QueryToken>, String> {
    let mut output = Vec::new();
    let mut index = 0;
    while index < input.len() {
        let ch = input[index..].chars().next().unwrap();
        if ch.is_whitespace() {
            index += ch.len_utf8();
            continue;
        }
        let token = match ch {
            '&' => QueryToken::And,
            '|' => QueryToken::Or,
            '!' => QueryToken::Not,
            '(' => QueryToken::Left,
            ')' => QueryToken::Right,
            '<' if input[index..].starts_with("<->") => {
                index += 2;
                QueryToken::Phrase
            }
            _ if ch.is_alphanumeric() || ch == '_' => {
                let start = index;
                index += ch.len_utf8();
                while index < input.len() {
                    let next = input[index..].chars().next().unwrap();
                    if !(next.is_alphanumeric() || next == '_') {
                        break;
                    }
                    index += next.len_utf8();
                }
                let end = index;
                let prefix = input[index..].starts_with(":*");
                if prefix {
                    index += 2;
                }
                let terms = tokenize_for(
                    config,
                    &input[start..end],
                    if prefix {
                        TokenizePurpose::Prefix
                    } else {
                        TokenizePurpose::Query
                    },
                )?;
                if terms.is_empty() {
                    return Err("TSQUERY contains an empty term".into());
                }
                let grouped = terms.len() > 1;
                if grouped {
                    output.push(QueryToken::Left);
                }
                let last_position = terms.last().unwrap().position;
                for (i, group) in terms.chunk_by(|a, b| a.position == b.position).enumerate() {
                    if i > 0 {
                        output.push(QueryToken::Phrase);
                    }
                    if group.len() > 1 {
                        output.push(QueryToken::Left);
                    }
                    for (j, term) in group.iter().enumerate() {
                        if j > 0 {
                            output.push(QueryToken::Or);
                        }
                        output.push(QueryToken::Term(
                            term.text.clone(),
                            prefix && term.position == last_position,
                        ));
                    }
                    if group.len() > 1 {
                        output.push(QueryToken::Right);
                    }
                }
                if grouped {
                    output.push(QueryToken::Right);
                }
                continue;
            }
            _ => return Err(format!("TSQUERY contains unsupported character '{ch}'")),
        };
        output.push(token);
        index += ch.len_utf8();
    }
    Ok(output)
}

struct QueryParser {
    tokens: Vec<QueryToken>,
    index: usize,
}

impl QueryParser {
    fn parse_or(&mut self, depth: usize) -> Result<Query, String> {
        let mut query = self.parse_and(depth + 1)?;
        while self.take(&QueryToken::Or) {
            query = Query::Or(Box::new(query), Box::new(self.parse_and(depth + 1)?));
        }
        Ok(query)
    }

    fn parse_and(&mut self, depth: usize) -> Result<Query, String> {
        let mut query = self.parse_phrase(depth + 1)?;
        while self.take(&QueryToken::And) {
            query = Query::And(Box::new(query), Box::new(self.parse_phrase(depth + 1)?));
        }
        Ok(query)
    }

    fn parse_phrase(&mut self, depth: usize) -> Result<Query, String> {
        let mut query = self.parse_unary(depth + 1)?;
        while self.take(&QueryToken::Phrase) {
            query = Query::Phrase(Box::new(query), Box::new(self.parse_unary(depth + 1)?));
        }
        Ok(query)
    }

    fn parse_unary(&mut self, depth: usize) -> Result<Query, String> {
        if depth > MAX_QUERY_DEPTH {
            return Err("TSQUERY exceeds nesting depth 64".into());
        }
        if self.take(&QueryToken::Not) {
            return Ok(Query::Not(Box::new(self.parse_unary(depth + 1)?)));
        }
        match self.tokens.get(self.index).cloned() {
            Some(QueryToken::Term(text, prefix)) => {
                self.index += 1;
                Ok(Query::Term { text, prefix })
            }
            Some(QueryToken::Left) => {
                self.index += 1;
                let query = self.parse_or(depth + 1)?;
                if !self.take(&QueryToken::Right) {
                    return Err("TSQUERY is missing ')'".into());
                }
                Ok(query)
            }
            _ => Err("TSQUERY expects a term".into()),
        }
    }

    fn take(&mut self, expected: &QueryToken) -> bool {
        if self.tokens.get(self.index) == Some(expected) {
            self.index += 1;
            true
        } else {
            false
        }
    }
}

pub fn format_query(query: &Query) -> String {
    format_query_precedence(query, 0)
}

fn format_query_precedence(query: &Query, parent: u8) -> String {
    let (precedence, value) = match query {
        Query::Term { text, prefix } => (5, format!("{text}{}", if *prefix { ":*" } else { "" })),
        Query::Not(query) => (4, format!("!{}", format_query_precedence(query, 4))),
        Query::Phrase(left, right) => (
            3,
            format!(
                "{} <-> {}",
                format_query_precedence(left, 3),
                format_query_precedence(right, 3)
            ),
        ),
        Query::And(left, right) => (
            2,
            format!(
                "{} & {}",
                format_query_precedence(left, 2),
                format_query_precedence(right, 2)
            ),
        ),
        Query::Or(left, right) => (
            1,
            format!(
                "{} | {}",
                format_query_precedence(left, 1),
                format_query_precedence(right, 1)
            ),
        ),
    };
    if precedence < parent {
        format!("({value})")
    } else {
        value
    }
}

pub fn matches_query(tokens: &[Token], query: &Query) -> bool {
    !positions(tokens, query).is_empty()
}

fn positions(tokens: &[Token], query: &Query) -> BTreeSet<(usize, usize)> {
    match query {
        Query::Term { text, prefix } => tokens
            .iter()
            .filter(|token| {
                if *prefix {
                    token.text.starts_with(text)
                } else {
                    token.text == *text
                }
            })
            .map(|token| (token.position, token.position + (token.position_length - 1)))
            .collect(),
        Query::Not(query) => positions(tokens, query)
            .is_empty()
            .then_some((0, 0))
            .into_iter()
            .collect(),
        Query::And(left, right) => {
            let left_positions = positions(tokens, left);
            if left_positions.is_empty() || positions(tokens, right).is_empty() {
                BTreeSet::new()
            } else {
                left_positions
            }
        }
        Query::Or(left, right) => positions(tokens, left)
            .union(&positions(tokens, right))
            .copied()
            .collect(),
        Query::Phrase(left, right) => {
            let right = positions(tokens, right);
            let mut spans = BTreeSet::new();
            for (start, end) in positions(tokens, left) {
                if let Some(next) = end.checked_add(1) {
                    for &(_, last) in right.range((next, 0)..=(next, usize::MAX)) {
                        spans.insert((start, last));
                    }
                }
            }
            spans
        }
    }
}

pub fn index_terms(query: &Query, output: &mut BTreeSet<String>) -> bool {
    match query {
        Query::Term {
            text,
            prefix: false,
        } => {
            output.insert(text.clone());
            true
        }
        Query::Term { prefix: true, .. } | Query::Not(_) => false,
        Query::And(left, right) | Query::Or(left, right) | Query::Phrase(left, right) => {
            index_terms(left, output) && index_terms(right, output)
        }
    }
}

pub fn rank(tokens: &[Token], query: &Query) -> f64 {
    if !matches_query(tokens, query) || tokens.is_empty() {
        return 0.0;
    }
    let covered = covered_positions(tokens.iter());
    let matched = covered_positions(
        tokens
            .iter()
            .filter(|token| positive_token_match(query, &token.text)),
    );
    matched as f64 / covered as f64
}

fn covered_positions<'a>(tokens: impl Iterator<Item = &'a Token>) -> u128 {
    let mut covered = 0;
    let mut end = 0;
    for token in tokens {
        // The exclusive end can be one past usize::MAX for an existing TSVECTOR.
        let start = token.position as u128;
        let next_end = start + token.position_length as u128;
        covered += next_end.saturating_sub(end.max(start));
        end = end.max(next_end);
    }
    covered
}

fn positive_token_match(query: &Query, token: &str) -> bool {
    match query {
        Query::Term { text, prefix } => {
            if *prefix {
                token.starts_with(text)
            } else {
                token == text
            }
        }
        Query::Not(_) => false,
        Query::And(left, right) | Query::Or(left, right) | Query::Phrase(left, right) => {
            positive_token_match(left, token) || positive_token_match(right, token)
        }
    }
}

fn merged_highlight_spans(document: &str, tokens: &[Token], query: &Query) -> Vec<(usize, usize)> {
    let mut raw = tokens
        .iter()
        .filter(|token| {
            token.start < token.end
                && token.end <= document.len()
                && document.is_char_boundary(token.start)
                && document.is_char_boundary(token.end)
                && positive_token_match(query, &token.text)
        })
        .map(|token| (token.start, token.end))
        .collect::<Vec<_>>();
    raw.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(raw.len());
    for (start, end) in raw {
        if let Some((_, prev_end)) = merged.last_mut()
            && start < *prev_end
        {
            *prev_end = (*prev_end).max(end);
        } else if merged.last().is_some_and(|&(s, e)| s == start && e == end) {
            continue;
        } else {
            merged.push((start, end));
        }
    }
    merged
}

pub(crate) fn headline_from_tokens(
    document: &str,
    tokens: &[Token],
    query: &Query,
) -> Result<String, String> {
    let spans = merged_highlight_spans(document, tokens, query);
    let expected_len = document.len().saturating_add(spans.len().saturating_mul(7));
    if expected_len > MAX_DOCUMENT_BYTES {
        return Err("headline exceeds 1048576 bytes".into());
    }
    let mut output = String::with_capacity(expected_len);
    let mut cursor = 0;
    for (start, end) in spans {
        output.push_str(&document[cursor..start]);
        output.push_str("<b>");
        output.push_str(&document[start..end]);
        output.push_str("</b>");
        cursor = end;
    }
    output.push_str(&document[cursor..]);
    Ok(output)
}

pub fn headline(config: &str, document: &str, query: &Query) -> Result<String, String> {
    let tokens = tokenize_for(config, document, TokenizePurpose::Highlight)?;
    headline_from_tokens(document, &tokens, query)
}

pub fn parse_tsvector(input: &str) -> Result<Vec<Token>, String> {
    if input.len() > MAX_DOCUMENT_BYTES {
        return Err("TSVECTOR exceeds 1048576 bytes".into());
    }
    let mut tokens = Vec::new();
    for entry in input.split_whitespace() {
        let (term, positions) = entry
            .rsplit_once(':')
            .ok_or_else(|| "invalid TSVECTOR entry".to_string())?;
        let term = term
            .strip_prefix('\'')
            .and_then(|value| value.strip_suffix('\''))
            .ok_or_else(|| "invalid TSVECTOR term".to_string())?
            .replace("''", "'");
        for position in positions.split(',') {
            if tokens.len() >= MAX_TOKENS {
                return Err("TSVECTOR exceeds 65536 positions".into());
            }
            let position = position
                .parse::<usize>()
                .map_err(|_| "invalid TSVECTOR position".to_string())?;
            tokens.push(Token {
                text: term.clone(),
                position,
                position_length: 1,
                start: 0,
                end: 0,
            });
        }
    }
    tokens.sort_by_key(|token| token.position);
    Ok(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compound_edge_preserves_phrase_adjacency() {
        let mut tokens = tokenize("simple", "new york station").unwrap();
        tokens.insert(
            0,
            Token {
                text: "nyc".into(),
                position: 1,
                position_length: 2,
                start: 0,
                end: 8,
            },
        );
        for (input, expected) in [
            ("nyc <-> station", true),
            ("new <-> york <-> station", true),
            ("new <-> station", false),
            ("nyc <-> york", false),
        ] {
            let query = parse_tsquery("simple", input).unwrap();
            assert_eq!(matches_query(&tokens, &query), expected, "{input}");
        }
        let query = parse_tsquery("simple", "nyc | new").unwrap();
        assert_eq!(rank(&tokens, &query), 2.0 / 3.0);
    }

    #[test]
    fn rank_preserves_largest_legacy_vector_position() {
        let vector = format!("'x':{}", usize::MAX);
        let tokens = parse_tsvector(&vector).unwrap();
        let query = parse_tsquery("simple", "x").unwrap();
        assert_eq!(rank(&tokens, &query), 1.0);
    }

    #[test]
    fn rank_counts_same_position_alternatives_once() {
        let mut tokens = tokenize("simple", "tokyo station").unwrap();
        let mut alternative = tokens[0].clone();
        alternative.text = "capital".into();
        tokens.insert(1, alternative);

        for text in ["tokyo", "capital", "tokyo | capital"] {
            let query = parse_tsquery("simple", text).unwrap();
            assert_eq!(rank(&tokens, &query), 0.5, "{text}");
        }
    }

    #[test]
    fn phrase_rejects_boolean_operands_without_positions() {
        for input in ["(a & b) <-> c", "a <-> (!b | c)", "!a <-> b"] {
            assert_eq!(
                parse_tsquery("simple", input).unwrap_err(),
                "TSQUERY phrase operands cannot contain AND or NOT",
                "{input}"
            );
        }

        let tokens = tokenize("simple", "a b c").unwrap();
        for input in ["(a | x) <-> b <-> c", "a <-> b & !x"] {
            let query = parse_tsquery("simple", input).unwrap();
            assert!(matches_query(&tokens, &query), "{input}");
        }
    }

    #[test]
    fn phrase_tracks_the_rightmost_position() {
        let tokens = tokenize("simple", "one two three").unwrap();
        let query = parse_tsquery("simple", "one <-> two <-> three").unwrap();
        assert!(matches_query(&tokens, &query));
    }

    #[test]
    fn vector_round_trip_preserves_rank() {
        let vector = to_tsvector("simple", "the quick brown fox").unwrap();
        let query = plainto_tsquery("simple", "quick fox").unwrap();
        assert_eq!(rank(&parse_tsvector(&vector).unwrap(), &query), 0.5);
    }

    #[test]
    fn public_resource_limits_fail_closed() {
        assert!(tokenize("simple", &"x".repeat(MAX_DOCUMENT_BYTES + 1)).is_err());
        assert!(parse_tsquery("simple", &"x".repeat(MAX_QUERY_BYTES + 1)).is_err());
    }
}

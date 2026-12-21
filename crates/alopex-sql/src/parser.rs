use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::{Mutex, OnceLock};

use crate::ast::{Expr, Statement};
use crate::dialect::Dialect;
use crate::error::Result;

const PARSED_SQL_CACHE_LIMIT: usize = 16;
const PARSED_SQL_CACHE_MAX_BYTES: usize = 4096;

struct ParsedSqlCache {
    entries: VecDeque<(String, Vec<Statement>)>,
}

fn parsed_sql_cache() -> &'static Mutex<ParsedSqlCache> {
    static CACHE: OnceLock<Mutex<ParsedSqlCache>> = OnceLock::new();
    CACHE.get_or_init(|| {
        Mutex::new(ParsedSqlCache {
            entries: VecDeque::new(),
        })
    })
}

#[cfg(test)]
std::thread_local! {
    static PARSED_SQL_CACHE_HITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn parse_cache_hits() -> usize {
    PARSED_SQL_CACHE_HITS.with(|hits| hits.get())
}

fn cached_parse(sql: &str) -> Option<Vec<Statement>> {
    if sql.len() > PARSED_SQL_CACHE_MAX_BYTES {
        return None;
    }
    let cache = parsed_sql_cache()
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let hit = cache
        .entries
        .iter()
        .find(|(key, _)| key == sql)
        .map(|(_, statements)| statements.clone());
    if hit.is_some() {
        #[cfg(test)]
        PARSED_SQL_CACHE_HITS.with(|hits| hits.set(hits.get() + 1));
    }
    hit
}

fn store_parse(sql: &str, statements: &[Statement]) {
    if sql.len() > PARSED_SQL_CACHE_MAX_BYTES {
        return;
    }
    let mut cache = parsed_sql_cache()
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    if cache.entries.iter().any(|(key, _)| key == sql) {
        return;
    }
    if cache.entries.len() == PARSED_SQL_CACHE_LIMIT {
        cache.entries.pop_front();
    }
    cache
        .entries
        .push_back((sql.to_string(), statements.to_vec()));
}

#[derive(Debug, Clone)]
pub struct Parser<'a> {
    _dialect: PhantomData<&'a dyn Dialect>,
}

impl<'a> Parser<'a> {
    pub fn parse_sql(_dialect: &'a dyn Dialect, sql: &str) -> Result<Vec<Statement>> {
        if let Some(statements) = cached_parse(sql) {
            return Ok(statements);
        }
        let statements = crate::nim_bridge::parse_sql(sql)?;
        store_parse(sql, &statements);
        Ok(statements)
    }

    pub fn parse_expression_sql(_dialect: &'a dyn Dialect, sql: &str) -> Result<Expr> {
        crate::nim_bridge::parse_expression_sql(sql)
    }
}

#[cfg(test)]
mod tests {
    use super::{PARSED_SQL_CACHE_MAX_BYTES, parse_cache_hits};
    use crate::Parser;
    use crate::dialect::AlopexDialect;

    #[test]
    fn repeated_short_sql_reuses_the_parsed_statements() {
        let sql = "SELECT 1";
        let before = parse_cache_hits();
        let first = Parser::parse_sql(&AlopexDialect, sql).expect("parse");
        let mid = parse_cache_hits();
        let second = Parser::parse_sql(&AlopexDialect, sql).expect("parse again");
        assert_eq!(parse_cache_hits(), mid + 1);
        assert!(mid == before || mid == before + 1);
        assert_eq!(
            serde_json::to_string(&first).expect("encode"),
            serde_json::to_string(&second).expect("encode")
        );

        let wide = format!("SELECT 1{}", " ".repeat(PARSED_SQL_CACHE_MAX_BYTES));
        let before = parse_cache_hits();
        Parser::parse_sql(&AlopexDialect, &wide).expect("long select");
        Parser::parse_sql(&AlopexDialect, &wide).expect("long select again");
        assert_eq!(parse_cache_hits(), before);

        let before = parse_cache_hits();
        assert!(Parser::parse_sql(&AlopexDialect, "SELECT FROM").is_err());
        assert!(Parser::parse_sql(&AlopexDialect, "SELECT FROM").is_err());
        assert_eq!(parse_cache_hits(), before);
    }
}

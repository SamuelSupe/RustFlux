use std::{fmt, iter::Peekable, vec::IntoIter};

use anyhow::{Context, Result, bail, ensure};
use arrow_schema::Schema;
use datafusion::sql::sqlparser::{
    ast::Value,
    dialect::MySqlDialect,
    tokenizer::{Token, Tokenizer, Whitespace},
};

mod literal;
use literal::Literal;

const MAX_QUERY_BYTES: usize = 16 * 1024;
const MAX_QUERY_TOKENS: usize = 512;
const MAX_FILTER_DEPTH: usize = 64;

pub fn compile(stream: &str, query: &str, schema: &Schema) -> Result<String> {
    ensure!(query.len() <= MAX_QUERY_BYTES, "DQL exceeds 16 KiB");
    // Retain escapes so the tokenizer's SQL-specific rules do not decode DQL literals.
    let tokens: Vec<_> = Tokenizer::new(&MySqlDialect {}, query)
        .with_unescape(false)
        .tokenize()
        .context("invalid DQL token")?
        .into_iter()
        .filter(|token| {
            !matches!(
                token,
                Token::Whitespace(Whitespace::Space | Whitespace::Newline | Whitespace::Tab)
            )
        })
        .collect();
    ensure!(tokens.len() <= MAX_QUERY_TOKENS, "DQL exceeds 512 tokens");
    let mut parser = Parser {
        tokens: tokens.into_iter().peekable(),
        schema,
        depth: 0,
    };
    ensure!(
        parser.keyword("L"),
        "DQL supports only the L:: log namespace"
    );
    parser.expect(Token::DoubleColon)?;
    ensure!(
        parser.identifier()?.0 == stream,
        "DQL source must match the pipeline stream"
    );
    parser.expect(Token::Colon)?;
    parser.expect(Token::LParen)?;
    let mut projections = parser.list(Parser::projection)?;
    parser.expect(Token::RParen)?;
    let filter = if parser.take(Token::LBrace) {
        let filter = parser.disjunction()?;
        parser.expect(Token::RBrace)?;
        Some(filter)
    } else {
        None
    };
    let group_by = if parser.keyword("by") {
        parser.list(Parser::identifier)?
    } else {
        Vec::new()
    };
    ensure!(
        parser.tokens.peek().is_none(),
        "unsupported DQL clause after projection, filter, or BY"
    );

    if projections.iter().any(|item| item.expr == SelectExpr::All) {
        ensure!(
            projections.len() == 1 && group_by.is_empty(),
            "DQL wildcard projection must stand alone without BY"
        );
    }
    for key in &group_by {
        if !projections
            .iter()
            .any(|item| matches!(&item.expr, SelectExpr::Column(column) if column == key))
        {
            projections.push(Projection {
                expr: SelectExpr::Column(key.clone()),
                alias: None,
            });
        }
    }
    let mut names = std::collections::BTreeSet::new();
    for item in &projections {
        let name = match (&item.alias, &item.expr) {
            (Some(alias), _) | (None, SelectExpr::Column(alias)) => alias.0.clone(),
            (None, expr) => expr.to_string(),
        };
        ensure!(
            names.insert(name),
            "DQL projection has duplicate output names"
        );
    }

    let columns = projections
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    let mut sql = format!("SELECT {} FROM input", columns.join(", "));
    if let Some(filter) = filter {
        use std::fmt::Write;
        write!(sql, " WHERE {filter}")?;
    }
    if !group_by.is_empty() {
        sql.push_str(" GROUP BY ");
        sql.push_str(
            &group_by
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    Ok(sql)
}

#[derive(Clone, PartialEq, Eq)]
struct Ident(String);

impl fmt::Display for Ident {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\"", self.0.replace('"', "\"\""))
    }
}

struct Projection {
    expr: SelectExpr,
    alias: Option<Ident>,
}

impl fmt::Display for Projection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.expr.fmt(f)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

#[derive(PartialEq, Eq)]
enum SelectExpr {
    All,
    Column(Ident),
    Aggregate(&'static str, Option<Ident>),
}

impl fmt::Display for SelectExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::All => f.write_str("*"),
            Self::Column(column) => column.fmt(f),
            Self::Aggregate(name, Some(column)) => write!(f, "{name}({column})"),
            Self::Aggregate(name, None) => write!(f, "{name}(*)"),
        }
    }
}

enum Filter {
    Compare(Ident, &'static str, Literal),
    IsNull(Ident, bool),
    And(Box<Self>, Box<Self>),
    Or(Box<Self>, Box<Self>),
    Not(Box<Self>),
}

impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Compare(column, op, value) => write!(f, "{column} {op} {value}"),
            Self::IsNull(column, negated) => {
                write!(f, "{column} IS {}NULL", if *negated { "NOT " } else { "" })
            }
            Self::And(left, right) => write!(f, "({left} AND {right})"),
            Self::Or(left, right) => write!(f, "({left} OR {right})"),
            Self::Not(expr) => write!(f, "NOT ({expr})"),
        }
    }
}

struct Parser<'a> {
    tokens: Peekable<IntoIter<Token>>,
    schema: &'a Schema,
    depth: usize,
}

impl Parser<'_> {
    fn take(&mut self, token: Token) -> bool {
        self.tokens.next_if_eq(&token).is_some()
    }

    fn expect(&mut self, token: Token) -> Result<()> {
        ensure!(
            self.tokens.next_if_eq(&token).is_some(),
            "DQL expected {token}"
        );
        Ok(())
    }

    fn keyword(&mut self, keyword: &str) -> bool {
        self.tokens
            .next_if(|token| {
                matches!(token, Token::Word(word) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(keyword))
            })
            .is_some()
    }

    fn identifier(&mut self) -> Result<Ident> {
        match self.tokens.next() {
            Some(Token::Word(word)) => match word.quote_style {
                None if word
                    .value
                    .chars()
                    .all(|ch| ch.is_alphanumeric() || ch == '_') =>
                {
                    Ok(Ident(word.value))
                }
                Some('`') if !word.value.is_empty() && !word.value.contains(['\0', '\r', '\n']) => {
                    Ok(Ident(word.value.replace("``", "`")))
                }
                _ => bail!("invalid DQL identifier"),
            },
            _ => bail!("DQL expected an identifier"),
        }
    }

    fn list<T>(&mut self, parse: impl Fn(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut values = vec![parse(self)?];
        while self.take(Token::Comma) {
            values.push(parse(self)?);
        }
        Ok(values)
    }

    fn projection(&mut self) -> Result<Projection> {
        if self.take(Token::Mul) {
            return Ok(Projection {
                expr: SelectExpr::All,
                alias: None,
            });
        }
        let quoted =
            matches!(self.tokens.peek(), Some(Token::Word(word)) if word.quote_style.is_some());
        let ident = self.identifier()?;
        let expr = if self.take(Token::LParen) {
            ensure!(!quoted, "DQL aggregate names may not be quoted");
            let name = match ident.0.to_ascii_lowercase().as_str() {
                "count" => "count",
                "sum" => "sum",
                "avg" => "avg",
                "min" => "min",
                "max" => "max",
                _ => bail!("unsupported DQL aggregate {}", ident.0),
            };
            let argument = if name == "count" && self.take(Token::Mul) {
                None
            } else {
                Some(self.identifier()?)
            };
            self.expect(Token::RParen)?;
            SelectExpr::Aggregate(name, argument)
        } else {
            SelectExpr::Column(ident)
        };
        let alias = self.keyword("as").then(|| self.identifier()).transpose()?;
        Ok(Projection { expr, alias })
    }

    fn disjunction(&mut self) -> Result<Filter> {
        let mut filter = self.conjunction()?;
        while self.keyword("or") {
            filter = Filter::Or(Box::new(filter), Box::new(self.conjunction()?));
        }
        Ok(filter)
    }

    fn conjunction(&mut self) -> Result<Filter> {
        let mut filter = self.predicate()?;
        while self.keyword("and") || self.take(Token::Comma) {
            filter = Filter::And(Box::new(filter), Box::new(self.predicate()?));
        }
        Ok(filter)
    }

    fn predicate(&mut self) -> Result<Filter> {
        ensure!(
            self.depth < MAX_FILTER_DEPTH,
            "DQL filter nesting exceeds limit"
        );
        self.depth += 1;
        let result = self.predicate_inner();
        self.depth -= 1;
        result
    }

    fn predicate_inner(&mut self) -> Result<Filter> {
        if self.keyword("not") {
            return Ok(Filter::Not(Box::new(self.predicate()?)));
        }
        if self.take(Token::LParen) {
            let filter = self.disjunction()?;
            self.expect(Token::RParen)?;
            return Ok(filter);
        }

        let column = self.identifier()?;
        let field = self
            .schema
            .field_with_name(&column.0)
            .with_context(|| format!("unknown filter field {column}"))?;
        let op = match self.tokens.next() {
            Some(Token::Eq | Token::DoubleEq) => "=",
            Some(Token::Neq) => "<>",
            Some(Token::Lt) => "<",
            Some(Token::LtEq) => "<=",
            Some(Token::Gt) => ">",
            Some(Token::GtEq) => ">=",
            _ => bail!("DQL expected a comparison operator"),
        };
        if self.keyword("nil") {
            return match op {
                "=" | "<>" => Ok(Filter::IsNull(column, op == "<>")),
                _ => bail!("DQL nil supports only equality and inequality"),
            };
        }
        let value = if self.keyword("true") {
            Value::Boolean(true)
        } else if self.keyword("false") {
            Value::Boolean(false)
        } else if self.take(Token::Minus) {
            self.number(true)?
        } else {
            match self.tokens.peek() {
                Some(Token::SingleQuotedString(_)) => self.string('\'')?,
                Some(Token::DoubleQuotedString(_)) => self.string('"')?,
                _ => self.number(false)?,
            }
        };
        let literal = Literal::bind(value, field.data_type())
            .with_context(|| format!("invalid comparison with {column}"))?;
        Ok(Filter::Compare(column, op, literal))
    }

    fn number(&mut self, negative: bool) -> Result<Value> {
        let Some(Token::Number(raw, false)) = self.tokens.next() else {
            bail!("DQL expected a string, number, boolean, or nil literal");
        };
        Ok(Value::Number(
            if negative { format!("-{raw}") } else { raw },
            false,
        ))
    }

    fn string(&mut self, delimiter: char) -> Result<Value> {
        let Some(Token::SingleQuotedString(raw) | Token::DoubleQuotedString(raw)) =
            self.tokens.next()
        else {
            unreachable!("checked literal token");
        };
        // DQL accepts JSON escapes and escaped single quotes, in either form of string.
        let mut json = String::from("\"");
        let mut chars = raw.chars();
        while let Some(ch) = chars.next() {
            match ch {
                '\\' => match chars.next().context("incomplete DQL string escape")? {
                    '\'' => json.push('\''),
                    escaped @ ('"' | '\\' | '/' | 'n' | 'r' | 't' | 'b' | 'f' | 'u') => {
                        json.push('\\');
                        json.push(escaped);
                    }
                    _ => bail!("unsupported DQL string escape"),
                },
                ch if ch == delimiter => bail!("escape DQL quotes with a backslash"),
                '"' => json.push_str(r#"\""#),
                _ => json.push(ch),
            }
        }
        json.push('"');
        let value = serde_json::from_str(&json).context("invalid DQL string literal")?;
        // SQLParser's escaped string form encodes consecutive quotes and backslashes literally.
        Ok(Value::EscapedStringLiteral(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use datafusion::arrow::{
        array::{Decimal128Array, Float32Array},
        record_batch::RecordBatch,
    };
    use std::sync::Arc;

    #[test]
    fn accepts_typed_filters_and_adds_unprojected_group_keys() -> Result<()> {
        let sql = compile(
            "access-logs",
            r#"L::`access-logs`:(count(*) AS events) {`active` = true OR status >= 500, NOT latency_ms = nil} BY service"#,
            &Schema::new(vec![
                Field::new("active", DataType::Boolean, false),
                Field::new("status", DataType::Int64, false),
                Field::new("latency_ms", DataType::Int64, true),
            ]),
        )?;
        assert_eq!(
            sql,
            r#"SELECT count(*) AS "events", "service" FROM input WHERE ("active" = true OR ("status" >= 500 AND NOT ("latency_ms" IS NULL))) GROUP BY "service""#
        );
        Ok(())
    }

    #[test]
    fn rejects_out_of_scope_or_incomplete_queries() {
        let schema = Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("service", DataType::Utf8, false),
        ]);
        for query in [
            "M::logs:(count(*))",
            "L::*:(count(*))",
            "L::other:(count(*))",
            "L::logs:(count(*)) [1h::1m]",
            "L::logs:(count(*)) LIMIT 10",
            "L::logs:(percentile(value))",
            "L::logs:(count(value), *)",
            "L::logs:(count(*)) {value > nil}",
            r#"L::logs:(*) {value = "\invalid"}"#,
            "L::logs:(count(*)) {value = 1 OR}",
            "L::logs:(count(*)) {}",
            "L::logs:(*) {value = 1e9000}",
            "L::logs:(*) {value = 1e-90}",
            r#"L::logs:(*) {value = "500"}"#,
            "L::logs:(*) {service = 500}",
        ] {
            assert!(
                compile("logs", query, &schema).is_err(),
                "unexpected support for {query}"
            );
        }
        let deep = format!("L::logs:(*) {{ {}a = 1 }}", "NOT ".repeat(MAX_QUERY_TOKENS));
        assert!(compile("logs", &deep, &schema).is_err());
    }

    #[tokio::test]
    async fn compares_large_decimal_columns_without_rounding_or_overflow() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Decimal128(38, 0),
            false,
        )]));
        let threshold = 10_i128.pow(37);
        let values = Decimal128Array::from(vec![threshold, threshold + 1])
            .with_precision_and_scale(38, 0)?;
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)])?;
        let sql = compile(
            "logs",
            &format!("L::logs:(count(*) AS matches) {{value > {threshold}.5}}"),
            &schema,
        )?;
        let result = crate::compute::run(
            crate::compute::runtime()?,
            crate::compute::Inputs::single(schema, vec![batch]),
            &[],
            &sql,
        )
        .await?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&result)?,
            serde_json::json!({"matches":1})
        );
        Ok(())
    }

    #[tokio::test]
    async fn preserves_integer_thresholds_for_float32_columns() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Float32,
            false,
        )]));
        let values = Float32Array::from(vec![16_777_216.0, 16_777_218.0]);
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)])?;
        let sql = compile(
            "logs",
            "L::logs:(count(*) AS too_small) {value < 16777217}",
            &schema,
        )?;
        let result = crate::compute::run(
            crate::compute::runtime()?,
            crate::compute::Inputs::single(schema.clone(), vec![batch]),
            &[],
            &sql,
        )
        .await?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&result)?,
            serde_json::json!({"too_small":1})
        );
        assert!(compile("logs", "L::logs:(*) {value = 1e-400}", &schema).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn compares_cross_sign_64bit_integers_without_float_rounding() -> Result<()> {
        use datafusion::arrow::array::{Int64Array, UInt64Array};

        let i64_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let i64_batch = RecordBatch::try_new(
            i64_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![i64::MAX - 1, i64::MAX]))],
        )?;
        let sql = compile(
            "logs",
            "L::logs:(count(*) AS below) {value < 9223372036854775808}",
            &i64_schema,
        )?;
        assert!(
            sql.contains("DECIMAL(20, 0)"),
            "expected exact decimal cast: {sql}"
        );
        let result = crate::compute::run(
            crate::compute::runtime()?,
            crate::compute::Inputs::single(i64_schema.clone(), vec![i64_batch]),
            &[],
            &sql,
        )
        .await?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&result)?,
            serde_json::json!({"below": 2})
        );

        let u64_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt64,
            false,
        )]));
        let u64_batch = RecordBatch::try_new(
            u64_schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![0, u64::MAX]))],
        )?;
        let sql = compile(
            "logs",
            "L::logs:(count(*) AS above) {value > -1}",
            &u64_schema,
        )?;
        assert!(
            sql.contains("DECIMAL(20, 0)"),
            "expected exact decimal cast: {sql}"
        );
        let result = crate::compute::run(
            crate::compute::runtime()?,
            crate::compute::Inputs::single(u64_schema, vec![u64_batch]),
            &[],
            &sql,
        )
        .await?;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&result)?,
            serde_json::json!({"above": 2})
        );

        let bool_schema = Schema::new(vec![
            Field::new("active", DataType::Boolean, false),
            Field::new("value", DataType::Int64, false),
        ]);
        assert!(compile("logs", "L::logs:(*) {active = 1}", &bool_schema).is_err());
        assert!(compile("logs", "L::logs:(*) {value = true}", &bool_schema).is_err());
        let nested = format!(
            "L::logs:(*) {{ {}value = 1{} }}",
            "(".repeat(MAX_FILTER_DEPTH + 2),
            ")".repeat(MAX_FILTER_DEPTH + 2)
        );
        assert!(compile("logs", &nested, &bool_schema).is_err());
        Ok(())
    }
}

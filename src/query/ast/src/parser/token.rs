// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use logos::Lexer;
use logos::Logos;
use memchr::memchr;
use memchr::memchr_iter;
use memchr::memchr2;
use strum::IntoEnumIterator;
use strum_macros::EnumIter;

pub use self::TokenKind::*;
use crate::ParseError;
use crate::Range;
use crate::Result;

#[derive(Clone, PartialEq, Eq)]
pub struct Token<'a> {
    pub source: &'a str,
    pub kind: TokenKind,
    pub span: Range,
}

impl<'a> Token<'a> {
    pub fn new_eoi(source: &'a str) -> Self {
        Token {
            source,
            kind: TokenKind::EOI,
            span: (source.len()..source.len()).into(),
        }
    }

    pub fn text(&self) -> &'a str {
        &self.source[std::ops::Range::from(self.span)]
    }
}

impl std::fmt::Debug for Token<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{:?}({:?})", self.kind, self.span)
    }
}

pub struct Tokenizer<'a> {
    source: &'a str,
    lexer: Lexer<'a, TokenKind>,
    prev_token: Option<TokenKind>,
    eoi: bool,
}

impl<'a> Tokenizer<'a> {
    pub fn new(source: &'a str) -> Self {
        Tokenizer {
            source,
            lexer: TokenKind::lexer(source),
            eoi: false,
            prev_token: None,
        }
    }

    pub fn contains_token(query: &str, target_kind: TokenKind) -> bool {
        let mut tokenizer = Tokenizer::new(query);
        while let Some(Ok(token)) = tokenizer.next() {
            if token.kind == target_kind {
                return true;
            }
        }
        false
    }
}

impl<'a> Iterator for Tokenizer<'a> {
    type Item = Result<Token<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.lexer.next() {
            Some(TokenKind::Error) => {
                let span = Some((self.lexer.span().start..self.source.len()).into());
                Some(Err(ParseError(
                    span,
                    "unable to recognize the rest tokens".to_string(),
                )))
            }
            Some(kind) => {
                // Skip hint-like comment that is in the invalid position.
                if !matches!(
                    self.prev_token,
                    Some(
                        TokenKind::INSERT
                            | TokenKind::SELECT
                            | TokenKind::REPLACE
                            | TokenKind::MERGE
                            | TokenKind::UPDATE
                            | TokenKind::DELETE
                            | TokenKind::COPY
                    )
                ) && kind == TokenKind::HintPrefix
                {
                    loop {
                        match self.next() {
                            // Hint-like comment ended. Return the next token.
                            Some(Ok(token)) if token.kind == TokenKind::HintSuffix => {
                                return self.next();
                            }
                            // Do not skip EOI.
                            Some(Ok(token)) if token.kind == TokenKind::EOI => {
                                return Some(Ok(token));
                            }
                            // In the comment, skip the contents.
                            Some(Ok(_)) => continue,
                            Some(Err(err)) => return Some(Err(err)),
                            None => return None,
                        }
                    }
                }
                self.prev_token = Some(kind);
                Some(Ok(Token {
                    source: self.source,
                    kind,
                    span: self.lexer.span().into(),
                }))
            }
            None if !self.eoi => {
                self.eoi = true;
                Some(Ok(Token::new_eoi(self.source)))
            }
            None => None,
        }
    }
}

/// Returns true if `c` can start an unquoted identifier.
///
/// ASCII letters and underscore are accepted, plus any Unicode character with
/// the Alphabetic derived property (`char::is_alphabetic()` — covers CJK,
/// Cyrillic, Arabic, etc. while excluding separators, punctuation, and symbols).
pub fn is_ident_start(c: char) -> bool {
    c == '_' || c.is_alphabetic()
}

/// Returns true if `c` can continue an unquoted identifier.
///
/// Same as `is_ident_start`, plus ASCII digits and `$`.
/// Non-ASCII digits are also accepted via `char::is_alphanumeric()`.
pub fn is_ident_continue(c: char) -> bool {
    c == '_' || c == '$' || c.is_alphanumeric()
}

fn bump_ident_continue(lex: &mut Lexer<TokenKind>) {
    loop {
        match lex.remainder().chars().next() {
            Some(c) if is_ident_continue(c) => lex.bump(c.len_utf8()),
            _ => break,
        }
    }
}

fn lex_ascii_ident(lex: &mut Lexer<TokenKind>) -> logos::FilterResult<()> {
    bump_ident_continue(lex);
    logos::FilterResult::Emit(())
}

fn lex_unicode_ident(lex: &mut Lexer<TokenKind>) -> logos::FilterResult<()> {
    if !is_ident_start(lex.slice().chars().next().unwrap()) {
        return logos::FilterResult::Error;
    }
    bump_ident_continue(lex);
    logos::FilterResult::Emit(())
}

fn lex_comment_block(lex: &mut Lexer<TokenKind>) -> logos::FilterResult<()> {
    let remainder = lex.remainder().as_bytes();

    for idx in memchr_iter(b'*', remainder) {
        if remainder.get(idx + 1) == Some(&b'/') {
            lex.bump(idx + 2);
            return logos::FilterResult::Skip;
        }
    }

    logos::FilterResult::Error
}

/// The rest of a string opened by `QUOTE`, as `'([^'\\]|\\.|'')*'` with `QUOTE` for `'`,
/// or as `` `([^`]|``)*` `` without backslash escapes when `ESCAPES` is false. Like the logos
/// lexer of the regex, a doubled quote is always part of the string: `'''` is an error, not the
/// empty string followed by a quote.
///
/// A loop rather than the regex: logos lexes a repeated regex with a call per byte, which
/// overflows the stack on literals of a few hundred KiB in debug builds.
fn lex_quoted<const QUOTE: u8, const ESCAPES: bool>(
    lex: &mut Lexer<TokenKind>,
) -> logos::FilterResult<()> {
    let rest = lex.remainder().as_bytes();
    let mut idx = 0;
    loop {
        let next = if ESCAPES {
            memchr2(QUOTE, b'\\', &rest[idx..])
        } else {
            memchr(QUOTE, &rest[idx..])
        };
        let Some(offset) = next else {
            return logos::FilterResult::Error;
        };
        idx += offset;
        if rest[idx] == b'\\' {
            // `\\.`: `.` matches any character but a newline.
            if matches!(rest.get(idx + 1), None | Some(b'\n')) {
                return logos::FilterResult::Error;
            }
            idx += 2;
            continue;
        }
        let run = rest[idx..].iter().take_while(|&&b| b == QUOTE).count();
        if run % 2 == 1 {
            // The quotes pair up but the last one, which closes the string.
            lex.bump(idx + run);
            return logos::FilterResult::Emit(());
        }
        idx += run;
    }
}

fn lex_backquoted(lex: &mut Lexer<TokenKind>) -> logos::FilterResult<()> {
    lex_quoted::<b'`', false>(lex)
}

fn lex_double_quoted(lex: &mut Lexer<TokenKind>) -> logos::FilterResult<()> {
    lex_quoted::<b'"', true>(lex)
}

fn lex_single_quoted(lex: &mut Lexer<TokenKind>) -> logos::FilterResult<()> {
    lex_quoted::<b'\'', true>(lex)
}

#[allow(non_camel_case_types)]
#[derive(Logos, EnumIter, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokenKind {
    #[error]
    Error,

    EOI,

    #[regex(r"[ \t\r\n\f]+", logos::skip)]
    Whitespace,

    #[regex(r"--[^\n\f]*", logos::skip)]
    Comment,

    #[token("/*", lex_comment_block)]
    CommentBlock,

    #[regex(r#"[_a-zA-Z][_$a-zA-Z0-9]*"#, lex_ascii_ident)]
    #[regex(r"[^\x00-\x7f]", lex_unicode_ident)]
    Ident,

    #[regex(r#"\$[_a-zA-Z][_$a-zA-Z0-9]*"#)]
    IdentVariable,

    #[regex(r#"\$[0-9]+"#)]
    ColumnPosition,

    #[token("`", lex_backquoted)]
    #[token("\"", lex_double_quoted)]
    #[token("'", lex_single_quoted)]
    LiteralString,

    #[regex(r#"\$\$([^\$]|(\$[^\$]))*\$\$"#)]
    LiteralCodeString,

    #[regex(r#"@([^\s,`;'"()]|\\\s|\\'|\\"|\\\\)+"#)]
    LiteralAtString,

    #[regex(r"[xX]'[a-fA-F0-9]*'")]
    PGLiteralHex,
    #[regex(r"0[xX][a-fA-F0-9]+")]
    MySQLLiteralHex,

    #[regex(r"[0-9]+(_|[0-9])*")]
    LiteralInteger,

    #[regex(r"[0-9]+[eE][+-]?[0-9]+")]
    #[regex(r"([0-9]*\.[0-9]+([eE][+-]?[0-9]+)?)|([0-9]+\.[0-9]*([eE][+-]?[0-9]+)?)")]
    LiteralFloat,

    // Symbols
    #[token("/*+")]
    HintPrefix,
    #[token("*/")]
    HintSuffix,
    #[token("==")]
    DoubleEq,
    #[token("=")]
    Eq,
    #[token("<>")]
    #[token("!=")]
    NotEq,
    #[token("<")]
    Lt,
    #[token(">")]
    Gt,
    #[token("<=")]
    Lte,
    #[token(">=")]
    Gte,
    #[token("<=>")]
    Spaceship,
    #[token("+")]
    Plus,
    #[token("-")]
    Minus,
    #[token("*")]
    Multiply,
    #[token("/")]
    Divide,
    #[token("//")]
    IntDiv,
    #[token("%")]
    Modulo,
    #[token("||")]
    StringConcat,
    #[token("(")]
    LParen,
    #[token(")")]
    RParen,
    #[token(",")]
    Comma,
    #[token(".")]
    Dot,
    #[token(":")]
    Colon,
    #[token("::")]
    DoubleColon,
    #[token(":=")]
    ColonEqual,
    #[token(";")]
    SemiColon,
    #[token("\\")]
    Backslash,
    #[token("[")]
    LBracket,
    #[token("]")]
    RBracket,
    #[token("^")]
    Caret,
    #[token("{")]
    LBrace,
    #[token("}")]
    RBrace,
    #[token("$")]
    Dollar,
    #[token("->")]
    RArrow,
    #[token("->>")]
    LongRArrow,
    #[token("=>")]
    FatRArrow,
    #[token("#>")]
    HashRArrow,
    #[token("#>>")]
    HashLongRArrow,
    /// A case insensitive match regular expression operator in PostgreSQL
    #[token("~*")]
    TildeAsterisk,
    /// A case sensitive not match regular expression operator in PostgreSQL
    #[token("!~")]
    ExclamationMarkTilde,
    /// A case insensitive not match regular expression operator in PostgreSQL
    #[token("!~*")]
    ExclamationMarkTildeAsterisk,
    /// A bitwise and operator in PostgreSQL
    #[token("&")]
    BitWiseAnd,
    /// A bitwise or operator in PostgreSQL
    #[token("|")]
    BitWiseOr,
    /// A bitwise xor operator in PostgreSQL
    #[token("#")]
    BitWiseXor,
    /// A bitwise not operator in PostgreSQL
    #[token("~")]
    BitWiseNot,
    /// A bitwise shift left operator in PostgreSQL
    #[token("<<")]
    ShiftLeft,
    /// A bitwise shift right operator in PostgreSQL
    #[token(">>")]
    ShiftRight,
    /// Exclamation Mark `!` used for PostgreSQL factorial operator
    #[token("!")]
    Factorial,
    /// Double Exclamation Mark `!!` used for PostgreSQL prefix factorial operator
    #[token("!!")]
    DoubleExclamationMark,
    /// AtSign `@` used for PostgreSQL abs operator
    #[token("@")]
    Abs,
    /// A square root math operator in PostgreSQL
    #[token("|/")]
    SquareRoot,
    /// A cube root math operator in PostgreSQL
    #[token("||/")]
    CubeRoot,
    /// Placeholder used in prepared stmt
    /// Also used as JSON operator.
    #[token("?")]
    Placeholder,
    /// Used as JSON operator.
    #[token("?|")]
    QuestionOr,
    /// Used as JSON operator.
    #[token("?&")]
    QuestionAnd,
    /// Used as JSON operator.
    #[token("<@")]
    ArrowAt,
    /// Used as JSON operator.
    #[token("@>")]
    AtArrow,
    /// Used as JSON operator.
    #[token("@?")]
    AtQuestion,
    /// Used as JSON operator.
    #[token("@@")]
    AtAt,
    /// Used as JSON operator.
    #[token("#-")]
    HashMinus,

    // Keywords
    //
    // Steps to add keyword:
    // 1. Add the keyword to token kind variants by alphabetical order.
    // 2. Search in this file to see if the new keyword is a commented out reserved keyword. If
    //    so, uncomment the keyword in the reserved list.
    #[token("ACCOUNT", ignore(ascii_case))]
    ACCOUNT,
    #[token("ACCOUNTS", ignore(ascii_case))]
    ACCOUNTS,
    #[token("ALL", ignore(ascii_case))]
    ALL,
    #[token("ALLOWED_IP_LIST", ignore(ascii_case))]
    ALLOWED_IP_LIST,
    #[token("ALLOWED_VALUES", ignore(ascii_case))]
    ALLOWED_VALUES,
    #[token("ALLOW_QUOTED_NULLS", ignore(ascii_case))]
    ALLOW_QUOTED_NULLS,
    #[token("ADD", ignore(ascii_case))]
    ADD,
    #[token("AFTER", ignore(ascii_case))]
    AFTER,
    #[token("ANY", ignore(ascii_case))]
    ANY,
    #[token("APPEND_ONLY", ignore(ascii_case))]
    APPEND_ONLY,
    #[token("APPLY", ignore(ascii_case))]
    APPLY,
    #[token("ARGS", ignore(ascii_case))]
    ARGS,
    #[token("AUTO", ignore(ascii_case))]
    AUTO,
    #[token("AUTOINCREMENT", ignore(ascii_case))]
    AUTOINCREMENT,
    #[token("SOME", ignore(ascii_case))]
    SOME,
    #[token("ALTER", ignore(ascii_case))]
    ALTER,
    #[token("ALWAYS", ignore(ascii_case))]
    ALWAYS,
    #[token("ANALYZE", ignore(ascii_case))]
    ANALYZE,
    #[token("AND", ignore(ascii_case))]
    AND,
    #[token("ARRAY", ignore(ascii_case))]
    ARRAY,
    #[token("ARROW_STREAM", ignore(ascii_case))]
    ARROW_STREAM,
    #[token("ARROW", ignore(ascii_case))]
    ARROW,
    #[token("AS", ignore(ascii_case))]
    AS,
    #[token("ASOF", ignore(ascii_case))]
    ASOF,
    #[token("AST", ignore(ascii_case))]
    AST,
    #[token("AT", ignore(ascii_case))]
    AT,
    #[token("ASC", ignore(ascii_case))]
    ASC,
    #[token("ANTI", ignore(ascii_case))]
    ANTI,
    #[token("ASYNC", ignore(ascii_case))]
    ASYNC,
    #[token("ATTACH", ignore(ascii_case))]
    ATTACH,
    #[token("AVRO", ignore(ascii_case))]
    AVRO,
    #[token("BEFORE", ignore(ascii_case))]
    BEFORE,
    #[token("BETWEEN", ignore(ascii_case))]
    BETWEEN,
    #[token("BIGINT", ignore(ascii_case))]
    BIGINT,
    #[token("BINARY", ignore(ascii_case))]
    BINARY,
    #[token("BREAK", ignore(ascii_case))]
    BREAK,
    #[token("LONGBLOB", ignore(ascii_case))]
    LONGBLOB,
    #[token("MEDIUMBLOB", ignore(ascii_case))]
    MEDIUMBLOB,
    #[token("TINYBLOB", ignore(ascii_case))]
    TINYBLOB,
    #[token("BLOB", ignore(ascii_case))]
    BLOB,
    #[token("BINARY_FORMAT", ignore(ascii_case))]
    BINARY_FORMAT,
    #[token("BITMAP", ignore(ascii_case))]
    BITMAP,
    #[token("BLOCKED_IP_LIST", ignore(ascii_case))]
    BLOCKED_IP_LIST,
    #[token("BOOL", ignore(ascii_case))]
    BOOL,
    #[token("BOOLEAN", ignore(ascii_case))]
    BOOLEAN,
    #[token("BOTH", ignore(ascii_case))]
    BOTH,
    #[token("BY", ignore(ascii_case))]
    BY,
    #[token("BROTLI", ignore(ascii_case))]
    BROTLI,
    #[token("BZ2", ignore(ascii_case))]
    BZ2,
    #[token("BLOCK", ignore(ascii_case))]
    BLOCK,
    #[token("CALL", ignore(ascii_case))]
    CALL,
    #[token("CASE", ignore(ascii_case))]
    CASE,
    #[token("CASE_SENSITIVE", ignore(ascii_case))]
    CASE_SENSITIVE,
    #[token("CAST", ignore(ascii_case))]
    CAST,
    #[token("CATALOG", ignore(ascii_case))]
    CATALOG,
    #[token("CATALOGS", ignore(ascii_case))]
    CATALOGS,
    #[token("CENTURY", ignore(ascii_case))]
    CENTURY,
    #[token("CHANGES", ignore(ascii_case))]
    CHANGES,
    #[token("CLUSTER", ignore(ascii_case))]
    CLUSTER,
    #[token("CLONE", ignore(ascii_case))]
    CLONE,
    #[token("COMMENT", ignore(ascii_case))]
    COMMENT,
    #[token("COMMENTS", ignore(ascii_case))]
    COMMENTS,
    #[token("COMPACT", ignore(ascii_case))]
    COMPACT,
    #[token("CONNECTION", ignore(ascii_case))]
    CONNECTION,
    #[token("CONNECTIONS", ignore(ascii_case))]
    CONNECTIONS,
    #[token("CONSUME", ignore(ascii_case))]
    CONSUME,
    #[token("CONTENT_TYPE", ignore(ascii_case))]
    CONTENT_TYPE,
    #[token("CONTINUE", ignore(ascii_case))]
    CONTINUE,
    #[token("CURSOR", ignore(ascii_case))]
    CURSOR,
    #[token("CHAR", ignore(ascii_case))]
    CHAR,
    #[token("CHECK", ignore(ascii_case))]
    CHECK,
    #[token("CLOSE", ignore(ascii_case))]
    CLOSE,
    #[token("COLUMN", ignore(ascii_case))]
    COLUMN,
    #[token("CACHE", ignore(ascii_case))]
    CACHE,
    #[token("COLUMN_MATCH_MODE", ignore(ascii_case))]
    COLUMN_MATCH_MODE,
    #[token("COLUMNS", ignore(ascii_case))]
    COLUMNS,
    #[token("CHARACTER", ignore(ascii_case))]
    CHARACTER,
    #[token("CONFLICT", ignore(ascii_case))]
    CONFLICT,
    #[token("CONSTRAINT", ignore(ascii_case))]
    CONSTRAINT,
    #[token("COMPRESSION", ignore(ascii_case))]
    COMPRESSION,
    #[token("COPY_OPTIONS", ignore(ascii_case))]
    COPY_OPTIONS,
    #[token("COPY", ignore(ascii_case))]
    COPY,
    #[token("COUNT", ignore(ascii_case))]
    COUNT,
    #[token("CREDENTIAL", ignore(ascii_case))]
    CREDENTIAL,
    #[token("CREATE", ignore(ascii_case))]
    CREATE,
    #[token("CROSS", ignore(ascii_case))]
    CROSS,
    #[token("CSV", ignore(ascii_case))]
    CSV,
    #[token("CURRENT_DATE", ignore(ascii_case))]
    CURRENT_DATE,
    #[token("CURRENT_TIME", ignore(ascii_case))]
    CURRENT_TIME,
    #[token("CURRENT_TIMESTAMP", ignore(ascii_case))]
    CURRENT_TIMESTAMP,
    #[token("CURRENT", ignore(ascii_case))]
    CURRENT,
    #[token("DATABASE", ignore(ascii_case))]
    DATABASE,
    #[token("DATABASES", ignore(ascii_case))]
    DATABASES,
    #[token("DATA", ignore(ascii_case))]
    DATA,
    #[token("DATE", ignore(ascii_case))]
    DATE,
    #[token("DATE_ADD", ignore(ascii_case))]
    DATE_ADD,
    #[token("DATEADD", ignore(ascii_case))]
    DATEADD,
    #[token("DATE_DIFF", ignore(ascii_case))]
    DATE_DIFF,
    #[token("DATEDIFF", ignore(ascii_case))]
    DATEDIFF,
    #[token("DATE_PART", ignore(ascii_case))]
    DATE_PART,
    #[token("DATEPART", ignore(ascii_case))]
    DATEPART,
    #[token("DATE_SUB", ignore(ascii_case))]
    DATE_SUB,
    #[token("DATE_BETWEEN", ignore(ascii_case))]
    DATE_BETWEEN,
    #[token("DATEBETWEEN", ignore(ascii_case))]
    DATEBETWEEN,
    #[token("DATESUB", ignore(ascii_case))]
    DATESUB,
    #[token("DATE_TRUNC", ignore(ascii_case))]
    DATE_TRUNC,
    #[token("TIME_SLICE", ignore(ascii_case))]
    TIME_SLICE,
    #[token("TRUNC", ignore(ascii_case))]
    TRUNC,
    #[token("DATETIME", ignore(ascii_case))]
    DATETIME,
    #[token("DAY", ignore(ascii_case))]
    DAY,
    #[token("DECADE", ignore(ascii_case))]
    DECADE,
    #[token("DECIMAL", ignore(ascii_case))]
    DECIMAL,
    #[token("DECLARE", ignore(ascii_case))]
    DECLARE,
    #[token("DEFAULT", ignore(ascii_case))]
    DEFAULT,
    #[token("DEFLATE", ignore(ascii_case))]
    DEFLATE,
    #[token("DELETE", ignore(ascii_case))]
    DELETE,
    #[token("DESC", ignore(ascii_case))]
    DESC,
    #[token("DETAILED_OUTPUT", ignore(ascii_case))]
    DETAILED_OUTPUT,
    #[token("DESCRIBE", ignore(ascii_case))]
    DESCRIBE,
    #[token("DISABLE", ignore(ascii_case))]
    DISABLE,
    #[token("DISABLE_VARIANT_CHECK", ignore(ascii_case))]
    DISABLE_VARIANT_CHECK,
    #[token("DISTINCT", ignore(ascii_case))]
    DISTINCT,
    #[token("RESPECT", ignore(ascii_case))]
    RESPECT,
    #[token("IGNORE", ignore(ascii_case))]
    IGNORE,
    #[token("DIV", ignore(ascii_case))]
    DIV,
    #[token("DOUBLE_SHA1_PASSWORD", ignore(ascii_case))]
    DOUBLE_SHA1_PASSWORD,
    #[token("DO", ignore(ascii_case))]
    DO,
    #[token("DOUBLE", ignore(ascii_case))]
    DOUBLE,
    #[token("DOW", ignore(ascii_case))]
    DOW,
    #[token("WEEK", ignore(ascii_case))]
    WEEK,
    #[token("DOY", ignore(ascii_case))]
    DOY,
    #[token("DOWNLOAD", ignore(ascii_case))]
    DOWNLOAD,
    #[token("DOWNSTREAM", ignore(ascii_case))]
    DOWNSTREAM,
    #[token("DROP", ignore(ascii_case))]
    DROP,
    #[token("DRY", ignore(ascii_case))]
    DRY,
    #[token("DYNAMIC", ignore(ascii_case))]
    DYNAMIC,
    #[token("EXCEPT", ignore(ascii_case))]
    EXCEPT,
    #[token("EXCLUDE", ignore(ascii_case))]
    EXCLUDE,
    #[token("ELSE", ignore(ascii_case))]
    ELSE,
    #[token("EMPTY_FIELD_AS", ignore(ascii_case))]
    EMPTY_FIELD_AS,
    #[token("ENABLE", ignore(ascii_case))]
    ENABLE,
    #[token("ENABLE_VIRTUAL_HOST_STYLE", ignore(ascii_case))]
    ENABLE_VIRTUAL_HOST_STYLE,
    #[token("ENCODING", ignore(ascii_case))]
    ENCODING,
    #[token("ENCODING_ERROR_MODE", ignore(ascii_case))]
    ENCODING_ERROR_MODE,
    #[token("END", ignore(ascii_case))]
    END,
    #[token("ENDPOINT", ignore(ascii_case))]
    ENDPOINT,
    #[token("ENGINE", ignore(ascii_case))]
    ENGINE,
    #[token("ENGINES", ignore(ascii_case))]
    ENGINES,
    #[token("EPOCH", ignore(ascii_case))]
    EPOCH,
    #[token("YEARWEEK", ignore(ascii_case))]
    YEARWEEK,
    #[token("MICROSECOND", ignore(ascii_case))]
    MICROSECOND,

    #[token("ERROR_ON_COLUMN_COUNT_MISMATCH", ignore(ascii_case))]
    ERROR_ON_COLUMN_COUNT_MISMATCH,
    #[token("ESCAPE", ignore(ascii_case))]
    ESCAPE,
    #[token("EXCEPTION_BACKTRACE", ignore(ascii_case))]
    EXCEPTION_BACKTRACE,
    #[token("EXISTS", ignore(ascii_case))]
    EXISTS,
    #[token("EXPLAIN", ignore(ascii_case))]
    EXPLAIN,
    #[token("EXPIRE", ignore(ascii_case))]
    EXPIRE,
    #[token("EXTRACT", ignore(ascii_case))]
    EXTRACT,
    #[token("ELSEIF", ignore(ascii_case))]
    ELSEIF,
    #[token("FALSE", ignore(ascii_case))]
    FALSE,
    #[token("NO_CHECK", ignore(ascii_case))]
    NO_CHECK,
    #[token("FETCH", ignore(ascii_case))]
    FETCH,
    #[token("FIELDS", ignore(ascii_case))]
    FIELDS,
    #[token("FIELD_DELIMITER", ignore(ascii_case))]
    FIELD_DELIMITER,
    #[token("NAN_DISPLAY", ignore(ascii_case))]
    NAN_DISPLAY,
    #[token("NULL_DISPLAY", ignore(ascii_case))]
    NULL_DISPLAY,
    #[token("NULL_IF", ignore(ascii_case))]
    NULL_IF,
    #[token("FILE_FORMAT", ignore(ascii_case))]
    FILE_FORMAT,
    #[token("FILE", ignore(ascii_case))]
    FILE,
    #[token("FILES", ignore(ascii_case))]
    FILES,
    #[token("FILTER", ignore(ascii_case))]
    FILTER,
    #[token("FINAL", ignore(ascii_case))]
    FINAL,
    #[token("FINGERPRINT", ignore(ascii_case))]
    FINGERPRINT,
    #[token("FLASHBACK", ignore(ascii_case))]
    FLASHBACK,
    #[token("FLOAT", ignore(ascii_case))]
    FLOAT,
    #[token("FLOAT32", ignore(ascii_case))]
    FLOAT32,
    #[token("FLOAT64", ignore(ascii_case))]
    FLOAT64,
    #[token("FOR", ignore(ascii_case))]
    FOR,
    #[token("FORCE", ignore(ascii_case))]
    FORCE,
    #[token("FORMAT", ignore(ascii_case))]
    FORMAT,
    #[token("FOLLOWING", ignore(ascii_case))]
    FOLLOWING,
    #[token("FORMAT_NAME", ignore(ascii_case))]
    FORMAT_NAME,
    #[token("FORMATS", ignore(ascii_case))]
    FORMATS,
    #[token("FLUSH", ignore(ascii_case))]
    FLUSH,
    #[token("FRAGMENTS", ignore(ascii_case))]
    FRAGMENTS,
    #[token("FRIDAY", ignore(ascii_case))]
    FRIDAY,
    #[token("FROM", ignore(ascii_case))]
    FROM,
    #[token("FULL", ignore(ascii_case))]
    FULL,
    #[token("FUNCTION", ignore(ascii_case))]
    FUNCTION,
    #[token("FUNCTIONS", ignore(ascii_case))]
    FUNCTIONS,
    #[token("TABLE_FUNCTIONS", ignore(ascii_case))]
    TABLE_FUNCTIONS,
    #[token("SET_VAR", ignore(ascii_case))]
    SET_VAR,
    #[token("FUSE", ignore(ascii_case))]
    FUSE,
    #[token("GET", ignore(ascii_case))]
    GET,
    #[token("GENERATED", ignore(ascii_case))]
    GENERATED,
    #[token("GEOMETRY", ignore(ascii_case))]
    GEOMETRY,
    #[token("GEOGRAPHY", ignore(ascii_case))]
    GEOGRAPHY,
    #[token("GLOBAL", ignore(ascii_case))]
    GLOBAL,
    #[token("GRAPH", ignore(ascii_case))]
    GRAPH,
    #[token("GROUP", ignore(ascii_case))]
    GROUP,
    #[token("GZIP", ignore(ascii_case))]
    GZIP,
    #[token("HAVING", ignore(ascii_case))]
    HAVING,
    #[token("HIGH", ignore(ascii_case))]
    HIGH,
    #[token("HILBERT", ignore(ascii_case))]
    HILBERT,
    #[token("HISTORY", ignore(ascii_case))]
    HISTORY,
    #[token("HIVE", ignore(ascii_case))]
    HIVE,
    #[token("HOUR", ignore(ascii_case))]
    HOUR,
    #[token("HOURS", ignore(ascii_case))]
    HOURS,
    #[token("ICEBERG", ignore(ascii_case))]
    ICEBERG,
    #[token("PAIMON", ignore(ascii_case))]
    PAIMON,
    #[token("INTERSECT", ignore(ascii_case))]
    INTERSECT,
    #[token("IDENTIFIED", ignore(ascii_case))]
    IDENTIFIED,
    #[token("IDENTIFIER", ignore(ascii_case))]
    IDENTIFIER,
    #[token("IDENTITY", ignore(ascii_case))]
    IDENTITY,
    #[token("IF", ignore(ascii_case))]
    IF,
    #[token("IMMUTABLE", ignore(ascii_case))]
    IMMUTABLE,
    #[token("ILIKE", ignore(ascii_case))]
    ILIKE,
    #[token("IN", ignore(ascii_case))]
    IN,
    #[token("INCLUDE_QUERY_ID", ignore(ascii_case))]
    INCLUDE_QUERY_ID,
    #[token("INCREMENTAL", ignore(ascii_case))]
    INCREMENTAL,
    #[token("INCREMENT", ignore(ascii_case))]
    INCREMENT,
    #[token("START", ignore(ascii_case))]
    START,
    #[token("INDEX", ignore(ascii_case))]
    INDEX,
    #[token("INFORMATION", ignore(ascii_case))]
    INFORMATION,
    #[token("INITIALIZE", ignore(ascii_case))]
    INITIALIZE,
    #[token("INNER", ignore(ascii_case))]
    INNER,
    #[token("INSERT", ignore(ascii_case))]
    INSERT,
    #[token("INT", ignore(ascii_case))]
    INT,
    #[token("INT16", ignore(ascii_case))]
    INT16,
    #[token("INT32", ignore(ascii_case))]
    INT32,
    #[token("INT64", ignore(ascii_case))]
    INT64,
    #[token("INT8", ignore(ascii_case))]
    INT8,
    #[token("INTEGER", ignore(ascii_case))]
    INTEGER,
    #[token("INTERVAL", ignore(ascii_case))]
    INTERVAL,
    #[token("INTO", ignore(ascii_case))]
    INTO,
    #[token("INVERTED", ignore(ascii_case))]
    INVERTED,
    #[token("PREVIOUS_DAY", ignore(ascii_case))]
    PREVIOUS_DAY,
    #[token("PROCEDURE", ignore(ascii_case))]
    PROCEDURE,
    #[token("PROCEDURES", ignore(ascii_case))]
    PROCEDURES,
    #[token("IMMEDIATE", ignore(ascii_case))]
    IMMEDIATE,
    #[token("IS", ignore(ascii_case))]
    IS,
    #[token("ISODOW", ignore(ascii_case))]
    ISODOW,
    #[token("ISOWEEK", ignore(ascii_case))]
    ISOWEEK,
    #[token("ISOYEAR", ignore(ascii_case))]
    ISOYEAR,
    #[token("JOIN", ignore(ascii_case))]
    JOIN,
    #[token("JSON", ignore(ascii_case))]
    JSON,
    #[token("JULIAN", ignore(ascii_case))]
    JULIAN,
    #[token("JWT", ignore(ascii_case))]
    JWT,
    #[token("KEY", ignore(ascii_case))]
    KEY,
    #[token("KEYS", ignore(ascii_case))]
    KEYS,
    #[token("KEY_PAIR", ignore(ascii_case))]
    KEY_PAIR,
    #[token("KILL", ignore(ascii_case))]
    KILL,
    #[token("LABEL", ignore(ascii_case))]
    LABEL,
    #[token("LAST_DAY", ignore(ascii_case))]
    LAST_DAY,
    #[token("LATERAL", ignore(ascii_case))]
    LATERAL,
    #[token("LINEAR", ignore(ascii_case))]
    LINEAR,
    #[token("LOCATION_PREFIX", ignore(ascii_case))]
    LOCATION_PREFIX,
    #[token("LOCKS", ignore(ascii_case))]
    LOCKS,
    #[token("LOGICAL", ignore(ascii_case))]
    LOGICAL,
    #[token("LOOP", ignore(ascii_case))]
    LOOP,
    #[token("SECONDARY", ignore(ascii_case))]
    SECONDARY,
    #[token("ROLES", ignore(ascii_case))]
    ROLES,
    /// L1DISTANCE and L2DISTANCE op, from https://github.com/pgvector/pgvector
    #[token("<+>")]
    L1DISTANCE,
    #[token("<->")]
    L2DISTANCE,
    #[token("LANCE", ignore(ascii_case))]
    LANCE,
    #[token("LEADING", ignore(ascii_case))]
    LEADING,
    #[token("LEFT", ignore(ascii_case))]
    LEFT,
    #[token("LET", ignore(ascii_case))]
    LET,
    #[token("LIKE", ignore(ascii_case))]
    LIKE,
    #[token("LIMIT", ignore(ascii_case))]
    LIMIT,
    #[token("LIST", ignore(ascii_case))]
    LIST,
    #[token("LOW", ignore(ascii_case))]
    LOW,
    #[token("LZO", ignore(ascii_case))]
    LZO,
    #[token("MASKING", ignore(ascii_case))]
    MASKING,
    #[token("MAP", ignore(ascii_case))]
    MAP,
    #[token("MAX_FILE_SIZE", ignore(ascii_case))]
    MAX_FILE_SIZE,
    #[token("MASTER_KEY", ignore(ascii_case))]
    MASTER_KEY,
    #[token("MEDIUM", ignore(ascii_case))]
    MEDIUM,
    #[token("MEMO", ignore(ascii_case))]
    MEMO,
    #[token("MEMORY", ignore(ascii_case))]
    MEMORY,
    #[token("METRICS", ignore(ascii_case))]
    METRICS,
    #[token("MICROSECONDS", ignore(ascii_case))]
    MICROSECONDS,
    #[token("MILLENNIUM", ignore(ascii_case))]
    MILLENNIUM,
    #[token("MILLISECONDS", ignore(ascii_case))]
    MILLISECONDS,
    #[token("MINUTE", ignore(ascii_case))]
    MINUTE,
    #[token("MONTH", ignore(ascii_case))]
    MONTH,
    #[token("MODIFY", ignore(ascii_case))]
    MODIFY,
    #[token("MATERIALIZE", ignore(ascii_case))]
    MATERIALIZE,
    #[token("MATERIALIZED", ignore(ascii_case))]
    MATERIALIZED,
    #[token("MUST_CHANGE_PASSWORD", ignore(ascii_case))]
    MUST_CHANGE_PASSWORD,
    #[token("NEXT_DAY", ignore(ascii_case))]
    NEXT_DAY,
    #[token("NON_DISPLAY", ignore(ascii_case))]
    NON_DISPLAY,
    #[token("NATURAL", ignore(ascii_case))]
    NATURAL,
    #[token("NETWORK", ignore(ascii_case))]
    NETWORK,
    #[token("DISABLED", ignore(ascii_case))]
    DISABLED,
    #[token("NDJSON", ignore(ascii_case))]
    NDJSON,
    #[token("NGRAM", ignore(ascii_case))]
    NGRAM,
    #[token("NO_PASSWORD", ignore(ascii_case))]
    NO_PASSWORD,
    #[token("NONE", ignore(ascii_case))]
    NONE,
    #[token("NOORDER", ignore(ascii_case))]
    NOORDER,
    #[token("NOSCAN", ignore(ascii_case))]
    NOSCAN,
    #[token("NOT", ignore(ascii_case))]
    NOT,
    #[token("NOTENANTSETTING", ignore(ascii_case))]
    NOTENANTSETTING,
    #[token("DEFAULT_ROLE", ignore(ascii_case))]
    DEFAULT_ROLE,
    #[token("DEFAULT_WAREHOUSE", ignore(ascii_case))]
    DEFAULT_WAREHOUSE,
    #[token("NULL", ignore(ascii_case))]
    NULL,
    #[token("NULLABLE", ignore(ascii_case))]
    NULLABLE,
    #[token("NUMERIC", ignore(ascii_case))]
    NUMERIC,
    #[token("OBJECT", ignore(ascii_case))]
    OBJECT,
    #[token("OF", ignore(ascii_case))]
    OF,
    #[token("OFFSET", ignore(ascii_case))]
    OFFSET,
    #[token("ON", ignore(ascii_case))]
    ON,
    #[token("OPEN", ignore(ascii_case))]
    OPEN,
    #[token("ON_CREATE", ignore(ascii_case))]
    ON_CREATE,
    #[token("ON_SCHEDULE", ignore(ascii_case))]
    ON_SCHEDULE,
    #[token("OPTIMIZE", ignore(ascii_case))]
    OPTIMIZE,
    #[token("OPTIONS", ignore(ascii_case))]
    OPTIONS,
    #[token("OR", ignore(ascii_case))]
    OR,
    #[token("ORC", ignore(ascii_case))]
    ORC,
    #[token("ORDER", ignore(ascii_case))]
    ORDER,
    #[token("OUTPUT_HEADER", ignore(ascii_case))]
    OUTPUT_HEADER,
    #[token("OUTER", ignore(ascii_case))]
    OUTER,
    #[token("ON_ERROR", ignore(ascii_case))]
    ON_ERROR,
    #[token("OVER", ignore(ascii_case))]
    OVER,
    #[token("OVERWRITE", ignore(ascii_case))]
    OVERWRITE,
    #[token("PARTITION", ignore(ascii_case))]
    PARTITION,
    #[token("PROPERTIES", ignore(ascii_case))]
    PROPERTIES,
    #[token("PARQUET", ignore(ascii_case))]
    PARQUET,
    #[token("PASSWORD", ignore(ascii_case))]
    PASSWORD,
    #[token("PASSWORD_MIN_LENGTH", ignore(ascii_case))]
    PASSWORD_MIN_LENGTH,
    #[token("PASSWORD_MAX_LENGTH", ignore(ascii_case))]
    PASSWORD_MAX_LENGTH,
    #[token("PASSWORD_MIN_UPPER_CASE_CHARS", ignore(ascii_case))]
    PASSWORD_MIN_UPPER_CASE_CHARS,
    #[token("PASSWORD_MIN_LOWER_CASE_CHARS", ignore(ascii_case))]
    PASSWORD_MIN_LOWER_CASE_CHARS,
    #[token("PASSWORD_MIN_NUMERIC_CHARS", ignore(ascii_case))]
    PASSWORD_MIN_NUMERIC_CHARS,
    #[token("PASSWORD_MIN_SPECIAL_CHARS", ignore(ascii_case))]
    PASSWORD_MIN_SPECIAL_CHARS,
    #[token("PASSWORD_MIN_AGE_DAYS", ignore(ascii_case))]
    PASSWORD_MIN_AGE_DAYS,
    #[token("PASSWORD_MAX_AGE_DAYS", ignore(ascii_case))]
    PASSWORD_MAX_AGE_DAYS,
    #[token("PASSWORD_MAX_RETRIES", ignore(ascii_case))]
    PASSWORD_MAX_RETRIES,
    #[token("PASSWORD_LOCKOUT_TIME_MINS", ignore(ascii_case))]
    PASSWORD_LOCKOUT_TIME_MINS,
    #[token("PASSWORD_HISTORY", ignore(ascii_case))]
    PASSWORD_HISTORY,
    #[token("PATTERN", ignore(ascii_case))]
    PATTERN,
    #[token("PERF", ignore(ascii_case))]
    PERF,
    #[token("PIPELINE", ignore(ascii_case))]
    PIPELINE,
    #[token("PLAINTEXT_PASSWORD", ignore(ascii_case))]
    PLAINTEXT_PASSWORD,
    #[token("POLICIES", ignore(ascii_case))]
    POLICIES,
    #[token("POLICY", ignore(ascii_case))]
    POLICY,
    #[token("POSITION", ignore(ascii_case))]
    POSITION,
    #[token("PROCESSLIST", ignore(ascii_case))]
    PROCESSLIST,
    #[token("PRIORITY", ignore(ascii_case))]
    PRIORITY,
    #[token("PURGE", ignore(ascii_case))]
    PURGE,
    #[token("PUT", ignore(ascii_case))]
    PUT,
    #[token("PUBLIC_KEY", ignore(ascii_case))]
    PUBLIC_KEY,
    #[token("PUBLIC", ignore(ascii_case))]
    PUBLIC,
    #[token("PARTIAL", ignore(ascii_case))]
    PARTIAL,
    #[token("QUARTER", ignore(ascii_case))]
    QUARTER,
    #[token("QUERY", ignore(ascii_case))]
    QUERY,
    #[token("QUOTE", ignore(ascii_case))]
    QUOTE,
    #[token("QUOTE_STYLE", ignore(ascii_case))]
    QUOTE_STYLE,
    #[token("QUOTED_EMPTY_FIELD_AS", ignore(ascii_case))]
    QUOTED_EMPTY_FIELD_AS,
    #[token("QUOTED_IDENTIFIERS", ignore(ascii_case))]
    QUOTED_IDENTIFIERS,
    #[token("RANGE", ignore(ascii_case))]
    RANGE,
    #[token("RAWDEFLATE", ignore(ascii_case))]
    RAWDEFLATE,
    #[token("READ_ONLY", ignore(ascii_case))]
    READ_ONLY,
    #[token("RECLUSTER", ignore(ascii_case))]
    RECLUSTER,
    #[token("RECORD_DELIMITER", ignore(ascii_case))]
    RECORD_DELIMITER,
    #[token("REFERENCE_USAGE", ignore(ascii_case))]
    REFERENCE_USAGE,
    #[token("LINEAGE", ignore(ascii_case))]
    LINEAGE,
    #[token("REFRESH", ignore(ascii_case))]
    REFRESH,
    #[token("REGEXP", ignore(ascii_case))]
    REGEXP,
    #[token("RENAME", ignore(ascii_case))]
    RENAME,
    #[token("REPLACE", ignore(ascii_case))]
    REPLACE,
    #[token("RETURN_FAILED_ONLY", ignore(ascii_case))]
    RETURN_FAILED_ONLY,
    #[token("REVERSE", ignore(ascii_case))]
    REVERSE,
    #[token("SAMPLE", ignore(ascii_case))]
    SAMPLE,
    #[token("MERGE", ignore(ascii_case))]
    MERGE,
    #[token("MATCHED", ignore(ascii_case))]
    MATCHED,
    #[token("MISSING_FIELD_AS", ignore(ascii_case))]
    MISSING_FIELD_AS,
    #[token("NULL_FIELD_AS", ignore(ascii_case))]
    NULL_FIELD_AS,
    #[token("UNMATCHED", ignore(ascii_case))]
    UNMATCHED,
    #[token("ROW", ignore(ascii_case))]
    ROW,
    #[token("ROWS", ignore(ascii_case))]
    ROWS,
    #[token("ROW_TAG", ignore(ascii_case))]
    ROW_TAG,
    #[token("GRANT", ignore(ascii_case))]
    GRANT,
    #[token("REAL", ignore(ascii_case))]
    REAL,
    #[token("REPEAT", ignore(ascii_case))]
    REPEAT,
    #[token("ROLE", ignore(ascii_case))]
    ROLE,
    #[token("PRECEDING", ignore(ascii_case))]
    PRECEDING,
    #[token("PRECISION", ignore(ascii_case))]
    PRECISION,
    #[token("PRESIGN", ignore(ascii_case))]
    PRESIGN,
    #[token("PRIVILEGES", ignore(ascii_case))]
    PRIVILEGES,
    #[token("QUALIFY", ignore(ascii_case))]
    QUALIFY,
    #[token("REMOVE", ignore(ascii_case))]
    REMOVE,
    #[token("RETAIN", ignore(ascii_case))]
    RETAIN,
    #[token("REVOKE", ignore(ascii_case))]
    REVOKE,
    #[token("RECURSIVE", ignore(ascii_case))]
    RECURSIVE,
    #[token("RETURN", ignore(ascii_case))]
    RETURN,
    #[token("RETURNS", ignore(ascii_case))]
    RETURNS,
    #[token("RESULTSET", ignore(ascii_case))]
    RESULTSET,
    #[token("RUN", ignore(ascii_case))]
    RUN,
    #[token("GRANTS", ignore(ascii_case))]
    GRANTS,
    #[token("REFRESH_MODE", ignore(ascii_case))]
    REFRESH_MODE,
    #[token("RIGHT", ignore(ascii_case))]
    RIGHT,
    #[token("RLIKE", ignore(ascii_case))]
    RLIKE,
    #[token("RAW", ignore(ascii_case))]
    RAW,
    #[token("OPTIMIZED", ignore(ascii_case))]
    OPTIMIZED,
    #[token("DECORRELATED", ignore(ascii_case))]
    DECORRELATED,
    #[token("SATURDAY", ignore(ascii_case))]
    SATURDAY,
    #[token("SCHEMA", ignore(ascii_case))]
    SCHEMA,
    #[token("SCHEMA_EVOLUTION", ignore(ascii_case))]
    SCHEMA_EVOLUTION,
    #[token("SCHEMAS", ignore(ascii_case))]
    SCHEMAS,
    #[token("SECOND", ignore(ascii_case))]
    SECOND,
    #[token("MILLISECOND", ignore(ascii_case))]
    MILLISECOND,
    #[token("SELECT", ignore(ascii_case))]
    SELECT,
    #[token("PIVOT", ignore(ascii_case))]
    PIVOT,
    #[token("UNPIVOT", ignore(ascii_case))]
    UNPIVOT,
    #[token("SEGMENT", ignore(ascii_case))]
    SEGMENT,
    #[token("SET", ignore(ascii_case))]
    SET,
    #[token("UNSET", ignore(ascii_case))]
    UNSET,
    #[token("SESSION", ignore(ascii_case))]
    SESSION,
    #[token("SETTINGS", ignore(ascii_case))]
    SETTINGS,
    #[token("SPATIAL", ignore(ascii_case))]
    SPATIAL,
    #[token("VARIABLES", ignore(ascii_case))]
    VARIABLES,
    #[token("STAGES", ignore(ascii_case))]
    STAGES,
    #[token("STATISTIC", ignore(ascii_case))]
    STATISTIC,
    #[token("SUMMARY", ignore(ascii_case))]
    SUMMARY,
    #[token("SHA256_PASSWORD", ignore(ascii_case))]
    SHA256_PASSWORD,
    #[token("SHOW", ignore(ascii_case))]
    SHOW,
    #[token("SINCE", ignore(ascii_case))]
    SINCE,
    #[token("SIGNED", ignore(ascii_case))]
    SIGNED,
    #[token("SINGLE", ignore(ascii_case))]
    SINGLE,
    #[token("SIZE_LIMIT", ignore(ascii_case))]
    SIZE_LIMIT,
    #[token("MAX_FILES", ignore(ascii_case))]
    MAX_FILES,
    #[token("MONDAY", ignore(ascii_case))]
    MONDAY,
    #[token("SKIP_HEADER", ignore(ascii_case))]
    SKIP_HEADER,
    #[token("SMALLINT", ignore(ascii_case))]
    SMALLINT,
    #[token("SNAPPY", ignore(ascii_case))]
    SNAPPY,
    #[token("SNAPSHOT", ignore(ascii_case))]
    SNAPSHOT,
    #[token("SORTED_BY_CLUSTER_KEY", ignore(ascii_case))]
    SORTED_BY_CLUSTER_KEY,
    #[token("SPLIT_SIZE", ignore(ascii_case))]
    SPLIT_SIZE,
    #[token("STAGE", ignore(ascii_case))]
    STAGE,
    #[token("STAGE_LOCATION", ignore(ascii_case))]
    STAGE_LOCATION,
    #[token("SYNTAX", ignore(ascii_case))]
    SYNTAX,
    #[token("USAGE", ignore(ascii_case))]
    USAGE,
    #[token("ACCESS", ignore(ascii_case))]
    ACCESS,
    #[token("USE_LOGIC_TYPE", ignore(ascii_case))]
    USE_LOGIC_TYPE,
    #[token("USE_RAW_PATH", ignore(ascii_case))]
    USE_RAW_PATH,
    #[token("UPDATE", ignore(ascii_case))]
    UPDATE,
    #[token("UPLOAD", ignore(ascii_case))]
    UPLOAD,
    #[token("SEQUENCE", ignore(ascii_case))]
    SEQUENCE,
    #[token("SEQUENCES", ignore(ascii_case))]
    SEQUENCES,
    #[token("SHARE", ignore(ascii_case))]
    SHARE,
    #[token("SHARES", ignore(ascii_case))]
    SHARES,
    #[token("SUPER", ignore(ascii_case))]
    SUPER,
    #[token("SWAP", ignore(ascii_case))]
    SWAP,
    #[token("STATUS", ignore(ascii_case))]
    STATUS,
    #[token("STORED", ignore(ascii_case))]
    STORED,
    #[token("STREAM", ignore(ascii_case))]
    STREAM,
    #[token("STREAMS", ignore(ascii_case))]
    STREAMS,
    #[token("STRING", ignore(ascii_case))]
    STRING,
    #[token("SUBSTRING", ignore(ascii_case))]
    SUBSTRING,
    #[token("SUBSTR", ignore(ascii_case))]
    SUBSTR,
    #[token("SEMI", ignore(ascii_case))]
    SEMI,
    #[token("SOUNDS", ignore(ascii_case))]
    SOUNDS,
    #[token("STATISTICS", ignore(ascii_case))]
    STATISTICS,
    #[token("STATS_TRUNCATE_LEN", ignore(ascii_case))]
    STATS_TRUNCATE_LEN,
    #[token("SYNC", ignore(ascii_case))]
    SYNC,
    #[token("SYSTEM", ignore(ascii_case))]
    SYSTEM,
    #[token("STORAGE_TYPE", ignore(ascii_case))]
    STORAGE_TYPE,
    #[token("TABLE", ignore(ascii_case))]
    TABLE,
    #[token("TABLES", ignore(ascii_case))]
    TABLES,
    #[token("TAG", ignore(ascii_case))]
    TAG,
    #[token("TAGS", ignore(ascii_case))]
    TAGS,
    #[token("TARGET_LAG", ignore(ascii_case))]
    TARGET_LAG,
    #[token("TEXT", ignore(ascii_case))]
    TEXT,
    #[token("LONGTEXT", ignore(ascii_case))]
    LONGTEXT,
    #[token("MEDIUMTEXT", ignore(ascii_case))]
    MEDIUMTEXT,
    #[token("TINYTEXT", ignore(ascii_case))]
    TINYTEXT,
    #[token("TENANTSETTING", ignore(ascii_case))]
    TENANTSETTING,
    #[token("TENANTS", ignore(ascii_case))]
    TENANTS,
    #[token("TENANT", ignore(ascii_case))]
    TENANT,
    #[token("THEN", ignore(ascii_case))]
    THEN,
    #[token("THROW", ignore(ascii_case))]
    THROW,
    #[token("THURSDAY", ignore(ascii_case))]
    THURSDAY,
    #[token("TIME", ignore(ascii_case))]
    TIME,
    #[token("TIMESTAMP", ignore(ascii_case))]
    TIMESTAMP,
    #[token("TIMESTAMP_NTZ", ignore(ascii_case))]
    TIMESTAMP_NTZ,
    #[token("TIMESTAMP_TZ", ignore(ascii_case))]
    TIMESTAMP_TZ,
    #[token("TIMEZONE_HOUR", ignore(ascii_case))]
    TIMEZONE_HOUR,
    #[token("TIMEZONE_MINUTE", ignore(ascii_case))]
    TIMEZONE_MINUTE,
    #[token("TIMEZONE", ignore(ascii_case))]
    TIMEZONE,
    #[token("TINYINT", ignore(ascii_case))]
    TINYINT,
    #[token("TO", ignore(ascii_case))]
    TO,
    #[token("TOKEN", ignore(ascii_case))]
    TOKEN,
    #[token("TRAILING", ignore(ascii_case))]
    TRAILING,
    #[token("TRANSIENT", ignore(ascii_case))]
    TRANSIENT,
    #[token("TRIM", ignore(ascii_case))]
    TRIM,
    #[token("TRIM_SPACE", ignore(ascii_case))]
    TRIM_SPACE,
    #[token("TRUE", ignore(ascii_case))]
    TRUE,
    #[token("TRUNCATE", ignore(ascii_case))]
    TRUNCATE,
    #[token("TRY_CAST", ignore(ascii_case))]
    TRY_CAST,
    #[token("TSV", ignore(ascii_case))]
    TSV,
    #[token("TTL", ignore(ascii_case))]
    TTL,
    #[token("TUESDAY", ignore(ascii_case))]
    TUESDAY,
    #[token("TUPLE", ignore(ascii_case))]
    TUPLE,
    #[token("TYPE", ignore(ascii_case))]
    TYPE,
    #[token("UNBOUNDED", ignore(ascii_case))]
    UNBOUNDED,
    #[token("UNION", ignore(ascii_case))]
    UNION,
    #[token("UINT16", ignore(ascii_case))]
    UINT16,
    #[token("UINT32", ignore(ascii_case))]
    UINT32,
    #[token("UINT64", ignore(ascii_case))]
    UINT64,
    #[token("UINT8", ignore(ascii_case))]
    UINT8,
    #[token("UNDROP", ignore(ascii_case))]
    UNDROP,
    #[token("UNSIGNED", ignore(ascii_case))]
    UNSIGNED,
    #[token("URL", ignore(ascii_case))]
    URL,
    #[token("METHOD", ignore(ascii_case))]
    METHOD,
    #[token("AUTHORIZATION_HEADER", ignore(ascii_case))]
    AUTHORIZATION_HEADER,
    #[token("USE", ignore(ascii_case))]
    USE,
    #[token("USER", ignore(ascii_case))]
    USER,
    #[token("USERS", ignore(ascii_case))]
    USERS,
    #[token("USING", ignore(ascii_case))]
    USING,
    #[token("VACUUM", ignore(ascii_case))]
    VACUUM,
    #[token("VALUES", ignore(ascii_case))]
    VALUES,
    #[token("VARBINARY", ignore(ascii_case))]
    VARBINARY,
    #[token("VARCHAR", ignore(ascii_case))]
    VARCHAR,
    #[token("VARIANT", ignore(ascii_case))]
    VARIANT,
    #[token("VARIABLE", ignore(ascii_case))]
    VARIABLE,
    #[token("VECTOR", ignore(ascii_case))]
    VECTOR,
    #[token("VERBOSE", ignore(ascii_case))]
    VERBOSE,
    #[token("VOLATILE", ignore(ascii_case))]
    VOLATILE,
    #[token("GRAPHICAL", ignore(ascii_case))]
    GRAPHICAL,
    #[token("VIEW", ignore(ascii_case))]
    VIEW,
    #[token("VIEWS", ignore(ascii_case))]
    VIEWS,
    #[token("VIRTUAL", ignore(ascii_case))]
    VIRTUAL,
    #[token("WHEN", ignore(ascii_case))]
    WHEN,
    #[token("WHERE", ignore(ascii_case))]
    WHERE,
    #[token("WHILE", ignore(ascii_case))]
    WHILE,
    #[token("WINDOW", ignore(ascii_case))]
    WINDOW,
    #[token("WITH", ignore(ascii_case))]
    WITH,
    #[token("WITHIN", ignore(ascii_case))]
    WITHIN,
    #[token("XML", ignore(ascii_case))]
    XML,
    #[token("XOR", ignore(ascii_case))]
    XOR,
    #[token("XZ", ignore(ascii_case))]
    XZ,
    #[token("YEAR", ignore(ascii_case))]
    YEAR,
    #[token("ZIP", ignore(ascii_case))]
    ZIP,
    #[token("ZSTD", ignore(ascii_case))]
    ZSTD,
    #[token("NULLIF", ignore(ascii_case))]
    NULLIF,
    #[token("COALESCE", ignore(ascii_case))]
    COALESCE,
    #[token("RANDOM", ignore(ascii_case))]
    RANDOM,
    #[token("IFNULL", ignore(ascii_case))]
    IFNULL,
    #[token("NULLS", ignore(ascii_case))]
    NULLS,
    #[token("FIRST", ignore(ascii_case))]
    FIRST,
    #[token("LAST", ignore(ascii_case))]
    LAST,
    #[token("IGNORE_RESULT", ignore(ascii_case))]
    IGNORE_RESULT,
    #[token("GROUPING", ignore(ascii_case))]
    GROUPING,
    #[token("SETS", ignore(ascii_case))]
    SETS,
    #[token("CUBE", ignore(ascii_case))]
    CUBE,
    #[token("ROLLUP", ignore(ascii_case))]
    ROLLUP,
    #[token("INDEXES", ignore(ascii_case))]
    INDEXES,
    #[token("ADDRESS", ignore(ascii_case))]
    ADDRESS,
    #[token("OWNERSHIP", ignore(ascii_case))]
    OWNERSHIP,
    #[token("READ", ignore(ascii_case))]
    READ,
    #[token("WRITE", ignore(ascii_case))]
    WRITE,
    #[token("UDF", ignore(ascii_case))]
    UDF,
    #[token("HANDLER", ignore(ascii_case))]
    HANDLER,
    #[token("HEADERS", ignore(ascii_case))]
    HEADERS,
    #[token("LANGUAGE", ignore(ascii_case))]
    LANGUAGE,
    #[token("IMPORTS", ignore(ascii_case))]
    IMPORTS,
    #[token("PACKAGES", ignore(ascii_case))]
    PACKAGES,
    #[token("STATE", ignore(ascii_case))]
    STATE,
    #[token("TASK", ignore(ascii_case))]
    TASK,
    #[token("TASKS", ignore(ascii_case))]
    TASKS,
    #[token("TOP", ignore(ascii_case))]
    TOP,
    #[token("WAREHOUSE", ignore(ascii_case))]
    WAREHOUSE,
    #[token("WORKER", ignore(ascii_case))]
    WORKER,
    #[token("SCHEDULE", ignore(ascii_case))]
    SCHEDULE,
    #[token("SUSPEND_TASK_AFTER_NUM_FAILURES", ignore(ascii_case))]
    SUSPEND_TASK_AFTER_NUM_FAILURES,
    #[token("CRON", ignore(ascii_case))]
    CRON,
    #[token("EXECUTE", ignore(ascii_case))]
    EXECUTE,
    #[token("SUSPEND", ignore(ascii_case))]
    SUSPEND,
    #[token("RESUME", ignore(ascii_case))]
    RESUME,
    #[token("PIPE", ignore(ascii_case))]
    PIPE,
    #[token("NOTIFICATION", ignore(ascii_case))]
    NOTIFICATION,
    #[token("RULE", ignore(ascii_case))]
    RULE,
    #[token("EXTERNAL", ignore(ascii_case))]
    EXTERNAL,
    #[token("MODE", ignore(ascii_case))]
    MODE,
    #[token("VALUE_LIST", ignore(ascii_case))]
    VALUE_LIST,
    #[token("ALLOWED_NETWORK_RULES", ignore(ascii_case))]
    ALLOWED_NETWORK_RULES,
    #[token("EXTERNAL_ACCESS_INTEGRATIONS", ignore(ascii_case))]
    EXTERNAL_ACCESS_INTEGRATIONS,
    #[token("INTEGRATION", ignore(ascii_case))]
    INTEGRATION,
    #[token("ENABLED", ignore(ascii_case))]
    ENABLED,
    #[token("WEBHOOK", ignore(ascii_case))]
    WEBHOOK,
    #[token("WEBHOOK_BODY_TEMPLATE", ignore(ascii_case))]
    WEBHOOK_BODY_TEMPLATE,
    #[token("WEDNESDAY", ignore(ascii_case))]
    WEDNESDAY,
    #[token("ERROR_INTEGRATION", ignore(ascii_case))]
    ERROR_INTEGRATION,
    #[token("AUTO_INGEST", ignore(ascii_case))]
    AUTO_INGEST,
    #[token("PIPE_EXECUTION_PAUSED", ignore(ascii_case))]
    PIPE_EXECUTION_PAUSED,
    #[token("PREFIX", ignore(ascii_case))]
    PREFIX,
    #[token("MODIFIED_AFTER", ignore(ascii_case))]
    MODIFIED_AFTER,
    #[token("UNTIL", ignore(ascii_case))]
    UNTIL,
    #[token("BEGIN", ignore(ascii_case))]
    BEGIN,
    #[token("TRANSACTION", ignore(ascii_case))]
    TRANSACTION,
    #[token("COMMIT", ignore(ascii_case))]
    COMMIT,
    #[token("ABORT", ignore(ascii_case))]
    ABORT,
    #[token("ROLLBACK", ignore(ascii_case))]
    ROLLBACK,
    #[token("TEMPORARY", ignore(ascii_case))]
    TEMPORARY,
    #[token("TEMP", ignore(ascii_case))]
    TEMP,
    #[token("SECONDS", ignore(ascii_case))]
    SECONDS,
    #[token("DAYS", ignore(ascii_case))]
    DAYS,
    #[token("DICTIONARY", ignore(ascii_case))]
    DICTIONARY,
    #[token("DICTIONARIES", ignore(ascii_case))]
    DICTIONARIES,
    #[token("PRIMARY", ignore(ascii_case))]
    PRIMARY,
    #[token("SOURCE", ignore(ascii_case))]
    SOURCE,
    #[token("SQL", ignore(ascii_case))]
    SQL,
    #[token("SUNDAY", ignore(ascii_case))]
    SUNDAY,
    #[token("WAREHOUSES", ignore(ascii_case))]
    WAREHOUSES,
    #[token("WORKERS", ignore(ascii_case))]
    WORKERS,
    #[token("INSPECT", ignore(ascii_case))]
    INSPECT,
    #[token("ASSIGN", ignore(ascii_case))]
    ASSIGN,
    #[token("NODES", ignore(ascii_case))]
    NODES,
    #[token("UNASSIGN", ignore(ascii_case))]
    UNASSIGN,
    #[token("ONLINE", ignore(ascii_case))]
    ONLINE,
    #[token("WORKLOAD", ignore(ascii_case))]
    WORKLOAD,
    #[token("GROUPS", ignore(ascii_case))]
    GROUPS,
    #[token("REPORT", ignore(ascii_case))]
    REPORT,
    #[token("ISSUE", ignore(ascii_case))]
    ISSUE,
    #[token("ZONE", ignore(ascii_case))]
    ZONE,
}

// Reference: https://www.postgresql.org/docs/current/sql-keywords-appendix.html
impl TokenKind {
    pub fn is_literal(&self) -> bool {
        matches!(
            self,
            LiteralInteger
                | LiteralFloat
                | LiteralString
                | LiteralCodeString
                | PGLiteralHex
                | MySQLLiteralHex
        )
    }

    pub fn is_keyword(&self) -> bool {
        !matches!(
            self,
            Ident
                | LiteralString
                | LiteralCodeString
                | PGLiteralHex
                | MySQLLiteralHex
                | LiteralInteger
                | LiteralFloat
                | HintPrefix
                | HintSuffix
                | DoubleEq
                | Eq
                | NotEq
                | Lt
                | Gt
                | Lte
                | Gte
                | Spaceship
                | Plus
                | Minus
                | Multiply
                | Divide
                | IntDiv
                | Modulo
                | StringConcat
                | LParen
                | RParen
                | Comma
                | Dot
                | Colon
                | DoubleColon
                | ColonEqual
                | SemiColon
                | Backslash
                | LBracket
                | RBracket
                | BitWiseAnd
                | BitWiseOr
                | Caret
                | Factorial
                | LBrace
                | RBrace
                | Dollar
                | RArrow
                | LongRArrow
                | HashRArrow
                | HashLongRArrow
                | FatRArrow
                | BitWiseXor
                | BitWiseNot
                | TildeAsterisk
                | ExclamationMarkTilde
                | ExclamationMarkTildeAsterisk
                | ShiftLeft
                | ShiftRight
                | DoubleExclamationMark
                | Abs
                | SquareRoot
                | CubeRoot
                | L1DISTANCE
                | L2DISTANCE
                | Placeholder
                | QuestionOr
                | QuestionAnd
                | ArrowAt
                | AtArrow
                | AtQuestion
                | AtAt
                | HashMinus
                | EOI
        )
    }

    pub fn is_reserved_function_name(&self) -> bool {
        matches!(
            self,
            TokenKind::ALL
            // | TokenKind::ANALYSE
            | TokenKind::ANALYZE
            | TokenKind::AND
            // | TokenKind::ANY
            | TokenKind::ASC
            // | TokenKind::ASYMMETRIC
            | TokenKind::BETWEEN
            | TokenKind::BIGINT
            // | TokenKind::BIT
            | TokenKind::BOOLEAN
            | TokenKind::BOTH
            | TokenKind::CASE
            | TokenKind::CAST
            // | TokenKind::CHECK
            // | TokenKind::COALESCE
            // | TokenKind::COLLATE
            // | TokenKind::COLUMN
            // | TokenKind::CONSTRAINT
            // | TokenKind::CURRENT_CATALOG
            // | TokenKind::CURRENT_DATE
            // | TokenKind::CURRENT_ROLE
            // | TokenKind::CURRENT_TIME
            // | TokenKind::CURRENT_TIMESTAMP
            // | TokenKind::CURRENT_USER
            // | TokenKind::DEC
            // | TokenKind::DECIMAL
            | TokenKind::DEFAULT
            // | TokenKind::DEFERRABLE
            | TokenKind::DESC
            | TokenKind::DISTINCT
            | TokenKind::DO
            | TokenKind::ELSE
            | TokenKind::END
            | TokenKind::EXISTS
            | TokenKind::EXTRACT
            | TokenKind::DATE_PART
            | TokenKind::DATEPART
            | TokenKind::DATEDIFF
            | TokenKind::DATESUB
            | TokenKind::DATEBETWEEN
            | TokenKind::FALSE
            | TokenKind::FLOAT
            // | TokenKind::FOREIGN
            // | TokenKind::GREATEST
            // | TokenKind::GROUPING
            | TokenKind::CUBE
            | TokenKind::ROLLUP
            // | TokenKind::IFNULL
            | TokenKind::IN
            | TokenKind::IDENTIFIER
            // | TokenKind::INITIALLY
            // | TokenKind::INOUT
            | TokenKind::INT
            | TokenKind::INTEGER
            | TokenKind::INTERVAL
            | TokenKind::LATERAL
            | TokenKind::LEADING
            // | TokenKind::LEAST
            // | TokenKind::LOCALTIME
            // | TokenKind::LOCALTIMESTAMP
            // | TokenKind::NATIONAL
            // | TokenKind::NCHAR
            // | TokenKind::NONE
            // | TokenKind::NORMALIZE
            | TokenKind::NOT
            | TokenKind::NULL
            // | TokenKind::NULLIF
            // | TokenKind::NUMERIC
            // | TokenKind::ONLY
            | TokenKind::OR
            // | TokenKind::OUT
            // | TokenKind::OVERLAY
            // | TokenKind::PLACING
            | TokenKind::POSITION
            // | TokenKind::PRIMARY
            // | TokenKind::REAL
            // | TokenKind::REFERENCES
            // | TokenKind::ROW
            | TokenKind::SELECT
            // | TokenKind::SESSION_USER
            // | TokenKind::SETOF
            | TokenKind::SHARE
            | TokenKind::SHARES
            | TokenKind::SMALLINT
            | TokenKind::SOME
            | TokenKind::SUBSTRING
            | TokenKind::SUBSTR
            // | TokenKind::SYMMETRIC
            | TokenKind::TABLE
            | TokenKind::THEN
            // | TokenKind::TIME
            // | TokenKind::TIMESTAMP
            | TokenKind::TRAILING
            // | TokenKind::TREAT
            // | TokenKind::TRIM
            | TokenKind::TRUE
            | TokenKind::TRY_CAST
            // | TokenKind::UNIQUE
            //| TokenKind::USER
            | TokenKind::USING
            | TokenKind::VALUES
            | TokenKind::VARCHAR
            // | TokenKind::VARIADIC
            // | TokenKind::XMLATTRIBUTES
            // | TokenKind::XMLCONCAT
            // | TokenKind::XMLELEMENT
            // | TokenKind::XMLEXISTS
            // | TokenKind::XMLFOREST
            // | TokenKind::XMLNAMESPACES
            // | TokenKind::XMLPARSE
            // | TokenKind::XMLPI
            // | TokenKind::XMLROOT
            // | TokenKind::XMLSERIALIZE
            // | TokenKind::XMLTABLE
            | TokenKind::WHEN
            // | TokenKind::ARRAY
            | TokenKind::AS
            // | TokenKind::CHAR
            | TokenKind::CHARACTER
            | TokenKind::CREATE
            | TokenKind::ATTACH
            | TokenKind::EXCEPT
            | TokenKind::FETCH
            | TokenKind::FOR
            | TokenKind::FROM
            // | TokenKind::GRANT
            | TokenKind::GROUP
            | TokenKind::HAVING
            | TokenKind::INTERSECT
            | TokenKind::INTO
            | TokenKind::LIMIT
            | TokenKind::OFFSET
            | TokenKind::ON
            | TokenKind::OF
            | TokenKind::ORDER
            | TokenKind::OVER
            | TokenKind::QUALIFY
            | TokenKind::ROWS
            // | TokenKind::PRECISION
            // | TokenKind::RETURNING
            | TokenKind::TO
            | TokenKind::UNION
            | TokenKind::WHERE
            // | TokenKind::WINDOW
            | TokenKind::WITH
            | TokenKind::DATE_ADD
            | TokenKind::DATEADD
            | TokenKind::DATE_DIFF
            | TokenKind::DATE_SUB
            | TokenKind::DATE_BETWEEN
            | TokenKind::DATE_TRUNC
            | TokenKind::TIME_SLICE
            | TokenKind::TRUNC
            | TokenKind::LAST_DAY
            | TokenKind::PREVIOUS_DAY
            | TokenKind::NEXT_DAY
            | TokenKind::IGNORE_RESULT
        )
    }

    pub fn is_reserved_ident(&self, after_as: bool) -> bool {
        match self {
            | TokenKind::ALL
            // | TokenKind::ANALYSE
            | TokenKind::ANALYZE
            | TokenKind::AND
            | TokenKind::ANY
            | TokenKind::FUNCTION
            | TokenKind::PROCEDURE
            | TokenKind::SEQUENCE
            | TokenKind::ASC
            | TokenKind::ANTI
            // | TokenKind::ASYMMETRIC
            // | TokenKind::AUTHORIZATION
            // | TokenKind::BINARY
            | TokenKind::BOTH
            | TokenKind::BLOCK
            | TokenKind::CASE
            | TokenKind::CAST
            // | TokenKind::CHECK
            // | TokenKind::COLLATE
            // | TokenKind::COLLATION
            // | TokenKind::COLUMN
            // | TokenKind::CONCURRENTLY
            // | TokenKind::CONSTRAINT
            | TokenKind::CONNECTION
            | TokenKind::CROSS
            // | TokenKind::CURRENT_CATALOG
            // | TokenKind::CURRENT_DATE
            // | TokenKind::CURRENT_ROLE
            // | TokenKind::CURRENT_SCHEMA
            // | TokenKind::CURRENT_TIME
            | TokenKind::CURRENT_TIMESTAMP
            // | TokenKind::CURRENT_USER
            // | TokenKind::DEFERRABLE
            | TokenKind::DESC
            | TokenKind::DISTINCT
            | TokenKind::DO
            | TokenKind::ELSE
            | TokenKind::END
            | TokenKind::FALSE
            // | TokenKind::FOREIGN
            // | TokenKind::FREEZE
            | TokenKind::FOR
            | TokenKind::FULL
            // | TokenKind::ILIKE
            | TokenKind::IN
            | TokenKind::IDENTIFIER
            // | TokenKind::INITIALLY
            | TokenKind::INNER
            | TokenKind::IS
            | TokenKind::JOIN
            | TokenKind::LATERAL
            | TokenKind::LEADING
            | TokenKind::LEFT
            | TokenKind::LIKE
            // | TokenKind::LOCALTIME
            // | TokenKind::LOCALTIMESTAMP
            | TokenKind::NATURAL
            | TokenKind::NOT
            | TokenKind::NULL
            // | TokenKind::ONLY
            | TokenKind::OR
            // | TokenKind::PLACING
            // | TokenKind::PRIMARY
            // | TokenKind::REFERENCES
            | TokenKind::RIGHT
            | TokenKind::SELECT
            | TokenKind::PIVOT
            | TokenKind::UNPIVOT
            // | TokenKind::SESSION_USER
            // | TokenKind::SIMILAR
            | TokenKind::SOME
            | TokenKind::SEMI
            | TokenKind::SET
            | TokenKind::SAMPLE
            // | TokenKind::SYMMETRIC
            // | TokenKind::TABLESAMPLE
            | TokenKind::THEN
            | TokenKind::TRAILING
            | TokenKind::TRUE
            // | TokenKind::UNIQUE
            //| TokenKind::USER
            | TokenKind::USING
            // | TokenKind::VARIADIC
            // | TokenKind::VERBOSE
            | TokenKind::WHEN => true,
            | TokenKind::ARRAY
            | TokenKind::AS
            | TokenKind::ASOF
            | TokenKind::BETWEEN
            | TokenKind::CREATE
            | TokenKind::ATTACH
            | TokenKind::EXCEPT
            | TokenKind::FETCH
            | TokenKind::FROM
            | TokenKind::GRANT
            | TokenKind::GROUP
            | TokenKind::HAVING
            | TokenKind::INTERSECT
            | TokenKind::INTO
            // | TokenKind::ISNULL
            | TokenKind::LIMIT
            | TokenKind::FORMAT
            // | TokenKind::NOTNULL
            | TokenKind::OFFSET
            | TokenKind::ON
            | TokenKind::OF
            | TokenKind::ORDER
            | TokenKind::OVER
            | TokenKind::PARTITION
            | TokenKind::QUALIFY
            | TokenKind::ROWS
            // | TokenKind::OVERLAPS
            // | TokenKind::RETURNING
            | TokenKind::STAGE
            | TokenKind::UDF
            | TokenKind::SHARE
            | TokenKind::SHARES
            | TokenKind::TO
            | TokenKind::UNION
            | TokenKind::WHERE
            | TokenKind::WINDOW
            | TokenKind::WITH
            | TokenKind::IGNORE_RESULT
            | TokenKind::MASKING
            | TokenKind::ROW
            | TokenKind::POLICY
            | TokenKind::TASK
            | TokenKind::PIPE
            | TokenKind::STREAM
            | TokenKind::NOTIFICATION
            if !after_as => true,
            _ => false
        }
    }

    pub(crate) fn is_grant_reserved_ident(&self, after_as: bool, in_grant: bool) -> bool {
        match self {
            TokenKind::WAREHOUSE | TokenKind::PROCEDURE if in_grant => true,
            _ => self.is_reserved_ident(after_as),
        }
    }

    /// Whether the keyword is not reserved as an identifier, but is not read as a column
    /// reference at the start of an expression or of a select list: it is read as an
    /// operator, as a function without parentheses or as `TOP`.
    pub(crate) fn is_reserved_in_expr(&self) -> bool {
        matches!(
            self,
            TokenKind::CURRENT_DATE
                | TokenKind::CURRENT_TIME
                | TokenKind::DIV
                | TokenKind::ILIKE
                | TokenKind::REGEXP
                | TokenKind::RLIKE
                | TokenKind::XOR
                | TokenKind::TOP
        )
    }
}

/// The kind of the token that `name`, written unquoted, is lexed as, if it is lexed as
/// one token.
pub(crate) fn single_token_kind(name: &str) -> Option<TokenKind> {
    let mut lexer = TokenKind::lexer(name);
    let kind = lexer.next()?;
    (lexer.span() == (0..name.len())).then_some(kind)
}

/// The kind of the identifier or keyword token that `name`, written unquoted, is lexed
/// as, if it is lexed as one such token.
///
/// A name of identifier characters can still be more than one token: a keyword is
/// matched by its ASCII letters only, so a keyword followed by a character that only
/// continues an identifier past ASCII, such as `select列`, is that keyword and then an
/// identifier.
///
/// `TokenKind::is_keyword` is true for every kind it does not list, such as
/// `LiteralAtString` (`@stage`) or `ColumnPosition` (`$1`), so a keyword is also checked
/// by its text: every keyword is spelled with ASCII letters, digits and `_`.
pub(crate) fn word_token_kind(name: &str) -> Option<TokenKind> {
    single_token_kind(name).filter(|kind| {
        *kind == TokenKind::Ident
            || (kind.is_keyword()
                && name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    })
}

/// Whether `name`, written unquoted, is lexed as one identifier or keyword token, see
/// [`word_token_kind`].
pub fn is_ident_or_keyword_token(name: &str) -> bool {
    word_token_kind(name).is_some()
}

/// Whether `name`, written unquoted, is lexed as one identifier token, not a keyword.
///
/// Wherever an identifier is accepted, an identifier token is read as that identifier.
/// A keyword is not: even where it is not reserved, it can be read as something else
/// depending on the tokens after it, such as `interval + 1` read as an interval, or
/// `current_date` read as a function call.
pub fn is_ident_token(name: &str) -> bool {
    single_token_kind(name) == Some(TokenKind::Ident)
}

pub fn all_reserved_keywords() -> impl Iterator<Item = String> {
    TokenKind::iter()
        .filter(TokenKind::is_keyword)
        .filter(|token| token.is_reserved_ident(false) || token.is_reserved_function_name())
        .map(|token| format!("{:?}", token))
}

#[cfg(test)]
mod tests {
    use logos::Logos;

    use super::TokenKind;
    use super::all_reserved_keywords;

    /// The regexes `lex_quoted` replaces.
    #[derive(Logos, Debug, PartialEq)]
    enum QuotedRegex {
        #[error]
        Error,
        #[regex(r#"`([^`]|``)*`"#)]
        #[regex(r#""([^"\\]|\\.|"")*""#)]
        #[regex(r#"'([^'\\]|\\.|'')*'"#)]
        LiteralString,
    }

    #[test]
    fn test_quoted_string_matches_regex() {
        // Every string of up to 6 of these characters after an opening quote.
        let alphabet = ['\'', '"', '`', '\\', '\n', 'a', 'é'];
        let mut bodies = vec![String::new()];
        let mut checked = 0;
        for _ in 0..6 {
            bodies = bodies
                .iter()
                .flat_map(|body| alphabet.iter().map(move |c| format!("{body}{c}")))
                .collect();
            for body in &bodies {
                for quote in ['\'', '"', '`'] {
                    let source = format!("{quote}{body}");
                    let expected = QuotedRegex::lexer(&source)
                        .spanned()
                        .next()
                        .filter(|(token, _)| *token == QuotedRegex::LiteralString)
                        .map(|(_, span)| span);
                    let actual = TokenKind::lexer(&source)
                        .spanned()
                        .next()
                        .filter(|(token, _)| *token == TokenKind::LiteralString)
                        .map(|(_, span)| span);
                    assert_eq!(actual, expected, "{source:?}");
                    checked += 1;
                }
            }
        }
        assert!(checked > 300_000);
    }

    /// Lexing a long literal used to take a call per byte, which overflowed the stack of a
    /// debug build.
    #[test]
    fn test_long_quoted_string() {
        let literal = format!("'{}'", "a''\\'".repeat(200_000));
        let tokens = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                TokenKind::lexer(&format!("SELECT {literal}"))
                    .spanned()
                    .map(|(token, span)| (token, span.len()))
                    .collect::<Vec<_>>()
            })
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(tokens[1..], [(TokenKind::LiteralString, 1_000_002)]);
    }

    #[test]
    fn test_is_ident_or_keyword_token() {
        use super::is_ident_or_keyword_token;

        for name in [
            "pan",
            "select",
            "Current_Date",
            "列",
            "列select",
            "select$1",
            "a列",
        ] {
            assert!(is_ident_or_keyword_token(name), "{name}");
        }
        for name in [
            "select列",
            "current_date列",
            "FROMé",
            "",
            "a b",
            "`a`",
            "@s",
            "$1",
            "$abc",
            "~",
        ] {
            assert!(!is_ident_or_keyword_token(name), "{name}");
        }
    }

    #[test]
    fn test_all_reserved_keywords_only_returns_reserved_keywords() {
        let keywords = all_reserved_keywords().collect::<Vec<_>>();

        assert!(keywords.contains(&"SELECT".to_string()));
        assert!(keywords.contains(&"TABLE".to_string()));
        assert!(!keywords.contains(&"DATABASE".to_string()));
        assert!(!keywords.contains(&"Whitespace".to_string()));
    }
}

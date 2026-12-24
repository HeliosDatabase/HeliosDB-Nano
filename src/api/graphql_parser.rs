//! Pure-Rust recursive-descent GraphQL parser (zero external GraphQL dependencies).
//!
//! Supports queries, mutations, variables with defaults, aliases, nested selections,
//! inline and named fragments, `@include` / `@skip` directives, and full input values
//! (objects, lists, ints, floats, strings, booleans, null, enums, variables).
//! Rejects `subscription` operations with `ParseError::unsupported` (`501`).

#![forbid(unsafe_code)]

use std::collections::HashMap;

/// How deep selection sets, input values and types may nest, with the fragments
/// of the document filled in. As much as a JSON document of variables may.
const MAX_DEPTH: usize = 128;

#[derive(Debug, Clone)]
pub struct ParseError {
    pub message: String,
    pub unsupported: bool,
}

impl ParseError {
    fn syntax(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            unsupported: false,
        }
    }

    fn too_deep() -> Self {
        Self::syntax(format!("The document is nested deeper than {MAX_DEPTH} levels"))
    }

    fn unsupported(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            unsupported: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Document {
    pub operations: Vec<Operation>,
    pub fragments: HashMap<String, FragmentDef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationKind {
    Query,
    Mutation,
}

#[derive(Debug, Clone)]
pub struct Operation {
    pub kind: OperationKind,
    pub name: Option<String>,
    pub variables: Vec<VariableDef>,
    pub selection_set: Vec<Selection>,
}

#[derive(Debug, Clone)]
pub struct VariableDef {
    pub name: String,
    pub default_value: Option<InputValue>,
}

#[derive(Debug, Clone)]
pub struct FragmentDef {
    pub type_condition: String,
    pub selection_set: Vec<Selection>,
}

#[derive(Debug, Clone)]
pub enum Selection {
    Field(Field),
    FragmentSpread {
        name: String,
        directives: Vec<Directive>,
    },
    InlineFragment {
        type_condition: Option<String>,
        directives: Vec<Directive>,
        selection_set: Vec<Selection>,
    },
}

#[derive(Debug, Clone)]
pub struct Field {
    pub alias: Option<String>,
    pub name: String,
    pub arguments: Vec<(String, InputValue)>,
    pub directives: Vec<Directive>,
    pub selection_set: Vec<Selection>,
}

impl Field {
    pub fn response_key(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }
}

#[derive(Debug, Clone)]
pub struct Directive {
    pub name: String,
    pub arguments: Vec<(String, InputValue)>,
}

#[derive(Debug, Clone)]
pub enum InputValue {
    Variable(String),
    Int(i64),
    Float(f64),
    String(String),
    Boolean(bool),
    Null,
    Enum(String),
    List(Vec<InputValue>),
    Object(Vec<(String, InputValue)>),
}

// ── Lexer ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Bang,
    Dollar,
    LParen,
    RParen,
    Spread,
    Colon,
    Equals,
    At,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Name(String),
    Int(i64),
    Float(f64),
    Str(String),
}

fn tokenize(src: &str) -> Result<Vec<Tok>, ParseError> {
    let mut toks = Vec::new();
    let bytes = src.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let Some(&b) = bytes.get(i) else { break };
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n' | b',') {
            i += 1;
            continue;
        }
        if b == b'#' {
            while i < bytes.len() && bytes.get(i) != Some(&b'\n') {
                i += 1;
            }
            continue;
        }
        match b {
            b'!' => { toks.push(Tok::Bang); i += 1; }
            b'$' => { toks.push(Tok::Dollar); i += 1; }
            b'(' => { toks.push(Tok::LParen); i += 1; }
            b')' => { toks.push(Tok::RParen); i += 1; }
            b':' => { toks.push(Tok::Colon); i += 1; }
            b'=' => { toks.push(Tok::Equals); i += 1; }
            b'@' => { toks.push(Tok::At); i += 1; }
            b'[' => { toks.push(Tok::LBracket); i += 1; }
            b']' => { toks.push(Tok::RBracket); i += 1; }
            b'{' => { toks.push(Tok::LBrace); i += 1; }
            b'}' => { toks.push(Tok::RBrace); i += 1; }
            b'.' => {
                if bytes.get(i + 1) == Some(&b'.') && bytes.get(i + 2) == Some(&b'.') {
                    toks.push(Tok::Spread);
                    i += 3;
                } else {
                    return Err(ParseError::syntax("Unexpected '.' in GraphQL document"));
                }
            }
            b'"' => {
                if bytes.get(i + 1) == Some(&b'"') && bytes.get(i + 2) == Some(&b'"') {
                    // Block string """..."""
                    i += 3;
                    let start = i;
                    let mut closed = false;
                    while i < bytes.len() {
                        if bytes.get(i) == Some(&b'"')
                            && bytes.get(i + 1) == Some(&b'"')
                            && bytes.get(i + 2) == Some(&b'"')
                            && i.checked_sub(1).and_then(|p| bytes.get(p)) != Some(&b'\\')
                        {
                            let s = src.get(start..i).unwrap_or("").to_string();
                            toks.push(Tok::Str(s));
                            i += 3;
                            closed = true;
                            break;
                        }
                        i += 1;
                    }
                    if !closed {
                        return Err(ParseError::syntax("Unterminated block string"));
                    }
                } else {
                    i += 1;
                    let mut out = String::new();
                    let mut closed = false;
                    while i < bytes.len() {
                        let Some(&c) = bytes.get(i) else { break };
                        if c == b'"' {
                            i += 1;
                            closed = true;
                            break;
                        }
                        if c == b'\\' {
                            i += 1;
                            let esc = bytes.get(i).copied().ok_or_else(|| ParseError::syntax("Unterminated escape"))?;
                            match esc {
                                b'"' => out.push('"'),
                                b'\\' => out.push('\\'),
                                b'/' => out.push('/'),
                                b'b' => out.push('\x08'),
                                b'f' => out.push('\x0c'),
                                b'n' => out.push('\n'),
                                b'r' => out.push('\r'),
                                b't' => out.push('\t'),
                                other => {
                                    out.push(other as char);
                                }
                            }
                            i += 1;
                        } else {
                            let ch = src
                                .get(i..)
                                .and_then(|s| s.chars().next())
                                .ok_or_else(|| ParseError::syntax("Invalid UTF-8 in string"))?;
                            out.push(ch);
                            i += ch.len_utf8();
                        }
                    }
                    if !closed {
                        return Err(ParseError::syntax("Unterminated string literal"));
                    }
                    toks.push(Tok::Str(out));
                }
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                let mut is_float = false;
                if b == b'-' {
                    i += 1;
                }
                while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    i += 1;
                }
                if bytes.get(i) == Some(&b'.') {
                    is_float = true;
                    i += 1;
                    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                        i += 1;
                    }
                }
                if matches!(bytes.get(i), Some(b'e' | b'E')) {
                    is_float = true;
                    i += 1;
                    if matches!(bytes.get(i), Some(b'+' | b'-')) {
                        i += 1;
                    }
                    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                        i += 1;
                    }
                }
                let raw = src.get(start..i).unwrap_or("");
                if is_float {
                    let f = raw
                        .parse::<f64>()
                        .map_err(|e| ParseError::syntax(format!("Invalid float '{raw}': {e}")))?;
                    toks.push(Tok::Float(f));
                } else {
                    let n = raw
                        .parse::<i64>()
                        .map_err(|e| ParseError::syntax(format!("Invalid integer '{raw}': {e}")))?;
                    toks.push(Tok::Int(n));
                }
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                let start = i;
                while bytes
                    .get(i)
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_')
                {
                    i += 1;
                }
                let name = src.get(start..i).unwrap_or("").to_string();
                toks.push(Tok::Name(name));
            }
            other => {
                return Err(ParseError::syntax(format!(
                    "Unexpected character '{}' in GraphQL document",
                    other as char
                )));
            }
        }
    }
    Ok(toks)
}

// ── Parser ───────────────────────────────────────────────────────────────────

struct Parser<'a> {
    toks: &'a [Tok],
    pos: usize,
    /// Selection sets, lists, objects and list types that are open.
    depth: usize,
    /// The value that is being read is the default of a variable.
    in_default: bool,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&'a Tok> {
        self.toks.get(self.pos)
    }

    fn next(&mut self) -> Option<&'a Tok> {
        let t = self.toks.get(self.pos)?;
        self.pos += 1;
        Some(t)
    }

    /// Read something that can contain itself.
    fn nested<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T, ParseError>) -> Result<T, ParseError> {
        if self.depth >= MAX_DEPTH {
            return Err(ParseError::too_deep());
        }
        self.depth += 1;
        let result = read(self);
        self.depth -= 1;
        result
    }

    fn take_name(&mut self, ctx: &str) -> Result<String, ParseError> {
        match self.next() {
            Some(Tok::Name(n)) => Ok(n.clone()),
            other => Err(ParseError::syntax(format!("Expected {ctx}, got {other:?}"))),
        }
    }

    fn expect(&mut self, want: &Tok) -> Result<(), ParseError> {
        match self.next() {
            Some(t) if t == want => Ok(()),
            other => Err(ParseError::syntax(format!("Expected {want:?}, got {other:?}"))),
        }
    }

    fn parse_doc(&mut self) -> Result<Document, ParseError> {
        let mut operations = Vec::new();
        let mut fragments = HashMap::new();
        if self.peek().is_none() {
            return Err(ParseError::syntax("Empty GraphQL document"));
        }
        while let Some(tok) = self.peek() {
            match tok {
                Tok::LBrace => {
                    let selection_set = self.parse_selection_set()?;
                    operations.push(Operation {
                        kind: OperationKind::Query,
                        name: None,
                        variables: Vec::new(),
                        selection_set,
                    });
                }
                Tok::Name(kw) if kw == "query" || kw == "mutation" => {
                    let kind = if kw == "query" {
                        OperationKind::Query
                    } else {
                        OperationKind::Mutation
                    };
                    self.next();
                    let name = match self.peek() {
                        Some(Tok::Name(n)) => {
                            let s = n.clone();
                            self.next();
                            Some(s)
                        }
                        _ => None,
                    };
                    let variables = if matches!(self.peek(), Some(Tok::LParen)) {
                        self.parse_variable_defs()?
                    } else {
                        Vec::new()
                    };
                    // Skip/parse operation-level directives (fail closed on unknown directives)
                    let dirs = self.parse_directives()?;
                    if !dirs.is_empty() {
                        return Err(ParseError::syntax("Operation-level directives are not supported"));
                    }
                    let selection_set = self.parse_selection_set()?;
                    operations.push(Operation {
                        kind,
                        name,
                        variables,
                        selection_set,
                    });
                }
                Tok::Name(kw) if kw == "subscription" => {
                    return Err(ParseError::unsupported(
                        "GraphQL subscriptions are not implemented in HeliosDB-Nano (use /realtime/v1/websocket)",
                    ));
                }
                Tok::Name(kw) if kw == "fragment" => {
                    self.next();
                    let name = self.take_name("fragment name")?;
                    let on_kw = self.take_name("'on' keyword")?;
                    if on_kw != "on" {
                        return Err(ParseError::syntax("Expected 'on' in fragment definition"));
                    }
                    let type_condition = self.take_name("fragment type condition")?;
                    let _ = self.parse_directives()?;
                    let selection_set = self.parse_selection_set()?;
                    fragments.insert(name, FragmentDef { type_condition, selection_set });
                }
                other => {
                    return Err(ParseError::syntax(format!("Unexpected token at top level: {other:?}")));
                }
            }
        }
        Ok(Document { operations, fragments })
    }

    fn parse_variable_defs(&mut self) -> Result<Vec<VariableDef>, ParseError> {
        self.expect(&Tok::LParen)?;
        let mut defs = Vec::new();
        while !matches!(self.peek(), Some(Tok::RParen)) {
            self.expect(&Tok::Dollar)?;
            let name = self.take_name("variable name")?;
            self.expect(&Tok::Colon)?;
            self.skip_type_ref()?;
            let default_value = if matches!(self.peek(), Some(Tok::Equals)) {
                self.next();
                self.in_default = true;
                let value = self.parse_value();
                self.in_default = false;
                Some(value?)
            } else {
                None
            };
            defs.push(VariableDef { name, default_value });
        }
        self.expect(&Tok::RParen)?;
        Ok(defs)
    }

    fn skip_type_ref(&mut self) -> Result<(), ParseError> {
        match self.next() {
            Some(Tok::Name(_)) => {}
            Some(Tok::LBracket) => {
                self.nested(Self::skip_type_ref)?;
                self.expect(&Tok::RBracket)?;
            }
            other => return Err(ParseError::syntax(format!("Expected type reference, got {other:?}"))),
        }
        if matches!(self.peek(), Some(Tok::Bang)) {
            self.next();
        }
        Ok(())
    }

    fn parse_selection_set(&mut self) -> Result<Vec<Selection>, ParseError> {
        self.nested(Self::parse_selections)
    }

    fn parse_selections(&mut self) -> Result<Vec<Selection>, ParseError> {
        self.expect(&Tok::LBrace)?;
        let mut selections = Vec::new();
        while !matches!(self.peek(), Some(Tok::RBrace)) {
            if self.peek().is_none() {
                return Err(ParseError::syntax("Unterminated selection set"));
            }
            if matches!(self.peek(), Some(Tok::Spread)) {
                self.next();
                if matches!(self.peek(), Some(Tok::Name(n)) if n == "on") {
                    self.next();
                    let ty = self.take_name("inline fragment type")?;
                    let directives = self.parse_directives()?;
                    let selection_set = self.parse_selection_set()?;
                    selections.push(Selection::InlineFragment {
                        type_condition: Some(ty),
                        directives,
                        selection_set,
                    });
                } else if matches!(self.peek(), Some(Tok::At) | Some(Tok::LBrace)) {
                    let directives = self.parse_directives()?;
                    let selection_set = self.parse_selection_set()?;
                    selections.push(Selection::InlineFragment {
                        type_condition: None,
                        directives,
                        selection_set,
                    });
                } else {
                    let name = self.take_name("fragment spread name")?;
                    let directives = self.parse_directives()?;
                    selections.push(Selection::FragmentSpread { name, directives });
                }
            } else {
                let first_name = self.take_name("field name")?;
                let (alias, name) = if matches!(self.peek(), Some(Tok::Colon)) {
                    self.next();
                    let real = self.take_name("aliased field name")?;
                    (Some(first_name), real)
                } else {
                    (None, first_name)
                };
                let arguments = if matches!(self.peek(), Some(Tok::LParen)) {
                    self.parse_arguments()?
                } else {
                    Vec::new()
                };
                let directives = self.parse_directives()?;
                let selection_set = if matches!(self.peek(), Some(Tok::LBrace)) {
                    self.parse_selection_set()?
                } else {
                    Vec::new()
                };
                selections.push(Selection::Field(Field {
                    alias,
                    name,
                    arguments,
                    directives,
                    selection_set,
                }));
            }
        }
        self.expect(&Tok::RBrace)?;
        Ok(selections)
    }

    fn parse_arguments(&mut self) -> Result<Vec<(String, InputValue)>, ParseError> {
        self.expect(&Tok::LParen)?;
        let mut args = Vec::new();
        while !matches!(self.peek(), Some(Tok::RParen)) {
            let name = self.take_name("argument name")?;
            self.expect(&Tok::Colon)?;
            let val = self.parse_value()?;
            args.push((name, val));
        }
        self.expect(&Tok::RParen)?;
        Ok(args)
    }

    fn parse_directives(&mut self) -> Result<Vec<Directive>, ParseError> {
        let mut dirs = Vec::new();
        while matches!(self.peek(), Some(Tok::At)) {
            self.next();
            let name = self.take_name("directive name")?;
            if name != "include" && name != "skip" {
                return Err(ParseError::syntax(format!("Unknown directive '@{name}'")));
            }
            let arguments = if matches!(self.peek(), Some(Tok::LParen)) {
                self.parse_arguments()?
            } else {
                Vec::new()
            };
            dirs.push(Directive { name, arguments });
        }
        Ok(dirs)
    }

    fn parse_value(&mut self) -> Result<InputValue, ParseError> {
        self.nested(Self::parse_one_value)
    }

    fn parse_one_value(&mut self) -> Result<InputValue, ParseError> {
        match self.next() {
            Some(Tok::Dollar) if self.in_default => Err(ParseError::syntax(
                "The default value of a variable cannot contain a variable",
            )),
            Some(Tok::Dollar) => Ok(InputValue::Variable(self.take_name("variable name")?)),
            Some(Tok::Int(n)) => Ok(InputValue::Int(*n)),
            Some(Tok::Float(f)) => Ok(InputValue::Float(*f)),
            Some(Tok::Str(s)) => Ok(InputValue::String(s.clone())),
            Some(Tok::Name(n)) if n == "true" => Ok(InputValue::Boolean(true)),
            Some(Tok::Name(n)) if n == "false" => Ok(InputValue::Boolean(false)),
            Some(Tok::Name(n)) if n == "null" => Ok(InputValue::Null),
            Some(Tok::Name(n)) => Ok(InputValue::Enum(n.clone())),
            Some(Tok::LBracket) => {
                let mut items = Vec::new();
                while !matches!(self.peek(), Some(Tok::RBracket)) {
                    items.push(self.parse_value()?);
                }
                self.expect(&Tok::RBracket)?;
                Ok(InputValue::List(items))
            }
            Some(Tok::LBrace) => {
                let mut fields = Vec::new();
                while !matches!(self.peek(), Some(Tok::RBrace)) {
                    let k = self.take_name("input object field")?;
                    self.expect(&Tok::Colon)?;
                    let v = self.parse_value()?;
                    fields.push((k, v));
                }
                self.expect(&Tok::RBrace)?;
                Ok(InputValue::Object(fields))
            }
            other => Err(ParseError::syntax(format!("Expected input value, got {other:?}"))),
        }
    }
}

/// Parse a GraphQL document string.
pub fn parse_document(source: &str) -> Result<Document, ParseError> {
    let toks = tokenize(source)?;
    let mut parser = Parser {
        toks: &toks,
        pos: 0,
        depth: 0,
        in_default: false,
    };
    let document = parser.parse_doc()?;
    check_fragments(&document)?;
    Ok(document)
}

/// Refuse a fragment that contains itself, and a document that is too deep once
/// its fragments are filled in.
fn check_fragments(document: &Document) -> Result<(), ParseError> {
    let mut nesting = Nesting {
        fragments: &document.fragments,
        levels: HashMap::new(),
    };
    for name in document.fragments.keys() {
        nesting.levels_of_fragment(name, 0)?;
    }
    for operation in &document.operations {
        nesting.levels_of(&operation.selection_set, 0)?;
    }
    Ok(())
}

struct Nesting<'a> {
    fragments: &'a HashMap<String, FragmentDef>,
    /// The levels of every fragment that was read, `None` while it is being read.
    levels: HashMap<&'a str, Option<usize>>,
}

impl<'a> Nesting<'a> {
    /// The levels of `selections`, which are inside `above` others.
    fn levels_of(&mut self, selections: &'a [Selection], above: usize) -> Result<usize, ParseError> {
        if above >= MAX_DEPTH {
            return Err(ParseError::too_deep());
        }
        let mut below = 0usize;
        for selection in selections {
            let levels = match selection {
                Selection::Field(field) if field.selection_set.is_empty() => 0,
                Selection::Field(field) => self.levels_of(&field.selection_set, above + 1)?,
                Selection::InlineFragment { selection_set, .. } => self.levels_of(selection_set, above + 1)?,
                Selection::FragmentSpread { name, .. } => self.levels_of_fragment(name, above + 1)?,
            };
            below = below.max(levels);
        }
        if above + below >= MAX_DEPTH {
            return Err(ParseError::too_deep());
        }
        Ok(below + 1)
    }

    fn levels_of_fragment(&mut self, name: &'a str, above: usize) -> Result<usize, ParseError> {
        match self.levels.get(name) {
            Some(Some(levels)) => return Ok(*levels),
            Some(None) => {
                return Err(ParseError::syntax(format!(
                    "Cannot spread fragment '{name}' within itself"
                )))
            }
            None => {}
        }
        let fragments = self.fragments;
        let Some(fragment) = fragments.get(name) else {
            return Ok(0);
        };
        self.levels.insert(name, None);
        let levels = self.levels_of(&fragment.selection_set, above)?;
        self.levels.insert(name, Some(levels));
        Ok(levels)
    }
}

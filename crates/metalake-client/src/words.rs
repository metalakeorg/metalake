//! The words of a statement MetaLake reads before DataFusion does: a pipeline's verbs, a ref's (I5). A cursor over the
//! tokens of one statement, past whitespace and comments, which each grammar reads its own way.

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Whitespace};
use metalake_errors::InvalidClauseSyntax;

use crate::{Error, Result};

/// The tokens of a statement, past whitespace and comments.
pub(crate) struct Words {
    text: String,
    tokens: Vec<Token>,
    at: usize,
}

impl Words {
    /// The words of `text`, or none if the tokenizer cannot read it: DataFusion then says what is wrong with it.
    pub(crate) fn of(text: &str) -> Option<Self> {
        let tokens = Tokenizer::new(&GenericDialect {}, text).tokenize().ok()?;
        Some(Self {
            text: text.to_string(),
            tokens,
            at: 0,
        })
    }

    /// The statement these are the words of, as written: what a refusal of its syntax names.
    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    fn skip(&mut self) {
        while let Some(Token::Whitespace(_)) = self.tokens.get(self.at) {
            self.at += 1;
        }
    }

    /// The next token, past whitespace and comments.
    pub(crate) fn next(&mut self) -> Option<Token> {
        self.skip();
        let token = self.tokens.get(self.at).cloned();
        self.at += 1;
        token
    }

    /// The next word, if it is a bare one, in capitals, without taking it.
    pub(crate) fn peek_keyword(&mut self) -> Option<String> {
        self.skip();
        match self.tokens.get(self.at) {
            Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_uppercase()),
            _ => None,
        }
    }

    /// The next word, if it is a bare one, in capitals.
    pub(crate) fn keyword(&mut self) -> Option<String> {
        match self.next() {
            Some(Token::Word(w)) if w.quote_style.is_none() => Some(w.value.to_ascii_uppercase()),
            _ => None,
        }
    }

    /// Takes the next word if it is `keyword`, and says whether it was.
    pub(crate) fn take(&mut self, keyword: &str) -> bool {
        let found = self.peek_keyword().as_deref() == Some(keyword);
        if found {
            self.keyword();
        }
        found
    }

    /// A name: unquoted, it is lowercase as SQL folds it; quoted, as written. `what` says whose, when it is missing.
    pub(crate) fn name(&mut self, what: &str) -> Result<String> {
        match self.next() {
            Some(Token::Word(w)) if w.quote_style.is_none() => Ok(w.value.to_ascii_lowercase()),
            Some(Token::Word(w)) => Ok(w.value),
            _ => Err(Error::condition(
                InvalidClauseSyntax::new(self.text()).clause(what).missing_name(),
            )),
        }
    }

    /// The next token, past whitespace and comments, without taking it.
    pub(crate) fn peek(&mut self) -> Option<Token> {
        self.skip();
        self.tokens.get(self.at).cloned()
    }

    /// Whether nothing but `;` is left.
    pub(crate) fn at_end(&mut self) -> bool {
        self.skip();
        self.tokens[self.at.min(self.tokens.len())..]
            .iter()
            .all(|t| matches!(t, Token::SemiColon | Token::Whitespace(_)))
    }

    /// A whole number, after the clause `what`.
    pub(crate) fn number(&mut self, what: &str) -> Result<i64> {
        match self.next() {
            Some(Token::Number(n, _)) => n.parse().map_err(|_| {
                Error::condition(
                    InvalidClauseSyntax::new(self.text())
                        .clause(what)
                        .value(n)
                        .expected_integer(),
                )
            }),
            other => Err(Error::condition(
                InvalidClauseSyntax::new(self.text())
                    .clause(what)
                    .value((format!("{other:?}")).to_string())
                    .expected_integer(),
            )),
        }
    }

    /// A string, `'…'`, after the clause `what`.
    pub(crate) fn string(&mut self, what: &str) -> Result<String> {
        match self.next() {
            Some(Token::SingleQuotedString(s)) => Ok(s),
            _ => Err(Error::condition(
                InvalidClauseSyntax::new(self.text()).clause(what).expected_string(),
            )),
        }
    }

    /// A name of names joined by `.`, `namespace.table`, each folded or kept as [`Words::name`] does.
    pub(crate) fn dotted(&mut self, what: &str) -> Result<String> {
        let mut parts = vec![self.name(what)?];
        while self.peek() == Some(Token::Period) {
            self.next();
            parts.push(self.name(what)?);
        }
        Ok(parts.join("."))
    }

    /// What follows, as written, with no `;` at its end.
    pub(crate) fn rest(&mut self) -> String {
        let text: String = self.tokens[self.at.min(self.tokens.len())..]
            .iter()
            .map(ToString::to_string)
            .collect();
        text.trim().trim_end_matches(';').trim().to_string()
    }

    /// Nothing but a `;` and whitespace is left.
    pub(crate) fn end(&mut self) -> Result<()> {
        loop {
            match self.next() {
                None => return Ok(()),
                Some(Token::SemiColon) => continue,
                Some(Token::Whitespace(Whitespace::Newline)) => continue,
                Some(other) => {
                    return Err(Error::condition(
                        InvalidClauseSyntax::new(self.text())
                            .value(other.to_string())
                            .trailing_text(),
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_past_whitespace_and_comments() {
        let mut words = Words::of("  create -- a comment\n Branch \"My Ref\" from dev; ").unwrap();
        assert_eq!(words.keyword().as_deref(), Some("CREATE"));
        assert!(words.take("BRANCH"));
        assert!(!words.take("TAG"));
        assert_eq!(words.name("a ref").unwrap(), "My Ref", "quoted, as written");
        assert_eq!(words.peek_keyword().as_deref(), Some("FROM"));
        assert!(words.take("FROM"));
        assert_eq!(words.name("a ref").unwrap(), "dev", "bare, folded");
        assert!(words.end().is_ok());
    }

    #[test]
    fn a_missing_name_says_whose() {
        let mut words = Words::of("drop branch").unwrap();
        words.keyword();
        words.keyword();
        let missing = words.name("a branch").unwrap_err();
        let r = missing.report.as_ref().expect("a condition");
        assert_eq!(r.condition().name(), "INVALID_CLAUSE_SYNTAX.MISSING_NAME");
        assert_eq!(r.param("clause").as_deref(), Some("a branch"));
    }

    #[test]
    fn what_is_left_is_refused_at_the_end() {
        let mut words = Words::of("show branches now").unwrap();
        words.keyword();
        words.keyword();
        assert!(words.end().is_err());
    }
}

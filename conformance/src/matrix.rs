//! Results, as a table of sites by checks.

use crate::site::Site;
use std::fmt::Write;

/// The result of one check on one site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// It passed; the text says what was seen, if anything.
    Pass(String),
    /// It failed, for this reason.
    Fail(String),
    /// It does not apply to this site, for this reason.
    NotApplicable(String),
    /// The site could not be reached from here, such as when a venue refuses
    /// the runner's country. Not a failure of venuewire.
    Blocked(String),
}

impl Outcome {
    /// Whether this is a failure.
    pub fn is_failure(&self) -> bool {
        matches!(self, Outcome::Fail(_))
    }

    fn cell(&self) -> &'static str {
        match self {
            Outcome::Pass(_) => "✅",
            Outcome::Fail(_) => "❌",
            Outcome::NotApplicable(_) => "n/a",
            Outcome::Blocked(_) => "blocked",
        }
    }

    fn note(&self) -> &str {
        match self {
            Outcome::Pass(text)
            | Outcome::Fail(text)
            | Outcome::NotApplicable(text)
            | Outcome::Blocked(text) => text,
        }
    }
}

/// Sites by checks.
#[derive(Debug, Clone)]
pub struct Matrix {
    /// The checks, in column order.
    pub columns: Vec<&'static str>,
    /// Each site's outcomes, in column order.
    pub rows: Vec<(Site, Vec<Outcome>)>,
}

impl Matrix {
    /// How many checks failed.
    pub fn failures(&self) -> usize {
        self.rows.iter().flat_map(|(_, row)| row).filter(|o| o.is_failure()).count()
    }

    /// How many checks could not reach their site.
    pub fn blocked(&self) -> usize {
        self.rows
            .iter()
            .flat_map(|(_, row)| row)
            .filter(|o| matches!(o, Outcome::Blocked(_)))
            .count()
    }

    /// The table in Markdown, followed by a numbered note for each cell that
    /// has one. With `pass_notes` false, notes of passed checks are left out.
    pub fn to_markdown(&self, pass_notes: bool) -> String {
        let mut table = String::new();
        let mut notes = Vec::new();
        let _ = writeln!(table, "| Site | {} |", self.columns.join(" | "));
        let _ = writeln!(table, "|---|{}", "---|".repeat(self.columns.len()));
        for (site, outcomes) in &self.rows {
            let mut cells = Vec::new();
            for (column, outcome) in self.columns.iter().zip(outcomes) {
                let note = outcome.note();
                let wanted =
                    !note.is_empty() && (pass_notes || !matches!(outcome, Outcome::Pass(_)));
                if wanted {
                    notes.push(format!("{}, {column}: {note}", site.name()));
                    cells.push(format!("{} [{}]", outcome.cell(), notes.len()));
                } else {
                    cells.push(outcome.cell().to_string());
                }
            }
            let _ = writeln!(table, "| {} | {} |", site.name(), cells.join(" | "));
        }
        if !notes.is_empty() {
            table.push('\n');
            for (n, note) in notes.iter().enumerate() {
                let _ = writeln!(table, "{}. {note}", n + 1);
            }
        }
        table
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notes_are_numbered_in_reading_order() {
        let matrix = Matrix {
            columns: vec!["A", "B"],
            rows: vec![
                (
                    Site::Binance,
                    vec![Outcome::Pass(String::new()), Outcome::NotApplicable("x".into())],
                ),
                (Site::Okx, vec![Outcome::Fail("y".into()), Outcome::Pass("12 updates".into())]),
            ],
        };
        assert_eq!(
            matrix.to_markdown(false),
            "| Site | A | B |\n|---|---|---|\n| Binance | ✅ | n/a [1] |\n| OKX | ❌ [2] | ✅ |\n\n1. Binance, B: x\n2. OKX, A: y\n"
        );
        assert!(matrix.to_markdown(true).ends_with("3. OKX, B: 12 updates\n"));
        assert_eq!((matrix.failures(), matrix.blocked()), (1, 0));
    }
}

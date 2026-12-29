//! Tables (ruling M7-Q21).

use std::iter::repeat_n;

use unsu_api::escape;

/// The widest cell that the other rows line up with. A server takes a name of 1 MiB (`http-api.md` §4),
/// which would make every row of a table as long.
const WIDEST: usize = 256;

/// `rows` in columns, each as wide as its widest cell up to [`WIDEST`] and two blanks more; a row ends
/// behind its last cell. Control characters stand as escapes, as names and tags come from the network and a terminal
/// obeys them.
#[must_use]
pub fn columns(rows: &[Vec<String>]) -> String {
    spaced(rows, 2)
}

/// [`columns`] with `gap` blanks between them.
pub(crate) fn spaced(rows: &[Vec<String>], gap: usize) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(|cell| escape(cell)).collect())
        .collect();
    let mut widths = Vec::new();
    for row in &rows {
        widths.resize(widths.len().max(row.len()), 0);
        for (width, cell) in widths.iter_mut().zip(row) {
            let wide = cell.chars().count();
            if wide <= WIDEST {
                *width = wide.max(*width);
            }
        }
    }
    let mut text = String::new();
    for row in &rows {
        if let Some((last, cells)) = row.split_last() {
            for (width, cell) in widths.iter().zip(cells) {
                text.push_str(cell);
                // Not with `{cell:width$}`: it panics above 65 535.
                let blanks = width
                    .saturating_sub(cell.chars().count())
                    .saturating_add(gap);
                text.extend(repeat_n(' ', blanks));
            }
            text.push_str(last);
        }
        text.push('\n');
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(text: &str) -> Vec<Vec<String>> {
        let cells = |l: &str| {
            let mut cells: Vec<_> = l.split_whitespace().map(str::to_owned).collect();
            // The last cell of `consul      ` is empty.
            cells.extend(l.ends_with(' ').then(String::new));
            cells
        };
        text.lines().map(cells).collect()
    }

    // req: CLI-003 (ruling M7-Q21)
    #[test]
    fn columns_line_up() {
        let golden = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/golden");
        for name in ["members", "catalog-services-after-register"] {
            let text = std::fs::read_to_string(format!("{golden}/{name}.stdout")).expect(name);
            let mut rows = rows(&text);
            if name == "catalog-services-after-register" {
                // This table has six blanks between its columns (`f11-tables.txt` too).
                for name in rows.iter_mut().filter_map(|row| row.first_mut()) {
                    name.push_str("    ");
                }
            }
            assert_eq!(columns(&rows), text, "{name}");
        }
        let row = |cells: &[&str]| cells.iter().map(|c| (*c).to_owned()).collect::<Vec<_>>();
        let odd = [
            row(&["\u{1b}[2J", "ä", ""]),
            row(&["a", "bcd", "e"]),
            row(&["one"]),
        ];
        assert_eq!(columns(&odd), "\\x1b[2J  ä    \na        bcd  e\none\n");
        assert_eq!(columns(&[]), "");
        // `http-api.md` §4: a server takes a node name of 1 MiB. It must not pad the other rows.
        let long = "x".repeat(70_000);
        let text = columns(&[row(&[&long, "a"]), row(&["b", "c"])]);
        assert_eq!(text, format!("{long}  a\nb  c\n"));
        let wide = "x".repeat(256);
        let text = columns(&[row(&[&wide, "a"]), row(&["b", "c"])]);
        assert_eq!(text, format!("{wide}  a\nb{}  c\n", " ".repeat(255)));
    }
}

//! Header/body/footer inline keyboard builder matching Python's `ButtonMaker`.

use grammers_client::message::{Button, ReplyMarkup};

/// Organizes inline buttons into header, body, and footer sections.
#[derive(Default)]
pub struct ButtonMaker {
    header: Vec<Button>,
    body: Vec<Button>,
    footer: Vec<Button>,
}

/// Target section inside [`ButtonMaker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ButtonPosition {
    Header,
    Body,
    Footer,
}

impl ButtonMaker {
    /// Create an empty keyboard builder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a URL button to the chosen section.
    pub fn url_button(
        &mut self,
        label: impl Into<String>,
        url: impl Into<String>,
        position: ButtonPosition,
    ) -> &mut Self {
        self.push(Button::url(label, url), position)
    }

    /// Add a callback-data button to the chosen section.
    pub fn data_button(
        &mut self,
        label: impl Into<String>,
        data: impl AsRef<str>,
        position: ButtonPosition,
    ) -> &mut Self {
        self.push(
            Button::data(label, data.as_ref().as_bytes().to_vec()),
            position,
        )
    }

    fn push(&mut self, button: Button, position: ButtonPosition) -> &mut Self {
        match position {
            ButtonPosition::Header => self.header.push(button),
            ButtonPosition::Body => self.body.push(button),
            ButtonPosition::Footer => self.footer.push(button),
        }
        self
    }

    /// Build the final `grammers` [`ReplyMarkup`] using column limits matching Python MLTB.
    #[must_use]
    pub fn build_menu(self, b_cols: usize, h_cols: usize, f_cols: usize) -> ReplyMarkup {
        let rows = build_rows(self.header, self.body, self.footer, b_cols, h_cols, f_cols);
        ReplyMarkup::from_buttons(&rows)
    }

    /// Return the row matrix directly (useful for unit tests and inspection).
    #[must_use]
    pub fn into_rows(self, b_cols: usize, h_cols: usize, f_cols: usize) -> Vec<Vec<Button>> {
        build_rows(self.header, self.body, self.footer, b_cols, h_cols, f_cols)
    }
}

fn chunk_vec<T>(mut items: Vec<T>, cols: usize) -> Vec<Vec<T>> {
    if items.is_empty() {
        return Vec::new();
    }
    let width = cols.max(1);
    let mut rows = Vec::with_capacity(items.len().div_ceil(width));
    while !items.is_empty() {
        let take = width.min(items.len());
        let row: Vec<T> = items.drain(..take).collect();
        rows.push(row);
    }
    rows
}

fn build_rows<T>(
    header: Vec<T>,
    body: Vec<T>,
    footer: Vec<T>,
    b_cols: usize,
    h_cols: usize,
    f_cols: usize,
) -> Vec<Vec<T>> {
    let mut rows = chunk_vec(header, h_cols);
    rows.extend(chunk_vec(body, b_cols));
    rows.extend(chunk_vec(footer, f_cols));
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_rows_orders_header_body_footer_and_chunks_by_cols() {
        let rows = build_rows(
            vec!["h1", "h2"],
            vec!["b1", "b2", "b3"],
            vec!["f1", "f2"],
            2,
            8,
            2,
        );
        assert_eq!(
            rows,
            vec![
                vec!["h1", "h2"],
                vec!["b1", "b2"],
                vec!["b3"],
                vec!["f1", "f2"]
            ]
        );
    }

    #[test]
    fn chunk_vec_clamps_zero_cols_to_one() {
        let rows = chunk_vec(vec![1, 2, 3], 0);
        assert_eq!(rows, vec![vec![1], vec![2], vec![3]]);
    }
}

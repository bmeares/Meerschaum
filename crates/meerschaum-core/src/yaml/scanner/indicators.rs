//! Stream and document boundaries, flow collections and entry indicators.

use super::{NUL_WS_BREAK, ScanResult, Scanner, TokenKind, is_in};

impl Scanner {
    pub(super) fn fetch_stream_end(&mut self) -> ScanResult<()> {
        self.unwind_indent(-1);
        self.remove_possible_simple_key()?;
        self.allow_simple_key = false;
        self.possible_simple_keys.clear();
        let mark = self.get_mark();
        self.push(TokenKind::StreamEnd, mark, mark);
        self.done = true;
        Ok(())
    }

    pub(super) fn fetch_document_indicator(&mut self, kind: TokenKind) -> ScanResult<()> {
        self.unwind_indent(-1);
        self.remove_possible_simple_key()?;
        self.allow_simple_key = false;
        let start = self.get_mark();
        self.forward_n(3);
        let end = self.get_mark();
        self.push(kind, start, end);
        Ok(())
    }

    pub(super) fn fetch_flow_collection_start(&mut self, kind: TokenKind) -> ScanResult<()> {
        self.save_possible_simple_key()?;
        self.flow_level += 1;
        self.allow_simple_key = true;
        let start = self.get_mark();
        self.forward();
        let end = self.get_mark();
        self.push(kind, start, end);
        Ok(())
    }

    pub(super) fn fetch_flow_collection_end(&mut self, kind: TokenKind) -> ScanResult<()> {
        self.remove_possible_simple_key()?;
        self.flow_level = self.flow_level.saturating_sub(1);
        self.allow_simple_key = false;
        let start = self.get_mark();
        self.forward();
        let end = self.get_mark();
        self.push(kind, start, end);
        Ok(())
    }

    pub(super) fn fetch_flow_entry(&mut self) -> ScanResult<()> {
        self.allow_simple_key = true;
        self.remove_possible_simple_key()?;
        let start = self.get_mark();
        self.forward();
        let end = self.get_mark();
        self.push(TokenKind::FlowEntry, start, end);
        Ok(())
    }

    pub(super) fn check_document_start(&self) -> bool {
        self.column == 0 && self.prefix(3) == "---" && is_in(self.peek_at(3), NUL_WS_BREAK)
    }

    pub(super) fn check_document_end(&self) -> bool {
        self.column == 0 && self.prefix(3) == "..." && is_in(self.peek_at(3), NUL_WS_BREAK)
    }
}

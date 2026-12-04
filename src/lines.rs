//! Cutting what comes in into lines, the same for both ends.

use crate::MAX_LINE;

/// A line was longer than [`MAX_LINE`]: whoever sent it is let go.
#[derive(Debug)]
pub struct TooLong;

impl From<TooLong> for std::io::Error {
    fn from(_: TooLong) -> Self {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "a line is too long")
    }
}

/// What has come in and is not yet a whole line.
#[derive(Default)]
pub struct Lines {
    buffer: Vec<u8>,
    /// How far the buffer is known to have no newline, so that a long
    /// line coming in a little at a time is not looked through again.
    searched: usize,
}

impl Lines {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    /// The next whole line, without its newline.
    pub fn next(&mut self) -> Result<Option<String>, TooLong> {
        let Some(at) = self.buffer[self.searched..]
            .iter()
            .position(|&byte| byte == b'\n')
        else {
            self.searched = self.buffer.len();
            return if self.buffer.len() > MAX_LINE {
                Err(TooLong)
            } else {
                Ok(None)
            };
        };
        let end = self.searched + at;
        self.searched = 0;
        if end > MAX_LINE {
            return Err(TooLong);
        }
        let line = String::from_utf8_lossy(&self.buffer[..end]).into_owned();
        self.buffer.drain(..=end);
        Ok(Some(line))
    }

    /// What is left once nothing more comes: a last line without its
    /// newline, if there is one.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub fn rest(&mut self) -> Option<String> {
        self.searched = 0;
        if self.buffer.is_empty() {
            return None;
        }
        let line = String::from_utf8_lossy(&self.buffer).into_owned();
        self.buffer.clear();
        Some(line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_come_out_whole_however_they_come_in() {
        let mut lines = Lines::default();
        lines.push(b"{\"do\":");
        assert!(lines.next().unwrap().is_none());
        lines.push(b"\"a\"}\n{\"do\":\"b\"}\n{\"do\"");
        assert_eq!(lines.next().unwrap().as_deref(), Some(r#"{"do":"a"}"#));
        assert_eq!(lines.next().unwrap().as_deref(), Some(r#"{"do":"b"}"#));
        assert!(lines.next().unwrap().is_none());
        assert_eq!(lines.rest().as_deref(), Some(r#"{"do""#));
        assert!(lines.rest().is_none());
    }

    #[test]
    fn a_line_too_long_is_refused_before_it_ends() {
        let mut lines = Lines::default();
        let chunk = vec![b'x'; 64 * 1024];
        let mut refused = false;
        for _ in 0..=MAX_LINE / chunk.len() {
            lines.push(&chunk);
            if lines.next().is_err() {
                refused = true;
                break;
            }
        }
        assert!(refused);
    }
}

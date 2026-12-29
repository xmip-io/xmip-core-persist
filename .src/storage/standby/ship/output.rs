//! Stream large replica values and coalesce small writes in their original order.
use super::super::{Shipped, error::StandbyError, followers::Handed, shipped};
use crate::{BorrowedChange, Entry, storage::wire};
use std::io::{self, Write};

/// Ask for one byte per key. A page is held only until the response and
/// its requested values have been sent. Large values use the snapshot stream.
pub(super) fn compare(
    connection: &mut (impl io::Read + Write),
    database: u8,
    entries: impl Iterator<Item = Entry>,
    handed: &Handed,
) -> Result<(), StandbyError> {
    let page: Vec<_> = entries.collect();
    if page.is_empty() {
        return Ok(());
    }
    let inventory = page
        .iter()
        .map(|(key, value)| (key.clone(), codec::digest::sha256(value).to_vec()))
        .collect();
    let size = super::send(connection, &Shipped::Inventory(database, inventory))?;
    handed.paged(0, size);
    let mut needed = vec![0; page.len()];
    connection
        .read_exact(&mut needed)
        .map_err(StandbyError::Io)?;
    if needed.iter().any(|&byte| byte > 1) {
        return Err(StandbyError::CutShort);
    }
    let missing = page
        .into_iter()
        .zip(needed)
        .filter_map(|(entry, request)| (request == 1).then_some(entry));
    snapshot(connection, database, missing, handed)
}

/// Send large snapshot fields directly. Flush earlier small entries
/// first and account for each frame only after it has been sent.
pub(super) fn snapshot(
    connection: &mut impl Write,
    database: u8,
    entries: impl Iterator<Item = Entry>,
    handed: &Handed,
) -> Result<(), StandbyError> {
    let mut small = Vec::new();
    let mut scratch = Vec::new();
    let mut size = 0;
    for entry in entries {
        let bytes = entry.0.len().saturating_add(entry.1.len());
        if bytes >= wire::WINDOW || size + bytes > super::TURN {
            flush_entries(connection, database, std::mem::take(&mut small), handed)?;
            size = 0;
        }
        if bytes >= wire::WINDOW {
            let fields = shipped::entry(&mut scratch, database, &entry);
            let written =
                wire::send_parts(connection, &fields, net::MAX_BODY).map_err(StandbyError::Went)?;
            connection.flush().map_err(StandbyError::Went)?;
            handed.paged(1, written);
        } else {
            size += bytes;
            small.push(entry);
        }
    }
    flush_entries(connection, database, small, handed)
}

fn flush_entries(
    connection: &mut impl Write,
    database: u8,
    entries: Vec<Entry>,
    handed: &Handed,
) -> Result<(), StandbyError> {
    if !entries.is_empty() {
        let count = entries.len();
        let size = super::send(connection, &Shipped::Entries(database, entries))?;
        handed.paged(count, size);
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Output {
    scratch: Vec<u8>,
    pending: Vec<u8>,
    frames: u64,
    bytes: u64,
}

impl Output {
    pub(super) fn send<'a>(
        &mut self,
        connection: &mut impl Write,
        database: u8,
        number: u64,
        page: Option<(u64, u64)>,
        changes: impl ExactSizeIterator<Item = BorrowedChange<'a>> + Clone,
    ) -> io::Result<()> {
        let size = if changes.len() == 1
            && let Some(change) = changes.clone().next()
            && large(change)
        {
            self.drain(connection)?;
            let fields = shipped::single(&mut self.scratch, database, number, page, change);
            wire::send_parts(connection, &fields, net::MAX_BODY)?
        } else {
            self.scratch.clear();
            shipped::write_copy(&mut self.scratch, database, number, page, changes);
            wire::appended(connection, &mut self.pending, &self.scratch)?
        };
        self.frames += 1;
        self.bytes = self.bytes.saturating_add(size as u64);
        Ok(())
    }

    fn drain(&mut self, connection: &mut impl Write) -> io::Result<()> {
        connection.write_all(&self.pending)?;
        self.pending.clear();
        Ok(())
    }

    pub(super) fn forward(
        &mut self,
        connection: &mut impl Write,
        reader: &mut impl io::Read,
        frames: u64,
        bytes: u64,
    ) -> io::Result<()> {
        self.drain(connection)?;
        io::copy(reader, connection)?;
        self.frames += frames;
        self.bytes = self.bytes.saturating_add(bytes);
        Ok(())
    }

    pub(super) fn complete(mut self, connection: &mut impl Write) -> io::Result<(u64, u64)> {
        self.drain(connection)?;
        connection.flush()?;
        Ok((self.frames, self.bytes))
    }

    pub(super) fn finish(self, connection: &mut impl Write, handed: &Handed) -> io::Result<bool> {
        if self.frames == 0 {
            return Ok(false);
        }
        let (frames, bytes) = self.complete(connection)?;
        handed.wrote(frames, bytes);
        Ok(true)
    }
}

fn large((key, value): BorrowedChange<'_>) -> bool {
    key.len().saturating_add(value.map_or(0, <[u8]>::len)) >= wire::WINDOW
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::standby::{Bootstrap, Shipped, followers::Followers};
    use codec::form::Form;

    #[derive(Default)]
    struct Connection {
        bytes: Vec<u8>,
        fail_flush: bool,
        largest: usize,
    }

    impl Write for Connection {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.largest = self.largest.max(data.len());
            let n = data.len().min(4093);
            self.bytes.extend_from_slice(&data[..n]);
            Ok(n)
        }

        fn flush(&mut self) -> io::Result<()> {
            if self.fail_flush {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            Ok(())
        }
    }

    #[test]
    fn snapshot_entries_keep_their_order_across_a_large_value() {
        let followers = Followers::default();
        let handed = followers.began((None, "peer"), ([1; 3], None, Bootstrap::Ready));
        let mut connection = Connection::default();
        let entries = vec![
            (vec![1], vec![2]),
            (vec![3; 130], vec![4; wire::WINDOW * 2 + 1]),
            (vec![5], vec![]),
        ];
        snapshot(&mut connection, 1, entries.iter().cloned(), &handed).expect("sent");
        assert!(connection.largest <= wire::WINDOW);
        let mut input = connection.bytes.as_slice();
        for entry in entries {
            let received = shipped::receive(&mut input).expect("received");
            assert_eq!(received, Some(Shipped::Entries(1, vec![entry])));
        }
        assert_eq!(input, b"");
    }

    #[test]
    fn large_fields_are_borrowed_and_small_neighbors_arrive_in_order() {
        let followers = Followers::default();
        let handed = followers.began((None, "peer"), ([1; 3], None, Bootstrap::Ready));
        let mut connection = Connection::default();
        let mut output = Output::default();
        let small = vec![(vec![0], None)];
        let large = vec![(vec![2; 130], Some(vec![3; wire::WINDOW * 2 + 1]))];
        output
            .send(&mut connection, 0, 1, None, shipped::fields(&small))
            .expect("before");
        output
            .send(&mut connection, 0, 2, Some((0, 2)), shipped::fields(&large))
            .expect("value");
        assert!(output.scratch.capacity() < 256);
        assert!(output.pending.capacity() < 256);
        output
            .send(&mut connection, 0, 2, Some((1, 2)), shipped::fields(&small))
            .expect("after");
        assert!(output.finish(&mut connection, &handed).expect("flush"));
        assert!(connection.largest <= wire::WINDOW);
        let mut input = connection.bytes.as_slice();
        let expected = [
            Shipped::Copy(0, 1, small.clone()),
            Shipped::Part(0, 2, 0, 2, large),
            Shipped::Part(0, 2, 1, 2, small),
        ];
        let mut bytes = 0;
        for frame in expected {
            bytes += frame.bytes().len() as u64;
            assert_eq!(wire::receive(&mut input).expect("read"), Some(frame));
        }
        assert_eq!(input, b"");
        let listed = followers.following([3, 1, 1]);
        assert_eq!((listed[0].writes, listed[0].bytes), (3, bytes));
    }

    #[test]
    fn a_failed_flush_of_a_large_final_frame_reports_no_progress() {
        let followers = Followers::default();
        let handed = followers.began((None, "peer"), ([1; 3], None, Bootstrap::Ready));
        let mut connection = Connection {
            fail_flush: true,
            ..Connection::default()
        };
        let mut output = Output::default();
        let deletion = [(vec![1; wire::WINDOW], None)];
        output
            .send(&mut connection, 0, 1, None, shipped::fields(&deletion))
            .expect("delete");
        assert!(output.finish(&mut connection, &handed).is_err());
        let listed = followers.following([2, 1, 1]);
        assert_eq!((listed[0].writes, listed[0].bytes), (0, 0));
    }
}

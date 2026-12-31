//! A record written to and read from a connection, in one frame or in
//! pages of it (`super::pages`).

use std::io::{self, Read, Write};

use codec::form::Form;

use super::{WINDOW, pages, send_parts};

/// Keep the original frame for ordinary records. Large decisions use consecutive
/// pages on the same connection. No operation runs until its last page arrives.
pub(crate) fn send(connection: &mut impl Write, record: &impl Form) -> io::Result<()> {
    sent(connection, record).map(|_| ())
}

/// Count logical bytes once, independent of how many frames carried them.
pub(crate) fn sent(connection: &mut impl Write, record: &impl Form) -> io::Result<usize> {
    let bytes = record.bytes();
    pages::send(connection, &bytes, net::MAX_BODY)?;
    Ok(bytes.len())
}

/// Keep small replica writes together. Flush before a large write rather than
/// retaining the whole replication turn in a second buffer.
pub(crate) fn appended(
    connection: &mut impl Write,
    out: &mut Vec<u8>,
    bytes: &[u8],
) -> io::Result<usize> {
    if out.len().saturating_add(bytes.len()).saturating_add(4) > WINDOW && !out.is_empty() {
        connection.write_all(out)?;
        out.clear();
    }
    if bytes.len() > WINDOW {
        send_parts(connection, &[bytes], net::MAX_BODY)?;
    } else {
        net::frame::append(out, bytes).map_err(failed)?;
    }
    Ok(bytes.len())
}

/// End of input between decisions is clean. End of input between pages is an error.
pub(crate) fn receive<T: Form>(connection: &mut impl Read) -> io::Result<Option<T>> {
    pages::receive(connection, net::MAX_BODY)
}

/// A frame's failure as the connection's error, its kind kept where it
/// was the connection's.
pub(super) fn failed(error: net::NetError) -> io::Error {
    io::Error::new(error.io.unwrap_or(io::ErrorKind::Other), error.message)
}

use std::fmt;

use chrono::{DateTime, FixedOffset};
use imap_proto::types::{
    AttributeValue, BodyStructure, Envelope, MessageSection, Response, SectionPath,
};

use super::{Flag, Uid};
use crate::error::{Error, Result};
use crate::types::ResponseData;

const DATE_TIME_FORMAT: &str = "%d-%b-%Y %H:%M:%S %z";

/// Unsolicited responses with UID-only semantics.
///
/// This separate channel keeps the existing UnsolicitedResponse enum
/// source-compatible for consumers that match it exhaustively.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum UidOnlyUnsolicitedResponse {
    /// UIDs reported permanently removed by RFC 7162 VANISHED.
    Vanished {
        /// Whether the removal predates this session.
        earlier: bool,
        /// Removed UID ranges.
        uids: Vec<std::ops::RangeInclusive<Uid>>,
    },
}

/// A validated, ascending RFC 9394 PARTIAL result range.
///
/// The range uses one-based result positions, not UIDs. Requiring ascending
/// ranges gives archive callers one deterministic oldest-to-newest paging
/// order even though RFC 9394 also permits reversed ranges.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartialRange {
    start: u32,
    end: u32,
}

impl PartialRange {
    /// Creates an ascending, nonzero PARTIAL result range.
    pub fn new(start: u32, end: u32) -> Result<Self> {
        if start == 0 || end == 0 || start > end {
            return Err(Error::InvalidPartialRange { start, end });
        }
        Ok(Self { start, end })
    }

    /// Creates the first page for a nonzero per-command message limit.
    pub fn first(limit: u32) -> Result<Self> {
        Self::new(1, limit)
    }

    /// First one-based result position.
    pub fn start(self) -> u32 {
        self.start
    }

    /// Last one-based result position.
    pub fn end(self) -> u32 {
        self.end
    }

    /// Number of result positions requested.
    pub fn len(self) -> u32 {
        self.end - self.start + 1
    }

    /// Returns false because validated PARTIAL ranges are always nonempty.
    pub fn is_empty(self) -> bool {
        false
    }

    /// Returns the next same-sized ascending page, or None on overflow.
    pub fn next(self) -> Option<Self> {
        let start = self.end.checked_add(1)?;
        let end = start.checked_add(self.len().checked_sub(1)?)?;
        Some(Self { start, end })
    }
}

impl fmt::Display for PartialRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.start, self.end)
    }
}

/// An RFC 9586 UIDFETCH response.
///
/// Unlike Fetch, this type has no message sequence-number field. Its UID is
/// required and comes from the unambiguous leading UIDFETCH value.
#[derive(Debug)]
pub struct UidFetch {
    response: ResponseData,
    /// The stable UID identifying this message in the selected mailbox epoch.
    pub uid: Uid,
    /// RFC822 size, when requested.
    pub size: Option<u32>,
    /// RFC 7162 modification sequence, when requested.
    pub modseq: Option<u64>,
}

impl UidFetch {
    pub(crate) fn new(response: ResponseData) -> Result<Self> {
        let (uid, size, modseq) = {
            let Response::UidFetch(uid, attrs) = response.parsed() else {
                unreachable!()
            };
            let mut size = None;
            let mut modseq = None;
            for attr in attrs {
                match attr {
                    AttributeValue::Uid(attribute_uid) if attribute_uid != uid => {
                        return Err(Error::UidFetchMismatch {
                            leading_uid: *uid,
                            attribute_uid: *attribute_uid,
                        });
                    }
                    AttributeValue::Rfc822Size(value) => size = Some(*value),
                    AttributeValue::ModSeq(value) => modseq = Some(*value),
                    _ => {}
                }
            }
            (*uid, size, modseq)
        };
        Ok(Self {
            response,
            uid,
            size,
            modseq,
        })
    }

    fn attrs(&self) -> &[AttributeValue<'_>] {
        let Response::UidFetch(_, attrs) = self.response.parsed() else {
            unreachable!()
        };
        attrs
    }

    /// Flags currently set on the message.
    pub fn flags(&self) -> impl Iterator<Item = Flag<'_>> {
        self.attrs()
            .iter()
            .filter_map(|attr| match attr {
                AttributeValue::Flags(raw_flags) => {
                    Some(raw_flags.iter().map(|flag| Flag::from(flag.as_ref())))
                }
                _ => None,
            })
            .flatten()
    }

    /// Full raw message bytes returned by BODY[] or RFC822.
    pub fn body(&self) -> Option<&[u8]> {
        self.attrs().iter().find_map(|attr| match attr {
            AttributeValue::BodySection {
                section: None,
                data: Some(body),
                ..
            }
            | AttributeValue::Rfc822(Some(body)) => Some(body.as_ref()),
            _ => None,
        })
    }

    /// Raw header bytes returned by BODY[HEADER] or RFC822.HEADER.
    pub fn header(&self) -> Option<&[u8]> {
        self.attrs().iter().find_map(|attr| match attr {
            AttributeValue::BodySection {
                section: Some(SectionPath::Full(MessageSection::Header)),
                data: Some(header),
                ..
            }
            | AttributeValue::Rfc822Header(Some(header)) => Some(header.as_ref()),
            _ => None,
        })
    }

    /// Raw message text returned by BODY[TEXT] or RFC822.TEXT.
    pub fn text(&self) -> Option<&[u8]> {
        self.attrs().iter().find_map(|attr| match attr {
            AttributeValue::BodySection {
                section: Some(SectionPath::Full(MessageSection::Text)),
                data: Some(text),
                ..
            }
            | AttributeValue::Rfc822Text(Some(text)) => Some(text.as_ref()),
            _ => None,
        })
    }

    /// Raw bytes for a requested BODY section.
    pub fn section(&self, path: &SectionPath) -> Option<&[u8]> {
        self.attrs().iter().find_map(|attr| match attr {
            AttributeValue::BodySection {
                section: Some(section),
                data: Some(data),
                ..
            } if section == path => Some(data.as_ref()),
            _ => None,
        })
    }

    /// Parsed INTERNALDATE, when requested and valid.
    pub fn internal_date(&self) -> Option<DateTime<FixedOffset>> {
        self.attrs()
            .iter()
            .find_map(|attr| match attr {
                AttributeValue::InternalDate(date_time) => Some(date_time.as_ref()),
                _ => None,
            })
            .and_then(|date_time| DateTime::parse_from_str(date_time, DATE_TIME_FORMAT).ok())
    }

    /// Parsed ENVELOPE, when requested.
    pub fn envelope(&self) -> Option<&Envelope<'_>> {
        self.attrs().iter().find_map(|attr| match attr {
            AttributeValue::Envelope(envelope) => Some(&**envelope),
            _ => None,
        })
    }

    /// Parsed BODYSTRUCTURE, when requested.
    pub fn bodystructure(&self) -> Option<&BodyStructure<'_>> {
        self.attrs().iter().find_map(|attr| match attr {
            AttributeValue::BodyStructure(bodystructure) => Some(bodystructure),
            _ => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_ranges_are_ordered_and_page_without_overlap() {
        let first = PartialRange::first(1000).unwrap();
        assert_eq!((first.start(), first.end(), first.len()), (1, 1000, 1000));
        let second = first.next().unwrap();
        assert_eq!((second.start(), second.end()), (1001, 2000));
        assert!(PartialRange::new(0, 1).is_err());
        assert!(PartialRange::new(2, 1).is_err());
    }
}

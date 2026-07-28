use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_channel as channel;
use futures::io;
use futures::prelude::*;
use futures::stream::{BoxStream, Stream};
use imap_proto::{self, MailboxDatum, Metadata, RequestId, Response};

use crate::error::{Error, ParseError, Result};
use crate::types::ResponseData;
use crate::types::*;

/// Routes unilateral responses without changing the existing public
/// `UnsolicitedResponse` enum.
#[derive(Clone)]
pub(crate) struct ResponseRouter {
    unsolicited: channel::Sender<UnsolicitedResponse>,
    uidonly: Option<channel::Sender<UidOnlyUnsolicitedResponse>>,
    uidonly_state: Option<Arc<UidOnlyState>>,
}

#[derive(Clone, Copy, Debug)]
enum UidOnlyPoison {
    UidFetchMismatch {
        leading_uid: u32,
        attribute_uid: u32,
    },
    SequenceFetch,
}

#[derive(Debug, Default)]
pub(crate) struct UidOnlyState {
    enabled: AtomicBool,
    poison: Mutex<Option<UidOnlyPoison>>,
}

impl UidOnlyState {
    pub(crate) fn enable(&self) {
        self.enabled.store(true, Ordering::Release);
    }

    pub(crate) fn check(&self) -> Result<()> {
        match *self.poison.lock().expect("UIDONLY poison mutex poisoned") {
            None => Ok(()),
            Some(UidOnlyPoison::UidFetchMismatch {
                leading_uid,
                attribute_uid,
            }) => Err(Error::UidFetchMismatch {
                leading_uid,
                attribute_uid,
            }),
            Some(UidOnlyPoison::SequenceFetch) => Err(Error::Parse(ParseError::Unexpected(
                "sequence-number FETCH received in UIDONLY mode".into(),
            ))),
        }
    }

    fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    fn poison(&self, poison: UidOnlyPoison) {
        let mut current = self.poison.lock().expect("UIDONLY poison mutex poisoned");
        if current.is_none() {
            *current = Some(poison);
        }
    }
}

impl ResponseRouter {
    #[cfg(test)]
    pub(crate) fn new(
        unsolicited: channel::Sender<UnsolicitedResponse>,
        uidonly: channel::Sender<UidOnlyUnsolicitedResponse>,
    ) -> Self {
        Self {
            unsolicited,
            uidonly: Some(uidonly),
            uidonly_state: Some(Arc::new(UidOnlyState::default())),
        }
    }

    pub(crate) fn with_state(
        unsolicited: channel::Sender<UnsolicitedResponse>,
        uidonly: channel::Sender<UidOnlyUnsolicitedResponse>,
        uidonly_state: Arc<UidOnlyState>,
    ) -> Self {
        Self {
            unsolicited,
            uidonly: Some(uidonly),
            uidonly_state: Some(uidonly_state),
        }
    }

    pub(crate) fn check_uidonly_state(&self) -> Result<()> {
        self.uidonly_state
            .as_ref()
            .map_or(Ok(()), |state| state.check())
    }

    pub(crate) fn uidonly_enabled(&self) -> bool {
        self.uidonly_state
            .as_ref()
            .is_some_and(|state| state.is_enabled())
    }

    fn poison_uidonly(&self, poison: UidOnlyPoison) {
        if let Some(state) = &self.uidonly_state {
            state.poison(poison);
        }
    }
}

impl From<channel::Sender<UnsolicitedResponse>> for ResponseRouter {
    fn from(unsolicited: channel::Sender<UnsolicitedResponse>) -> Self {
        Self {
            unsolicited,
            uidonly: None,
            uidonly_state: None,
        }
    }
}

pub(crate) fn parse_names<T: Stream<Item = io::Result<ResponseData>> + Unpin + Send>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> impl Stream<Item = Result<Name>> + '_ + Send + Unpin {
    use futures::{FutureExt, StreamExt};

    let responses = responses.into();

    StreamExt::filter_map(
        StreamExt::take_while(stream, move |res| filter(res, &command_tag)),
        move |resp| {
            let responses = responses.clone();
            async move {
                match resp {
                    Ok(resp) => match resp.parsed() {
                        Response::MailboxData(MailboxDatum::List(_)) => {
                            let name = Name::from_mailbox_data(resp);
                            Some(Ok(name))
                        }
                        _ => {
                            handle_unilateral(resp, responses);
                            None
                        }
                    },
                    Err(err) => Some(Err(err.into())),
                }
            }
            .boxed()
        },
    )
}

pub(crate) fn filter(
    res: &io::Result<ResponseData>,
    command_tag: &RequestId,
) -> impl Future<Output = bool> + use<> {
    let val = filter_sync(res, command_tag);
    futures::future::ready(val)
}

pub(crate) fn filter_sync(res: &io::Result<ResponseData>, command_tag: &RequestId) -> bool {
    match res {
        Ok(res) => match res.parsed() {
            Response::Done { tag, .. } => tag != command_tag,
            _ => true,
        },
        Err(_err) => {
            // Do not filter out the errors such as unexpected EOF.
            true
        }
    }
}

pub(crate) fn parse_fetches<T: Stream<Item = io::Result<ResponseData>> + Unpin + Send>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> impl Stream<Item = Result<Fetch>> + '_ + Send + Unpin {
    use futures::{FutureExt, StreamExt};

    let responses = responses.into();

    StreamExt::filter_map(
        StreamExt::take_while(stream, move |res| filter(res, &command_tag)),
        move |resp| {
            let responses = responses.clone();

            async move {
                match resp {
                    Ok(resp) => match resp.parsed() {
                        Response::Fetch(..) if !responses.uidonly_enabled() => {
                            Some(Ok(Fetch::new(resp)))
                        }
                        _ => {
                            handle_unilateral(resp, responses);
                            None
                        }
                    },
                    Err(err) => Some(Err(err.into())),
                }
            }
            .boxed()
        },
    )
}

pub(crate) async fn parse_enable_uidonly<
    T: Stream<Item = io::Result<ResponseData>> + Unpin + Send,
>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<()> {
    let responses = responses.into();
    let mut enabled = false;

    while let Some(resp) = stream.try_next().await? {
        match resp.parsed() {
            Response::Enabled(capabilities) => {
                enabled |= capabilities.iter().any(|capability| {
                    matches!(
                        capability,
                        imap_proto::Capability::Atom(value) if value.eq_ignore_ascii_case("UIDONLY")
                    )
                });
            }
            Response::Done {
                tag,
                status,
                outcome,
            } if tag == &command_tag => {
                let code = &outcome.code;
                let information = &outcome.information;
                use imap_proto::Status;
                match status {
                    Status::Ok if enabled => {
                        responses.check_uidonly_state()?;
                        return Ok(());
                    }
                    Status::Ok => return Err(Error::UidOnlyNotEnabled),
                    Status::Bad => {
                        return Err(Error::Bad(format!("code: {code:?}, info: {information:?}")));
                    }
                    Status::No => {
                        return Err(Error::No(format!("code: {code:?}, info: {information:?}")));
                    }
                    _ => {
                        return Err(Error::Io(io::Error::other(format!(
                            "status: {status:?}, code: {code:?}, information: {information:?}"
                        ))));
                    }
                }
            }
            _ => handle_unilateral(resp, responses.clone()),
        }
    }

    Err(Error::ConnectionLost)
}

pub(crate) fn parse_uid_fetches<
    'a,
    T: Stream<Item = io::Result<ResponseData>> + Unpin + Send + 'a,
>(
    stream: &'a mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> BoxStream<'a, Result<UidFetch>> {
    let responses = responses.into();
    futures::stream::unfold((stream, None, false), move |(stream, pending_error, done)| {
        let responses = responses.clone();
        let command_tag = command_tag.clone();

        async move {
            if done {
                return None;
            }

            let mut pending_error = pending_error;

            loop {
                let response = match stream.next().await {
                    Some(Ok(response)) => response,
                    Some(Err(error)) => {
                        return Some((Err(error.into()), (stream, None, true)));
                    }
                    None => {
                        return Some((Err(Error::ConnectionLost), (stream, None, true)));
                    }
                };

                match response.parsed() {
                    Response::UidFetch(..) if pending_error.is_none() => {
                        let result = UidFetch::new(response);
                        match result {
                            Ok(fetch) => {
                                return Some((Ok(fetch), (stream, pending_error, false)));
                            }
                            Err(error) => pending_error = Some(error),
                        }
                    }
                    Response::UidFetch(..) => {}
                    Response::Fetch(..) if pending_error.is_none() => {
                        pending_error = Some(Error::Parse(ParseError::Unexpected(
                            "sequence-number FETCH received in UIDONLY mode".into(),
                        )));
                    }
                    Response::Fetch(..) => {}
                    Response::Data {
                        status: imap_proto::Status::No,
                        outcome:
                            imap_proto::Outcome {
                                code:
                                    Some(imap_proto::ResponseCode::MessageLimit {
                                        limit,
                                        last_uid,
                                    }),
                                ..
                            },
                        ..
                    } if pending_error.is_none() => {
                        pending_error = Some(Error::MessageLimit {
                            limit: *limit,
                            last_uid: *last_uid,
                        });
                    }
                    Response::Done {
                        tag,
                        status,
                        outcome,
                    } if tag == &command_tag => {
                        let code = &outcome.code;
                        let information = &outcome.information;
                        if let Some(error) = pending_error {
                            return Some((Err(error), (stream, None, true)));
                        }

                        if let Some(imap_proto::ResponseCode::MessageLimit {
                            limit,
                            last_uid,
                        }) = code
                        {
                            return Some((
                                Err(Error::MessageLimit {
                                    limit: *limit,
                                    last_uid: *last_uid,
                                }),
                                (stream, None, true),
                            ));
                        }

                        use imap_proto::Status;
                        return match status {
                            Status::Ok => None,
                            Status::Bad => Some((
                                Err(Error::Bad(format!(
                                    "code: {code:?}, info: {information:?}"
                                ))),
                                (stream, None, true),
                            )),
                            Status::No => Some((
                                Err(Error::No(format!(
                                    "code: {code:?}, info: {information:?}"
                                ))),
                                (stream, None, true),
                            )),
                            _ => Some((
                                Err(Error::Io(io::Error::other(format!(
                                    "status: {status:?}, code: {code:?}, information: {information:?}"
                                )))),
                                (stream, None, true),
                            )),
                        };
                    }
                    _ => handle_unilateral(response, responses.clone()),
                }
            }
        }
    })
    .boxed()
}

pub(crate) async fn parse_status<T: Stream<Item = io::Result<ResponseData>> + Unpin + Send>(
    stream: &mut T,
    expected_mailbox: &str,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<Mailbox> {
    let responses = responses.into();
    let mut mbox = Mailbox::default();

    while let Some(resp) = stream.try_next().await? {
        match resp.parsed() {
            Response::Done {
                tag,
                status,
                outcome,
                ..
            } if tag == &command_tag => {
                let code = &outcome.code;
                let information = &outcome.information;
                use imap_proto::Status;
                match status {
                    Status::Ok => {
                        break;
                    }
                    Status::Bad => {
                        return Err(Error::Bad(format!("code: {code:?}, info: {information:?}")));
                    }
                    Status::No => {
                        return Err(Error::No(format!("code: {code:?}, info: {information:?}")));
                    }
                    _ => {
                        return Err(Error::Io(io::Error::other(format!(
                            "status: {status:?}, code: {code:?}, information: {information:?}"
                        ))));
                    }
                }
            }
            Response::MailboxData(MailboxDatum::Status { mailbox, status })
                if mailbox == expected_mailbox =>
            {
                for attribute in status {
                    match attribute {
                        StatusAttribute::HighestModSeq(highest_modseq) => {
                            mbox.highest_modseq = Some(*highest_modseq)
                        }
                        StatusAttribute::Messages(exists) => mbox.exists = *exists,
                        StatusAttribute::Recent(recent) => mbox.recent = *recent,
                        StatusAttribute::UidNext(uid_next) => mbox.uid_next = Some(*uid_next),
                        StatusAttribute::UidValidity(uid_validity) => {
                            mbox.uid_validity = Some(*uid_validity)
                        }
                        StatusAttribute::Unseen(unseen) => mbox.unseen = Some(*unseen),
                        _ => {}
                    }
                }
            }
            _ => {
                handle_unilateral(resp, responses.clone());
            }
        }
    }

    responses.check_uidonly_state()?;
    Ok(mbox)
}

pub(crate) fn parse_expunge<T: Stream<Item = io::Result<ResponseData>> + Unpin + Send>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> impl Stream<Item = Result<u32>> + '_ + Send {
    use futures::StreamExt;

    let responses = responses.into();

    StreamExt::filter_map(
        StreamExt::take_while(stream, move |res| filter(res, &command_tag)),
        move |resp| {
            let responses = responses.clone();

            async move {
                match resp {
                    Ok(resp) => match resp.parsed() {
                        Response::Expunge(id) => Some(Ok(*id)),
                        _ => {
                            handle_unilateral(resp, responses);
                            None
                        }
                    },
                    Err(err) => Some(Err(err.into())),
                }
            }
        },
    )
}

pub(crate) async fn parse_capabilities<T: Stream<Item = io::Result<ResponseData>> + Unpin>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<Capabilities> {
    let responses = responses.into();
    let mut caps: HashSet<Capability> = HashSet::new();

    while let Some(resp) = stream
        .take_while(|res| filter(res, &command_tag))
        .try_next()
        .await?
    {
        match resp.parsed() {
            Response::Capabilities(cs) => {
                for c in cs {
                    caps.insert(Capability::from(c)); // TODO: avoid clone
                }
            }
            _ => {
                handle_unilateral(resp, responses.clone());
            }
        }
    }

    responses.check_uidonly_state()?;
    Ok(Capabilities(caps))
}

pub(crate) async fn parse_noop<T: Stream<Item = io::Result<ResponseData>> + Unpin>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<()> {
    let responses = responses.into();
    while let Some(resp) = stream
        .take_while(|res| filter(res, &command_tag))
        .try_next()
        .await?
    {
        handle_unilateral(resp, responses.clone());
    }

    responses.check_uidonly_state()?;
    Ok(())
}

pub(crate) async fn parse_mailbox<T: Stream<Item = io::Result<ResponseData>> + Unpin>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<Mailbox> {
    let responses = responses.into();
    let mut mailbox = Mailbox::default();

    while let Some(resp) = stream.try_next().await? {
        match resp.parsed() {
            Response::Done {
                tag,
                status,
                outcome,
                ..
            } if tag == &command_tag => {
                let code = &outcome.code;
                let information = &outcome.information;
                use imap_proto::Status;
                match status {
                    Status::Ok => {
                        break;
                    }
                    Status::Bad => {
                        return Err(Error::Bad(format!("code: {code:?}, info: {information:?}")));
                    }
                    Status::No => {
                        return Err(Error::No(format!("code: {code:?}, info: {information:?}")));
                    }
                    _ => {
                        return Err(Error::Io(io::Error::other(format!(
                            "status: {status:?}, code: {code:?}, information: {information:?}"
                        ))));
                    }
                }
            }
            Response::Data { status, outcome } => {
                let code = &outcome.code;
                let information = &outcome.information;
                use imap_proto::Status;

                match status {
                    Status::Ok => {
                        use imap_proto::ResponseCode;
                        match code {
                            Some(ResponseCode::UidValidity(uid)) => {
                                mailbox.uid_validity = Some(*uid);
                            }
                            Some(ResponseCode::UidNext(unext)) => {
                                mailbox.uid_next = Some(*unext);
                            }
                            Some(ResponseCode::HighestModSeq(highest_modseq)) => {
                                mailbox.highest_modseq = Some(*highest_modseq);
                            }
                            Some(ResponseCode::Unseen(n)) => {
                                mailbox.unseen = Some(*n);
                            }
                            Some(ResponseCode::PermanentFlags(flags)) => {
                                mailbox
                                    .permanent_flags
                                    .extend(flags.iter().map(|s| (*s).to_string()).map(Flag::from));
                            }
                            _ => {}
                        }
                    }
                    Status::Bad => {
                        return Err(Error::Bad(format!("code: {code:?}, info: {information:?}")));
                    }
                    Status::No => {
                        return Err(Error::No(format!("code: {code:?}, info: {information:?}")));
                    }
                    _ => {
                        return Err(Error::Io(io::Error::other(format!(
                            "status: {status:?}, code: {code:?}, information: {information:?}"
                        ))));
                    }
                }
            }
            Response::MailboxData(m) => match m {
                MailboxDatum::Status { .. } => handle_unilateral(resp, responses.clone()),
                MailboxDatum::Exists(e) => {
                    mailbox.exists = *e;
                }
                MailboxDatum::Recent(r) => {
                    mailbox.recent = *r;
                }
                MailboxDatum::Flags(flags) => {
                    mailbox
                        .flags
                        .extend(flags.iter().map(|s| (*s).to_string()).map(Flag::from));
                }
                MailboxDatum::List(_) => {}
                MailboxDatum::MetadataSolicited { .. } => {}
                MailboxDatum::MetadataUnsolicited { .. } => {}
                MailboxDatum::Search { .. } => {}
                MailboxDatum::Sort { .. } => {}
                _ => {}
            },
            _ => {
                handle_unilateral(resp, responses.clone());
            }
        }
    }

    responses.check_uidonly_state()?;
    Ok(mailbox)
}

pub(crate) async fn parse_ids<T: Stream<Item = io::Result<ResponseData>> + Unpin>(
    stream: &mut T,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<HashSet<u32>> {
    let responses = responses.into();
    let mut ids: HashSet<u32> = HashSet::new();

    while let Some(resp) = stream
        .take_while(|res| filter(res, &command_tag))
        .try_next()
        .await?
    {
        match resp.parsed() {
            Response::MailboxData(MailboxDatum::Search(cs)) => {
                for c in cs {
                    ids.insert(*c);
                }
            }
            _ => {
                handle_unilateral(resp, responses.clone());
            }
        }
    }

    responses.check_uidonly_state()?;
    Ok(ids)
}

/// Parses [GETMETADATA](https://www.rfc-editor.org/info/rfc5464) response.
pub(crate) async fn parse_metadata<T: Stream<Item = io::Result<ResponseData>> + Unpin>(
    stream: &mut T,
    mailbox_name: &str,
    responses: impl Into<ResponseRouter>,
    command_tag: RequestId,
) -> Result<Vec<Metadata>> {
    let responses = responses.into();
    let mut res_values = Vec::new();
    while let Some(resp) = stream
        .take_while(|res| filter(res, &command_tag))
        .try_next()
        .await?
    {
        match resp.parsed() {
            // METADATA Response with Values
            // <https://datatracker.ietf.org/doc/html/rfc5464.html#section-4.4.1>
            Response::MailboxData(MailboxDatum::MetadataSolicited { mailbox, values })
                if mailbox == mailbox_name =>
            {
                res_values.extend_from_slice(values.as_slice());
            }

            // We are not interested in
            // [Unsolicited METADATA Response without Values](https://datatracker.ietf.org/doc/html/rfc5464.html#section-4.4.2),
            // they go to unsolicited channel with other unsolicited responses.
            _ => {
                handle_unilateral(resp, responses.clone());
            }
        }
    }
    responses.check_uidonly_state()?;
    Ok(res_values)
}

/// Sends unilateral server response
/// (see Section 7 of RFC 3501)
/// into the channel.
///
/// If the channel is full or closed,
/// i.e. the responses are not being consumed,
/// ignores new responses.
pub(crate) fn handle_unilateral(res: ResponseData, responses: impl Into<ResponseRouter>) {
    let responses = responses.into();
    match res.parsed() {
        Response::UidFetch(..) if responses.uidonly.is_some() => match UidFetch::new(res) {
            Ok(fetch) => {
                responses
                    .uidonly
                    .as_ref()
                    .expect("checked above")
                    .try_send(UidOnlyUnsolicitedResponse::UidFetch(fetch))
                    .ok();
            }
            Err(Error::UidFetchMismatch {
                leading_uid,
                attribute_uid,
            }) => responses.poison_uidonly(UidOnlyPoison::UidFetchMismatch {
                leading_uid,
                attribute_uid,
            }),
            Err(_) => unreachable!("UidFetch::new has only one semantic error"),
        },
        Response::Vanished { earlier, uids } if responses.uidonly.is_some() => {
            responses
                .uidonly
                .as_ref()
                .expect("checked above")
                .try_send(UidOnlyUnsolicitedResponse::Vanished {
                    earlier: *earlier,
                    uids: uids.clone(),
                })
                .ok();
        }
        Response::Fetch(..) if responses.uidonly_enabled() => {
            responses.poison_uidonly(UidOnlyPoison::SequenceFetch);
        }
        Response::MailboxData(MailboxDatum::Status { mailbox, status }) => {
            responses
                .unsolicited
                .try_send(UnsolicitedResponse::Status {
                    mailbox: (mailbox.as_ref()).into(),
                    attributes: status.to_vec(),
                })
                .ok();
        }
        Response::MailboxData(MailboxDatum::Recent(n)) => {
            responses
                .unsolicited
                .try_send(UnsolicitedResponse::Recent(*n))
                .ok();
        }
        Response::MailboxData(MailboxDatum::Exists(n)) => {
            responses
                .unsolicited
                .try_send(UnsolicitedResponse::Exists(*n))
                .ok();
        }
        Response::Expunge(n) => {
            responses
                .unsolicited
                .try_send(UnsolicitedResponse::Expunge(*n))
                .ok();
        }
        _ => {
            responses
                .unsolicited
                .try_send(UnsolicitedResponse::Other(res))
                .ok();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_channel::bounded;
    use bytes::BytesMut;

    fn input_stream(data: &[&str]) -> Vec<io::Result<ResponseData>> {
        data.iter()
            .map(|line| {
                let block = BytesMut::from(line.as_bytes());
                ResponseData::try_new(block, |bytes| -> io::Result<_> {
                    let (remaining, response) =
                        imap_proto::parser::parse_response_with_enabled(bytes).unwrap();
                    assert_eq!(remaining.len(), 0);
                    Ok(response)
                })
            })
            .collect()
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_capability_test() {
        let expected_capabilities = &["IMAP4rev1", "STARTTLS", "AUTH=GSSAPI", "LOGINDISABLED"];
        let responses =
            input_stream(&["* CAPABILITY IMAP4rev1 STARTTLS AUTH=GSSAPI LOGINDISABLED\r\n"]);

        let mut stream = async_std::stream::from_iter(responses);
        let (send, recv) = bounded(10);
        let id = RequestId("A0001".into());
        let capabilities = parse_capabilities(&mut stream, send, id).await.unwrap();
        // shouldn't be any unexpected responses parsed
        assert!(recv.is_empty());
        assert_eq!(capabilities.len(), 4);
        for e in expected_capabilities {
            assert!(capabilities.has_str(e));
        }
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_capability_case_insensitive_test() {
        // Test that "IMAP4REV1" (instead of "IMAP4rev1") is accepted
        let expected_capabilities = &["IMAP4rev1", "STARTTLS"];
        let responses = input_stream(&["* CAPABILITY IMAP4REV1 STARTTLS\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);

        let (send, recv) = bounded(10);
        let id = RequestId("A0001".into());
        let capabilities = parse_capabilities(&mut stream, send, id).await.unwrap();

        // shouldn't be any unexpected responses parsed
        assert!(recv.is_empty());
        assert_eq!(capabilities.len(), 2);
        for e in expected_capabilities {
            assert!(capabilities.has_str(e));
        }
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    #[should_panic]
    async fn parse_capability_invalid_test() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&["* JUNK IMAP4rev1 STARTTLS AUTH=GSSAPI LOGINDISABLED\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0001".into());
        parse_capabilities(&mut stream, send.clone(), id)
            .await
            .unwrap();
        assert!(recv.is_empty());
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_names_test() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&["* LIST (\\HasNoChildren) \".\" \"INBOX\"\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0001".into());
        let names: Vec<_> = parse_names(&mut stream, send, id)
            .try_collect::<Vec<Name>>()
            .await
            .unwrap();
        assert!(recv.is_empty());
        assert_eq!(names.len(), 1);
        assert_eq!(
            names[0].attributes(),
            &[NameAttribute::Extension("\\HasNoChildren".into())]
        );
        assert_eq!(names[0].delimiter(), Some("."));
        assert_eq!(names[0].name(), "INBOX");
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_fetches_empty() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());

        let fetches = parse_fetches(&mut stream, send, id)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(recv.is_empty());
        assert!(fetches.is_empty());
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_fetches_test() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "* 24 FETCH (FLAGS (\\Seen) UID 4827943)\r\n",
            "* 25 FETCH (FLAGS (\\Seen))\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());

        let fetches = parse_fetches(&mut stream, send, id)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(recv.is_empty());

        assert_eq!(fetches.len(), 2);
        assert_eq!(fetches[0].message, 24);
        assert_eq!(fetches[0].flags().collect::<Vec<_>>(), vec![Flag::Seen]);
        assert_eq!(fetches[0].uid, Some(4827943));
        assert_eq!(fetches[0].body(), None);
        assert_eq!(fetches[0].header(), None);
        assert_eq!(fetches[1].message, 25);
        assert_eq!(fetches[1].flags().collect::<Vec<_>>(), vec![Flag::Seen]);
        assert_eq!(fetches[1].uid, None);
        assert_eq!(fetches[1].body(), None);
        assert_eq!(fetches[1].header(), None);
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_uid_fetches_with_literal_and_vanished() {
        let (send, recv) = bounded(10);
        let (uidonly_send, uidonly_recv) = bounded(10);
        let responses = input_stream(&[
            "* 42 UIDFETCH (UID 42 RFC822.SIZE 5 FLAGS (\\Seen) BODY[] {5}\r\nhello)\r\n",
            "* VANISHED 40:41\r\n",
            "a OK FETCH completed\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());

        let fetches = parse_uid_fetches(&mut stream, ResponseRouter::new(send, uidonly_send), id)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(recv.is_empty());
        assert_eq!(fetches.len(), 1);
        assert_eq!(fetches[0].uid, 42);
        assert_eq!(fetches[0].size, Some(5));
        assert_eq!(fetches[0].body(), Some(&b"hello"[..]));
        assert_eq!(fetches[0].flags().collect::<Vec<_>>(), vec![Flag::Seen]);
        assert_eq!(
            uidonly_recv.recv().await.unwrap(),
            UidOnlyUnsolicitedResponse::Vanished {
                earlier: false,
                uids: vec![40..=41],
            }
        );
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_uid_fetches_rejects_redundant_uid_mismatch() {
        let (send, _) = bounded(10);
        let (uidonly_send, _) = bounded(10);
        let responses = input_stream(&["* 42 UIDFETCH (UID 41)\r\n", "a OK FETCH completed\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());
        let error = parse_uid_fetches(&mut stream, ResponseRouter::new(send, uidonly_send), id)
            .try_next()
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::UidFetchMismatch {
                leading_uid: 42,
                attribute_uid: 41
            }
        ));
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_uid_fetches_exposes_message_limit_completion() {
        let (send, _) = bounded(10);
        let (uidonly_send, _) = bounded(10);
        let responses = input_stream(&[
            "* 42 UIDFETCH (FLAGS ())\r\n",
            "a OK [MESSAGELIMIT 1000 42] partial\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());
        let mut fetches =
            parse_uid_fetches(&mut stream, ResponseRouter::new(send, uidonly_send), id);
        assert_eq!(fetches.try_next().await.unwrap().unwrap().uid, 42);
        let error = fetches.try_next().await.unwrap_err();
        assert!(matches!(
            error,
            Error::MessageLimit {
                limit: 1000,
                last_uid: Some(42)
            }
        ));
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_uid_fetches_exposes_untagged_message_limit_before_tagged_ok() {
        let (send, _) = bounded(10);
        let (uidonly_send, _) = bounded(10);
        let responses = input_stream(&[
            "* 42 UIDFETCH (FLAGS ())\r\n",
            "* NO [MESSAGELIMIT 1000 42] too many messages\r\n",
            "a OK FETCH completed\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());
        let mut fetches =
            parse_uid_fetches(&mut stream, ResponseRouter::new(send, uidonly_send), id);

        assert_eq!(fetches.try_next().await.unwrap().unwrap().uid, 42);
        let error = fetches.try_next().await.unwrap_err();
        assert!(matches!(
            error,
            Error::MessageLimit {
                limit: 1000,
                last_uid: Some(42)
            }
        ));
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_enable_uidonly_requires_confirmation() {
        let (send, _) = bounded(10);
        let responses = input_stream(&["* ENABLED UIDONLY\r\n", "a OK ENABLE completed\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);
        parse_enable_uidonly(&mut stream, send, RequestId("a".into()))
            .await
            .unwrap();

        let (send, _) = bounded(10);
        let responses = input_stream(&[
            "* CAPABILITY IMAP4rev1 UIDONLY\r\n",
            "b OK ENABLE completed\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);
        assert!(matches!(
            parse_enable_uidonly(&mut stream, send, RequestId("b".into())).await,
            Err(Error::UidOnlyNotEnabled)
        ));
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_fetches_w_unilateral() {
        // https://github.com/mattnenterprise/rust-imap/issues/81
        let (send, recv) = bounded(10);
        let responses = input_stream(&["* 37 FETCH (UID 74)\r\n", "* 1 RECENT\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);
        let id = RequestId("a".into());

        let fetches = parse_fetches(&mut stream, send, id)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(recv.recv().await.unwrap(), UnsolicitedResponse::Recent(1));

        assert_eq!(fetches.len(), 1);
        assert_eq!(fetches[0].message, 37);
        assert_eq!(fetches[0].uid, Some(74));
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_names_w_unilateral() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "* LIST (\\HasNoChildren) \".\" \"INBOX\"\r\n",
            "* 4 EXPUNGE\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0001".into());
        let names = parse_names(&mut stream, send, id)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(recv.recv().await.unwrap(), UnsolicitedResponse::Expunge(4));

        assert_eq!(names.len(), 1);
        assert_eq!(
            names[0].attributes(),
            &[NameAttribute::Extension("\\HasNoChildren".into())]
        );
        assert_eq!(names[0].delimiter(), Some("."));
        assert_eq!(names[0].name(), "INBOX");
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_capabilities_w_unilateral() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "* CAPABILITY IMAP4rev1 STARTTLS AUTH=GSSAPI LOGINDISABLED\r\n",
            "* STATUS dev.github (MESSAGES 10 UIDNEXT 11 UIDVALIDITY 1408806928 UNSEEN 0)\r\n",
            "* 4 EXISTS\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);

        let expected_capabilities = &["IMAP4rev1", "STARTTLS", "AUTH=GSSAPI", "LOGINDISABLED"];

        let id = RequestId("A0001".into());
        let capabilities = parse_capabilities(&mut stream, send, id).await.unwrap();

        assert_eq!(capabilities.len(), 4);
        for e in expected_capabilities {
            assert!(capabilities.has_str(e));
        }

        assert_eq!(
            recv.recv().await.unwrap(),
            UnsolicitedResponse::Status {
                mailbox: "dev.github".to_string(),
                attributes: vec![
                    StatusAttribute::Messages(10),
                    StatusAttribute::UidNext(11),
                    StatusAttribute::UidValidity(1408806928),
                    StatusAttribute::Unseen(0)
                ]
            }
        );
        assert_eq!(recv.recv().await.unwrap(), UnsolicitedResponse::Exists(4));
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_ids_w_unilateral() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "* SEARCH 23 42 4711\r\n",
            "* 1 RECENT\r\n",
            "* STATUS INBOX (MESSAGES 10 UIDNEXT 11 UIDVALIDITY 1408806928 UNSEEN 0)\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0001".into());
        let ids = parse_ids(&mut stream, send, id).await.unwrap();

        assert_eq!(ids, [23, 42, 4711].iter().cloned().collect());

        assert_eq!(recv.recv().await.unwrap(), UnsolicitedResponse::Recent(1));
        assert_eq!(
            recv.recv().await.unwrap(),
            UnsolicitedResponse::Status {
                mailbox: "INBOX".to_string(),
                attributes: vec![
                    StatusAttribute::Messages(10),
                    StatusAttribute::UidNext(11),
                    StatusAttribute::UidValidity(1408806928),
                    StatusAttribute::Unseen(0)
                ]
            }
        );
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_ids_test() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "* SEARCH 1600 1698 1739 1781 1795 1885 1891 1892 1893 1898 1899 1901 1911 1926 1932 1933 1993 1994 2007 2032 2033 2041 2053 2062 2063 2065 2066 2072 2078 2079 2082 2084 2095 2100 2101 2102 2103 2104 2107 2116 2120 2135 2138 2154 2163 2168 2172 2189 2193 2198 2199 2205 2212 2213 2221 2227 2267 2275 2276 2295 2300 2328 2330 2332 2333 2334\r\n",
            "* SEARCH 2335 2336 2337 2338 2339 2341 2342 2347 2349 2350 2358 2359 2362 2369 2371 2372 2373 2374 2375 2376 2377 2378 2379 2380 2381 2382 2383 2384 2385 2386 2390 2392 2397 2400 2401 2403 2405 2409 2411 2414 2417 2419 2420 2424 2426 2428 2439 2454 2456 2467 2468 2469 2490 2515 2519 2520 2521\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0001".into());
        let ids = parse_ids(&mut stream, send, id).await.unwrap();

        assert!(recv.is_empty());
        let ids: HashSet<u32> = ids.iter().cloned().collect();
        assert_eq!(
            ids,
            [
                1600, 1698, 1739, 1781, 1795, 1885, 1891, 1892, 1893, 1898, 1899, 1901, 1911, 1926,
                1932, 1933, 1993, 1994, 2007, 2032, 2033, 2041, 2053, 2062, 2063, 2065, 2066, 2072,
                2078, 2079, 2082, 2084, 2095, 2100, 2101, 2102, 2103, 2104, 2107, 2116, 2120, 2135,
                2138, 2154, 2163, 2168, 2172, 2189, 2193, 2198, 2199, 2205, 2212, 2213, 2221, 2227,
                2267, 2275, 2276, 2295, 2300, 2328, 2330, 2332, 2333, 2334, 2335, 2336, 2337, 2338,
                2339, 2341, 2342, 2347, 2349, 2350, 2358, 2359, 2362, 2369, 2371, 2372, 2373, 2374,
                2375, 2376, 2377, 2378, 2379, 2380, 2381, 2382, 2383, 2384, 2385, 2386, 2390, 2392,
                2397, 2400, 2401, 2403, 2405, 2409, 2411, 2414, 2417, 2419, 2420, 2424, 2426, 2428,
                2439, 2454, 2456, 2467, 2468, 2469, 2490, 2515, 2519, 2520, 2521
            ]
            .iter()
            .cloned()
            .collect()
        );
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_ids_search() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&["* SEARCH\r\n"]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0001".into());
        let ids = parse_ids(&mut stream, send, id).await.unwrap();

        assert!(recv.is_empty());
        let ids: HashSet<u32> = ids.iter().cloned().collect();
        assert_eq!(ids, HashSet::<u32>::new());
    }

    #[cfg_attr(feature = "runtime-tokio", tokio::test)]
    #[cfg_attr(feature = "runtime-async-std", async_std::test)]
    async fn parse_mailbox_does_not_exist_error() {
        let (send, recv) = bounded(10);
        let responses = input_stream(&[
            "A0003 NO Mailbox doesn't exist: DeltaChat (0.001 + 0.140 + 0.139 secs).\r\n",
        ]);
        let mut stream = async_std::stream::from_iter(responses);

        let id = RequestId("A0003".into());
        let mailbox = parse_mailbox(&mut stream, send, id).await;
        assert!(recv.is_empty());

        assert!(matches!(mailbox, Err(Error::No(_))));
    }
}

//! Restart of Interrupted Transfer (REST)
//! To avoid having to resend the entire file if the file is only
//! partially transferred, both sides need some way to agree on where in
//! the data stream to restart the data transfer.
//!
//! See also: <https://cr.yp.to/ftp/retr.html>
//!

use crate::server::session::Session;
use crate::{
    auth::UserDetail,
    server::controlchan::{
        Reply, ReplyCode,
        error::ControlChanError,
        handler::{CommandContext, CommandHandler},
    },
    storage::{FEATURE_RESTART, Metadata, StorageBackend},
};
use async_trait::async_trait;

#[derive(Debug)]
pub struct Rest {
    offset: u64,
}

impl Rest {
    pub fn new(offset: u64) -> Self {
        Rest { offset }
    }
}

#[async_trait]
impl<Storage, User> CommandHandler<Storage, User> for Rest
where
    User: UserDetail,
    Storage: StorageBackend<User> + 'static,
    Storage::Metadata: 'static + Metadata,
{
    #[tracing_attributes::instrument]
    async fn handle(&self, args: CommandContext<Storage, User>) -> Result<Reply, ControlChanError> {
        if args.storage_features & FEATURE_RESTART == 0 {
            return Ok(Reply::new(ReplyCode::CommandNotImplemented, "Not supported by the selected storage back-end."));
        }
        let mut session = args.session.lock().await;
        session.start_pos = self.offset;
        let msg = format!("Restarting at {}. Now send STORE or RETRIEVE.", self.offset);
        Ok(Reply::new(ReplyCode::FileActionPending, msg))
    }
}

/// Only RETR and STOR support a nonzero restart. APPE would ignore the
/// offset and append, and STOU would leave a gap at the start of a new file.
/// See <https://www.rfc-editor.org/rfc/rfc3659#section-5.3>.
pub(super) async fn reject_restart<S, U>(session: &mut Session<S, U>) -> Option<Reply>
where
    S: StorageBackend<U> + 'static,
    U: UserDetail + 'static,
{
    if std::mem::take(&mut session.start_pos) == 0 {
        return None;
    }
    // Close the unused connection or listener. A previous command that already
    // received 150 owns its sender and must still get its completion reply.
    if session.data_cmd_tx.is_some() {
        session.cancel_awaited_data_connection().await;
        session.data_cmd_tx = None;
    }
    Some(Reply::new(ReplyCode::BadCommandSequence, "Use RETR or STOR after REST"))
}

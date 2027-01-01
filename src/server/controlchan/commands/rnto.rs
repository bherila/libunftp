//! The [RFC 959 Rename To (`RNTO`) command](https://www.rfc-editor.org/rfc/rfc959#section-4.1.3).

use crate::server::ControlChanMsg;
use crate::server::controlchan::{
    Reply, ReplyCode,
    error::ControlChanError,
    handler::{CommandContext, CommandHandler, follow_up},
};
use async_trait::async_trait;
use std::{path::PathBuf, sync::Arc};
use unftp_core::auth::UserDetail;
use unftp_core::storage::{Metadata, StorageBackend};

#[derive(Debug)]
pub struct Rnto {
    path: PathBuf,
}

impl Rnto {
    pub fn new(path: PathBuf) -> Self {
        Rnto { path }
    }
}

#[async_trait]
impl<Storage, User> CommandHandler<Storage, User> for Rnto
where
    User: UserDetail + 'static,
    Storage: StorageBackend<User> + 'static,
    Storage::Metadata: Metadata,
{
    #[tracing_attributes::instrument]
    async fn handle(&self, args: CommandContext<Storage, User>) -> Result<Reply, ControlChanError> {
        let CommandContext {
            logger, session, tx_follow_up, ..
        } = args;
        let (user, storage, from, to) = {
            let mut session = session.lock().await;
            let Some(from) = session.rename_from.take() else {
                return Ok(Reply::new(ReplyCode::BadCommandSequence, "RNTO must follow RNFR"));
            };
            (session.user.clone(), Arc::clone(&session.storage), from, session.cwd.join(&self.path))
        };
        let old_path = from.to_string_lossy().to_string();
        let new_path = to.to_string_lossy().to_string();
        match storage.rename((*user).as_ref().unwrap(), &from, &to).await {
            Ok(_) => {
                slog::info!(logger, "RNTO: Successfully renamed {:?} to {:?}", from, to);
                follow_up(&tx_follow_up, ControlChanMsg::RenameSuccess { old_path, new_path })?;
            }
            Err(err) => {
                follow_up(&tx_follow_up, ControlChanMsg::StorageError(err))?;
            }
        }
        Ok(Reply::none())
    }
}

//! The [RFC 959 Rename From (`RNFR`) command](https://www.rfc-editor.org/rfc/rfc959#section-4.1.3).

use crate::{
    auth::UserDetail,
    server::{
        ControlChanMsg,
        controlchan::{
            Reply, ReplyCode,
            error::ControlChanError,
            handler::{CommandContext, CommandHandler, follow_up},
        },
    },
    storage::{Metadata, StorageBackend},
};
use async_trait::async_trait;
use std::{path::PathBuf, sync::Arc};

#[derive(Debug)]
pub struct Rnfr {
    path: PathBuf,
}

impl Rnfr {
    pub fn new(path: PathBuf) -> Self {
        Rnfr { path }
    }
}

#[async_trait]
impl<Storage, User> CommandHandler<Storage, User> for Rnfr
where
    User: UserDetail + 'static,
    Storage: StorageBackend<User> + 'static,
    Storage::Metadata: Metadata,
{
    #[tracing_attributes::instrument]
    async fn handle(&self, args: CommandContext<Storage, User>) -> Result<Reply, ControlChanError> {
        // The control loop waits for this handler before dispatching RNTO. Other tasks
        // can still use the session while storage looks up the entry.
        let (user, storage, path) = {
            let session = args.session.lock().await;
            (session.user.clone(), Arc::clone(&session.storage), session.cwd.join(&self.path))
        };

        match storage.symlink_metadata((*user).as_ref().unwrap(), &path).await {
            Ok(_) => {
                args.session.lock().await.rename_from = Some(path);
                Ok(Reply::new(ReplyCode::FileActionPending, "Tell me, what would you like the new name to be?"))
            }
            Err(err) => {
                follow_up(&args.tx_follow_up, ControlChanMsg::StorageError(err))?;
                Ok(Reply::none())
            }
        }
    }
}

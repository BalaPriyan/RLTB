//! MongoDB storage repository for `grammers` MTProto sessions (`sessions.<bot_id>`).
//!
//! Uses separate documents per DC option, peer, and channel update state so
//! cached peers never approach MongoDB's 16 MiB single-document limit.

use futures_util::TryStreamExt;
use mltb_core::BotError;
use mongodb::bson::{Document, doc};
use mongodb::options::UpdateOptions;

use crate::connection::MongoDatabase;

impl MongoDatabase {
    fn session_collection(&self) -> mongodb::Collection<Document> {
        self.db()
            .collection::<Document>(&format!("sessions.{}", self.bot_id()))
    }

    /// Load all documents from `sessions.<bot_id>`.
    pub async fn session_load_all(&self) -> Result<Vec<Document>, BotError> {
        let mut cursor = self
            .session_collection()
            .find(doc! {})
            .await
            .map_err(|e| self.redact("session_load_all find failed", &e))?;
        let mut out = Vec::new();
        while let Some(doc) = cursor
            .try_next()
            .await
            .map_err(|e| self.redact("session_load_all next failed", &e))?
        {
            out.push(doc);
        }
        Ok(out)
    }

    /// Upsert a single document inside `sessions.<bot_id>` by `_id`.
    pub async fn session_upsert(&self, id: &str, mut doc: Document) -> Result<(), BotError> {
        doc.insert("_id", id);
        let opts = UpdateOptions::builder().upsert(true).build();
        self.session_collection()
            .update_one(doc! { "_id": id }, doc! { "$set": doc })
            .with_options(opts)
            .await
            .map_err(|e| self.redact("session_upsert failed", &e))?;
        Ok(())
    }

    /// Upsert multiple session documents inside `sessions.<bot_id>` sequentially.
    pub async fn session_upsert_many(
        &self,
        entries: Vec<(String, Document)>,
    ) -> Result<(), BotError> {
        let coll = self.session_collection();
        let opts = UpdateOptions::builder().upsert(true).build();
        for (id, mut doc) in entries {
            doc.insert("_id", id.as_str());
            coll.update_one(doc! { "_id": id.as_str() }, doc! { "$set": doc })
                .with_options(opts.clone())
                .await
                .map_err(|e| self.redact("session_upsert_many failed", &e))?;
        }
        Ok(())
    }
}

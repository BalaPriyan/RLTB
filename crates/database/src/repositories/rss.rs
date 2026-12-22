//! RSS repository matching `rss.<bot_id>`.

use std::collections::BTreeMap;

use futures_util::TryStreamExt;
use mltb_core::BotError;
use mongodb::bson::{Document, doc};
use mongodb::options::ReplaceOptions;

use crate::MongoDatabase;

impl MongoDatabase {
    fn rss_collection(&self) -> mongodb::Collection<Document> {
        let name = format!("rss.{}", self.bot_id());
        self.db().collection::<Document>(&name)
    }

    /// Replace a user's RSS subscriptions document inside `rss.<bot_id>`.
    pub async fn rss_update(&self, user_id: i64, mut feeds: Document) -> Result<(), BotError> {
        feeds.insert("_id", user_id);
        self.rss_collection()
            .replace_one(doc! { "_id": user_id }, feeds)
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("rss_update failed", &e))?;
        Ok(())
    }

    /// Replace all RSS documents inside `rss.<bot_id>` (matching `rss_update_all`).
    pub async fn rss_update_all(&self, entries: &BTreeMap<i64, Document>) -> Result<(), BotError> {
        for (&user_id, feeds) in entries {
            self.rss_update(user_id, feeds.clone()).await?;
        }
        Ok(())
    }

    /// Delete a user's RSS subscriptions document inside `rss.<bot_id>`.
    pub async fn rss_delete(&self, user_id: i64) -> Result<(), BotError> {
        self.rss_collection()
            .delete_one(doc! { "_id": user_id })
            .await
            .map_err(|e| self.redact("rss_delete failed", &e))?;
        Ok(())
    }

    /// Load all RSS documents keyed by `user_id` from `rss.<bot_id>`.
    pub async fn rss_load_all(&self) -> Result<BTreeMap<i64, Document>, BotError> {
        let mut cursor = self
            .rss_collection()
            .find(doc! {})
            .await
            .map_err(|e| self.redact("rss_load_all failed", &e))?;
        let mut out = BTreeMap::new();
        while let Some(doc) = cursor
            .try_next()
            .await
            .map_err(|e| self.redact("rss_load_all cursor error", &e))?
        {
            if let Some(uid) = doc
                .get_i64("_id")
                .ok()
                .or_else(|| doc.get_i32("_id").ok().map(i64::from))
            {
                out.insert(uid, doc);
            }
        }
        Ok(out)
    }
}

//! Incomplete task notifier repository matching `tasks.<bot_id>`.

use std::collections::BTreeMap;

use futures_util::TryStreamExt;
use mltb_core::BotError;
use mongodb::bson::{Document, doc};
use mongodb::options::ReplaceOptions;

use crate::MongoDatabase;

/// Row stored in `tasks.<bot_id>` matching Python's `add_incomplete_task`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteTaskRow {
    pub link: String,
    pub cid: i64,
    pub tag: String,
}

/// Group flat task rows into `cid -> tag -> [links]`, matching Python's `get_incomplete_tasks`.
#[must_use]
pub fn group_incomplete_tasks(
    rows: Vec<IncompleteTaskRow>,
) -> BTreeMap<i64, BTreeMap<String, Vec<String>>> {
    let mut grouped: BTreeMap<i64, BTreeMap<String, Vec<String>>> = BTreeMap::new();
    for row in rows {
        grouped
            .entry(row.cid)
            .or_default()
            .entry(row.tag)
            .or_default()
            .push(row.link);
    }
    grouped
}

impl MongoDatabase {
    fn tasks_collection(&self) -> mongodb::Collection<Document> {
        let name = format!("tasks.{}", self.bot_id());
        self.db().collection::<Document>(&name)
    }

    /// Record an active task link so boot can notify the chat if the bot crashes/restarts.
    pub async fn add_incomplete_task(
        &self,
        cid: i64,
        link: &str,
        tag: &str,
    ) -> Result<(), BotError> {
        self.tasks_collection()
            .replace_one(
                doc! { "_id": link },
                doc! { "_id": link, "cid": cid, "tag": tag },
            )
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("add_incomplete_task failed", &e))?;
        Ok(())
    }

    /// Remove a finished or cancelled task from `tasks.<bot_id>`.
    pub async fn rm_complete_task(&self, link: &str) -> Result<(), BotError> {
        self.tasks_collection()
            .delete_one(doc! { "_id": link })
            .await
            .map_err(|e| self.redact("rm_complete_task failed", &e))?;
        Ok(())
    }

    /// Fetch all incomplete tasks grouped by `cid -> tag -> [links]`, then drop `tasks.<bot_id>`.
    pub async fn get_and_drop_incomplete_tasks(
        &self,
    ) -> Result<BTreeMap<i64, BTreeMap<String, Vec<String>>>, BotError> {
        let coll = self.tasks_collection();
        let mut cursor = coll
            .find(doc! {})
            .await
            .map_err(|e| self.redact("get_incomplete_tasks failed", &e))?;
        let mut rows = Vec::new();
        while let Some(doc) = cursor
            .try_next()
            .await
            .map_err(|e| self.redact("get_incomplete_tasks cursor error", &e))?
        {
            let Ok(link) = doc.get_str("_id") else {
                continue;
            };
            let Some(cid) = doc
                .get_i64("cid")
                .ok()
                .or_else(|| doc.get_i32("cid").ok().map(i64::from))
            else {
                continue;
            };
            let tag = doc.get_str("tag").unwrap_or("User").to_owned();
            rows.push(IncompleteTaskRow {
                link: link.to_owned(),
                cid,
                tag,
            });
        }
        if !rows.is_empty() {
            coll.drop()
                .await
                .map_err(|e| self.redact("drop incomplete tasks failed", &e))?;
        }
        Ok(group_incomplete_tasks(rows))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn groups_incomplete_tasks_by_chat_and_tag() {
        let grouped = group_incomplete_tasks(vec![
            IncompleteTaskRow {
                link: "https://t.me/c/1/10".into(),
                cid: -1001,
                tag: "@alice".into(),
            },
            IncompleteTaskRow {
                link: "https://t.me/c/1/11".into(),
                cid: -1001,
                tag: "@alice".into(),
            },
            IncompleteTaskRow {
                link: "https://t.me/c/2/5".into(),
                cid: -1002,
                tag: "@bob".into(),
            },
        ]);
        assert_eq!(grouped.get(&-1001).unwrap().get("@alice").unwrap().len(), 2);
        assert_eq!(grouped.get(&-1002).unwrap().get("@bob").unwrap().len(), 1);
    }
}

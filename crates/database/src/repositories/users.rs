//! `users` repository matching Python's `update_user_data` and `update_user_doc`.

use std::collections::{HashMap, HashSet};

use futures_util::TryStreamExt;
use mltb_core::BotError;
use mongodb::bson::{Bson, Document, doc, spec::BinarySubtype};
use mongodb::options::UpdateOptions;

use crate::MongoDatabase;

/// Dynamic `AUTH`, `SUDO`, and `thread_ids` state loaded from MongoDB `users` collection.
#[derive(Debug, Default, Clone)]
pub struct UserAccessSnapshot {
    pub authorized_chats: HashSet<i64>,
    pub revoked_chats: HashSet<i64>,
    pub sudo_users: HashSet<i64>,
    pub revoked_sudo_users: HashSet<i64>,
    pub thread_ids: HashMap<i64, Vec<i64>>,
}

/// Extract `AUTH`, `SUDO`, and `thread_ids` from a single MongoDB `users` document.
pub fn parse_user_access_doc(doc: &Document, snap: &mut UserAccessSnapshot) {
    let Some(id) = doc
        .get_i64("_id")
        .ok()
        .or_else(|| doc.get_i32("_id").ok().map(i64::from))
    else {
        return;
    };
    if let Ok(auth) = doc.get_bool("AUTH") {
        if auth {
            snap.authorized_chats.insert(id);
            snap.revoked_chats.remove(&id);
        } else {
            snap.revoked_chats.insert(id);
            snap.authorized_chats.remove(&id);
        }
    }
    if let Ok(sudo) = doc.get_bool("SUDO") {
        if sudo {
            snap.sudo_users.insert(id);
            snap.revoked_sudo_users.remove(&id);
        } else {
            snap.revoked_sudo_users.insert(id);
            snap.sudo_users.remove(&id);
        }
    }
    if let Ok(arr) = doc.get_array("thread_ids") {
        let tids: Vec<i64> = arr
            .iter()
            .filter_map(|v| v.as_i64().or_else(|| v.as_i32().map(i64::from)))
            .collect();
        if !tids.is_empty() {
            snap.thread_ids.insert(id, tids);
        }
    }
}

/// Build the MongoDB aggregation pipeline matching Python's `DbManager.update_user_data`,
/// stripping binary fields from `data` while preserving any existing stored values.
#[must_use]
pub fn build_user_data_pipeline(mut data: Document) -> Vec<Document> {
    for key in ["THUMBNAIL", "RCLONE_CONFIG", "TOKEN_PICKLE"] {
        data.remove(key);
    }
    vec![doc! {
        "$replaceRoot": {
            "newRoot": {
                "$mergeObjects": [
                    data,
                    {
                        "$arrayToObject": {
                            "$filter": {
                                "input": { "$objectToArray": "$$ROOT" },
                                "as": "field",
                                "cond": {
                                    "$in": [
                                        "$$field.k",
                                        ["THUMBNAIL", "RCLONE_CONFIG", "TOKEN_PICKLE"],
                                    ]
                                }
                            }
                        }
                    }
                ]
            }
        }
    }]
}

impl MongoDatabase {
    /// Update a user's document while preserving binary fields (`THUMBNAIL`, `RCLONE_CONFIG`, `TOKEN_PICKLE`),
    /// matching Python's aggregation pipeline in `DbManager.update_user_data`.
    pub async fn update_user_data(&self, user_id: i64, data: Document) -> Result<(), BotError> {
        let pipeline = build_user_data_pipeline(data);
        self.db()
            .collection::<Document>("users")
            .update_one(doc! { "_id": user_id }, pipeline)
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_user_data failed", &e))?;
        Ok(())
    }

    /// Set a single boolean flag (e.g. `"AUTH"` or `"SUDO"`) on `users._id = user_id`.
    pub async fn set_user_flag(
        &self,
        user_id: i64,
        key: &str,
        value: bool,
    ) -> Result<(), BotError> {
        self.db()
            .collection::<Document>("users")
            .update_one(doc! { "_id": user_id }, doc! { "$set": { key: value } })
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("set_user_flag failed", &e))?;
        Ok(())
    }

    /// Store or remove a binary document (`THUMBNAIL`, `RCLONE_CONFIG`, `TOKEN_PICKLE`) for `user_id`.
    pub async fn update_user_doc(
        &self,
        user_id: i64,
        key: &str,
        bytes: Option<Vec<u8>>,
    ) -> Result<(), BotError> {
        let update = match bytes {
            Some(data) => doc! {
                "$set": {
                    key: Bson::Binary(mongodb::bson::Binary {
                        subtype: BinarySubtype::Generic,
                        bytes: data,
                    })
                }
            },
            None => doc! { "$unset": { key: "" } },
        };
        self.db()
            .collection::<Document>("users")
            .update_one(doc! { "_id": user_id }, update)
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_user_doc failed", &e))?;
        Ok(())
    }

    /// Set `AUTH` and optional `thread_ids` on `users._id = user_id` (matching `chat_permission.py`).
    pub async fn set_auth_threads(
        &self,
        user_id: i64,
        auth: bool,
        thread_ids: Option<&[i64]>,
    ) -> Result<(), BotError> {
        let mut set_doc = doc! { "AUTH": auth };
        if let Some(tids) = thread_ids {
            set_doc.insert(
                "thread_ids",
                tids.iter().copied().map(Bson::Int64).collect::<Vec<_>>(),
            );
        }
        self.db()
            .collection::<Document>("users")
            .update_one(doc! { "_id": user_id }, doc! { "$set": set_doc })
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("set_auth_threads failed", &e))?;
        Ok(())
    }

    /// Load a single user document from `users` for `/usetting`.
    pub async fn load_user_doc(&self, user_id: i64) -> Result<Option<Document>, BotError> {
        self.db()
            .collection::<Document>("users")
            .find_one(doc! { "_id": user_id })
            .await
            .map_err(|e| self.redact("load_user_doc failed", &e))
    }

    /// Scan `users` collection and extract `AUTH`, `SUDO`, and `thread_ids`.
    pub async fn load_user_access(&self) -> Result<UserAccessSnapshot, BotError> {
        let mut cursor = self
            .db()
            .collection::<Document>("users")
            .find(doc! {})
            .await
            .map_err(|e| self.redact("load_user_access failed", &e))?;

        let mut snap = UserAccessSnapshot::default();
        while let Some(doc) = cursor
            .try_next()
            .await
            .map_err(|e| self.redact("load_user_access cursor error", &e))?
        {
            parse_user_access_doc(&doc, &mut snap);
        }
        Ok(snap)
    }

    /// Load all user documents for `/users` or `/usetting`.
    pub async fn list_users(&self) -> Result<Vec<Document>, BotError> {
        let mut cursor = self
            .db()
            .collection::<Document>("users")
            .find(doc! {})
            .await
            .map_err(|e| self.redact("list_users failed", &e))?;
        let mut out = Vec::new();
        while let Some(doc) = cursor
            .try_next()
            .await
            .map_err(|e| self.redact("list_users cursor error", &e))?
        {
            out.push(doc);
        }
        Ok(out)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn user_data_pipeline_strips_binary_keys_from_incoming_doc() {
        let input = doc! {
            "AUTH": true,
            "THUMBNAIL": "overwrite",
            "RCLONE_CONFIG": "overwrite",
            "TOKEN_PICKLE": "overwrite",
        };
        let pipeline = build_user_data_pipeline(input);
        assert_eq!(pipeline.len(), 1);
        let merged = pipeline[0]
            .get_document("$replaceRoot")
            .unwrap()
            .get_document("newRoot")
            .unwrap()
            .get_array("$mergeObjects")
            .unwrap();
        let data_doc = merged[0].as_document().unwrap();
        assert!(data_doc.get_bool("AUTH").unwrap());
        assert!(!data_doc.contains_key("THUMBNAIL"));
        assert!(!data_doc.contains_key("RCLONE_CONFIG"));
        assert!(!data_doc.contains_key("TOKEN_PICKLE"));
    }

    #[test]
    fn parses_auth_sudo_revocations_and_thread_ids() {
        let mut snap = UserAccessSnapshot::default();
        parse_user_access_doc(
            &doc! { "_id": -1001_i64, "AUTH": true, "thread_ids": [12_i64, 34_i32] },
            &mut snap,
        );
        parse_user_access_doc(
            &doc! { "_id": 42_i32, "AUTH": false, "SUDO": true },
            &mut snap,
        );
        parse_user_access_doc(&doc! { "_id": 99_i64, "SUDO": false }, &mut snap);

        assert!(snap.authorized_chats.contains(&-1001));
        assert_eq!(snap.thread_ids.get(&-1001), Some(&vec![12, 34]));
        assert!(snap.revoked_chats.contains(&42));
        assert!(snap.sudo_users.contains(&42));
        assert!(snap.revoked_sudo_users.contains(&99));
    }
}

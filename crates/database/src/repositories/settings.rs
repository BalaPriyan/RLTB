//! Settings repositories matching `settings.{config,deployConfig,files,aria2c,qbittorrent,nzb}`.

use mltb_core::BotError;
use mongodb::bson::{Bson, Document, doc, spec::BinarySubtype};
use mongodb::options::{ReplaceOptions, UpdateOptions};

use crate::MongoDatabase;

/// Convert a filesystem path to Python's MongoDB field key (`.` replaced with `__`).
#[must_use]
pub fn private_file_db_key(path: &str) -> String {
    path.replace('.', "__")
}

/// Convert Python's MongoDB private-file field key back to a filename (`__` replaced with `.`).
#[must_use]
pub fn private_file_path_from_db_key(db_key: &str) -> String {
    db_key.replace("__", ".")
}

impl MongoDatabase {
    /// Merge `updates` into `settings.config` for `_id = bot_id` (matching `update_config`).
    pub async fn update_config(&self, updates: Document) -> Result<(), BotError> {
        self.db()
            .collection::<Document>("settings.config")
            .update_one(doc! { "_id": self.bot_id() }, doc! { "$set": updates })
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_config failed", &e))?;
        Ok(())
    }

    /// Load `settings.config` for `_id = bot_id`.
    pub async fn load_config(&self) -> Result<Option<Document>, BotError> {
        self.db()
            .collection::<Document>("settings.config")
            .find_one(doc! { "_id": self.bot_id() })
            .await
            .map_err(|e| self.redact("load_config failed", &e))
    }

    /// Load `settings.deployConfig` for `_id = bot_id`.
    pub async fn load_deploy_config(&self) -> Result<Option<Document>, BotError> {
        self.db()
            .collection::<Document>("settings.deployConfig")
            .find_one(doc! { "_id": self.bot_id() })
            .await
            .map_err(|e| self.redact("load_deploy_config failed", &e))
    }

    /// Load `settings.aria2c`, `settings.qbittorrent`, or `settings.nzb` for `_id = bot_id`.
    pub async fn load_engine_options(
        &self,
        sub_collection: &str,
    ) -> Result<Option<Document>, BotError> {
        let coll = format!("settings.{sub_collection}");
        self.db()
            .collection::<Document>(&coll)
            .find_one(doc! { "_id": self.bot_id() })
            .await
            .map_err(|e| self.redact("load_engine_options failed", &e))
    }

    /// Load all binary private files stored in `settings.files` for `_id = bot_id`.
    pub async fn load_private_files(&self) -> Result<Option<Document>, BotError> {
        self.db()
            .collection::<Document>("settings.files")
            .find_one(doc! { "_id": self.bot_id() })
            .await
            .map_err(|e| self.redact("load_private_files failed", &e))
    }

    /// Replace `settings.deployConfig` for `_id = bot_id` (matching `update_deploy_config`).
    pub async fn update_deploy_config(&self, config_doc: Document) -> Result<(), BotError> {
        let mut replacement = config_doc;
        replacement.insert("_id", self.bot_id());
        self.db()
            .collection::<Document>("settings.deployConfig")
            .replace_one(doc! { "_id": self.bot_id() }, replacement)
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_deploy_config failed", &e))?;
        Ok(())
    }

    /// Update a key inside `settings.aria2c` or `settings.qbittorrent`.
    pub async fn update_engine_option(
        &self,
        sub_collection: &str,
        key: &str,
        value: Bson,
    ) -> Result<(), BotError> {
        let coll = format!("settings.{sub_collection}");
        self.db()
            .collection::<Document>(&coll)
            .update_one(
                doc! { "_id": self.bot_id() },
                doc! { "$set": { key: value } },
            )
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_engine_option failed", &e))?;
        Ok(())
    }

    /// Merge all qBittorrent options into `settings.qbittorrent` (matching `save_qbit_settings`).
    pub async fn save_qbit_settings(&self, qbit_options: Document) -> Result<(), BotError> {
        self.db()
            .collection::<Document>("settings.qbittorrent")
            .update_one(doc! { "_id": self.bot_id() }, doc! { "$set": qbit_options })
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("save_qbit_settings failed", &e))?;
        Ok(())
    }

    /// Replace `settings.nzb` with binary `SABnzbd__ini` (matching `update_nzb_config`).
    pub async fn update_nzb_config(&self, bytes: Vec<u8>) -> Result<(), BotError> {
        let replacement = doc! {
            "_id": self.bot_id(),
            "SABnzbd__ini": Bson::Binary(mongodb::bson::Binary {
                subtype: BinarySubtype::Generic,
                bytes,
            }),
        };
        self.db()
            .collection::<Document>("settings.nzb")
            .replace_one(doc! { "_id": self.bot_id() }, replacement)
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_nzb_config failed", &e))?;
        Ok(())
    }

    /// Store or remove a binary private file inside `settings.files` (`.` -> `__`).
    pub async fn update_private_file(
        &self,
        path: &str,
        bytes: Option<Vec<u8>>,
    ) -> Result<(), BotError> {
        let db_key = private_file_db_key(path);
        let update = match bytes {
            Some(data) => doc! {
                "$set": {
                    db_key: Bson::Binary(mongodb::bson::Binary {
                        subtype: BinarySubtype::Generic,
                        bytes: data,
                    })
                }
            },
            None => doc! { "$unset": { db_key: "" } },
        };
        self.db()
            .collection::<Document>("settings.files")
            .update_one(doc! { "_id": self.bot_id() }, update)
            .with_options(UpdateOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("update_private_file failed", &e))?;
        Ok(())
    }

    /// Persist the `/restart` marker message reference in MongoDB `settings.restart`.
    pub async fn save_restart_marker(
        &self,
        dialog_id: i64,
        auth_hash: i64,
        msg_id: i32,
    ) -> Result<(), BotError> {
        let replacement = doc! {
            "_id": self.bot_id(),
            "dialog_id": dialog_id,
            "auth_hash": auth_hash,
            "msg_id": msg_id,
        };
        self.db()
            .collection::<Document>("settings.restart")
            .replace_one(doc! { "_id": self.bot_id() }, replacement)
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await
            .map_err(|e| self.redact("save_restart_marker failed", &e))?;
        Ok(())
    }

    /// Atomically load and remove the `/restart` marker from MongoDB `settings.restart`.
    pub async fn take_restart_marker(&self) -> Result<Option<(i64, i64, i32)>, BotError> {
        let doc = self
            .db()
            .collection::<Document>("settings.restart")
            .find_one_and_delete(doc! { "_id": self.bot_id() })
            .await
            .map_err(|e| self.redact("take_restart_marker failed", &e))?;
        Ok(doc.and_then(|d| {
            let dialog_id = d.get_i64("dialog_id").ok()?;
            let auth_hash = d.get_i64("auth_hash").ok()?;
            let msg_id = d.get_i32("msg_id").ok()?;
            Some((dialog_id, auth_hash, msg_id))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_decodes_private_file_keys_like_python() {
        assert_eq!(private_file_db_key("config.py"), "config__py");
        assert_eq!(private_file_db_key("rclone.conf"), "rclone__conf");
        assert_eq!(private_file_path_from_db_key("config__py"), "config.py");
        assert_eq!(private_file_path_from_db_key("rclone__conf"), "rclone.conf");
        assert_eq!(private_file_path_from_db_key("config__py"), "config.py");
        assert_eq!(private_file_path_from_db_key("rclone__conf"), "rclone.conf");
    }
}

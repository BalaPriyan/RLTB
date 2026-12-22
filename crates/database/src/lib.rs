//! MongoDB persistence layer matching the Python reference `DbManager`
//! (`bot/helper/ext_utils/db_handler.py`) for 100% schema compatibility.

pub mod connection;
pub mod repositories;

pub use connection::{MongoDatabase, bot_id_from_token};
pub use mongodb::bson;
pub use repositories::tasks::IncompleteTaskRow;
pub use repositories::users::UserAccessSnapshot;

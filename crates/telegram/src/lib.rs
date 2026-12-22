//! Native Telegram MTProto client and session management using `grammers`.

pub mod bot_client;
pub mod flood_wait;
pub mod html;
pub mod keyboards;
pub mod messages;
pub mod session;

pub use bot_client::{GrammersReplyTarget, extract_incoming};
pub use flood_wait::{flood_wait_delay, parse_flood_wait_secs, retry_on_flood_wait};
pub use html::{html_message, parse_html_entities};
pub use keyboards::{ButtonMaker, ButtonPosition};
pub use session::open_sqlite_session;

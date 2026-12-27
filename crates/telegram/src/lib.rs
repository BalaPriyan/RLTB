//! Native Telegram MTProto client and session management using `grammers`.

pub mod bot_client;
pub mod flood_wait;
pub mod html;
pub mod keyboards;
pub mod messages;
pub mod mtproto_pool;
pub mod parallel_dl;
pub mod session;
pub mod string_session;

pub use bot_client::{GrammersReplyTarget, extract_incoming};
pub use flood_wait::{flood_wait_delay, parse_flood_wait_secs, retry_on_flood_wait};
pub use html::{html_message, parse_html_entities};
pub use keyboards::{ButtonMaker, ButtonPosition};
pub use mtproto_pool::{
    MtprotoPoolConfig, PersistentMtprotoSockets, clone_session_data, export_session_data,
    is_retryable_transfer_error, sleep_or_cancel,
};
pub use parallel_dl::{
    DEFAULT_DOWNLOAD_CONNECTIONS, MAX_DOWNLOAD_CONNECTIONS, PARALLEL_DL_THRESHOLD,
    TgDownloadProgress, download_media_parallel,
};
pub use session::MongoSession;
pub use string_session::{
    DecodedUserSession, SessionFormat, build_user_memory_session, decode_user_session,
};

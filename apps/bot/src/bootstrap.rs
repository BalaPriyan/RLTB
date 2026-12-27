//! Startup initialization: config loading, MTProto session, bot sign-in,
//! shared `TaskManager`/`StatusUi`, `rdlp` client, and HTTP client.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use grammers_client::{Client, tl};
use grammers_mtsender::{SenderPool, SenderPoolFatHandle};
use grammers_session::updates::UpdatesLike;
use mltb_commands::BotContext;
use mltb_commands::help::HELP_META;
use mltb_config::Config;
use mltb_core::BotError;
use mltb_database::{MongoDatabase, bot_id_from_token, bson::doc};
use mltb_downloader::rdlp::create_client as create_rdlp_client;
use mltb_scheduler::TaskManager;
use mltb_security::redact_error;
use mltb_telegram::MongoSession;
use tokio::sync::mpsc::Receiver;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::access_store::AccessStore;
use crate::admin::{create_download_http_client, create_http_client};
use crate::leech::LeechManager;
use crate::restart::{
    clean_downloads_on_boot, data_file_path, send_restart_and_incomplete_notifications,
};
use crate::rss::RssManager;
use crate::settings_store::{
    RuntimeSettings, SettingsStore, format_name_sub_rules, join_sorted_extensions,
};
use crate::status_ui::StatusUi;
use crate::transfer_opts::{DiskTracker, QueueLimits};
use crate::user_client::{UserSessionHandle, connect_user_session};
use crate::ytdl::YtdlManager;

/// Initialized runtime dependencies ready for the update loop.
pub struct Bootstrapped {
    pub client: Client,
    pub handle: SenderPoolFatHandle,
    pub updates: Receiver<UpdatesLike>,
    pub pool_task: JoinHandle<()>,
    pub user_session: Option<Arc<UserSessionHandle>>,
    pub ctx: Arc<BotContext>,
    pub access_store: Arc<AccessStore>,
    pub settings_store: Arc<SettingsStore>,
    pub rss: Arc<RssManager>,
    pub db: Option<Arc<MongoDatabase>>,
    pub restart_marker: PathBuf,
    pub status_ui: Arc<StatusUi>,
    pub leech: Arc<LeechManager>,
    pub ytdl: Arc<YtdlManager>,
    pub http: reqwest::Client,
    pub log_file: String,
    pub enable_shell: bool,
    pub web_port: u16,
    pub secrets: Arc<[String]>,
}

/// Build the non-secret MongoDB `settings.deployConfig` / `settings.config` document.
/// Secrets (`BOT_TOKEN`, `TELEGRAM_HASH`, `DATABASE_URL`) are intentionally excluded.
fn build_non_secret_config_doc(config: &Config) -> mltb_database::bson::Document {
    let mut excluded: Vec<String> = config.excluded_extensions.iter().cloned().collect();
    excluded.sort_unstable();
    let mut included: Vec<String> = config.included_extensions.iter().cloned().collect();
    included.sort_unstable();
    doc! {
        "CMD_SUFFIX": &config.cmd_suffix,
        "STATUS_LIMIT": i64::try_from(config.status_limit).unwrap_or(4),
        "STATUS_UPDATE_INTERVAL": i64::try_from(config.status_update_interval).unwrap_or(3),
        "LOG_FILE": &config.log_file,
        "AS_DOCUMENT": config.as_document,
        "LEECH_FILENAME_PREFIX": &config.leech_filename_prefix,
        "LEECH_DUMP_CHAT": config.leech_dump_chat,
        "LEECH_SPLIT_SIZE": i64::try_from(config.leech_split_size).unwrap_or(0),
        "EQUAL_SPLITS": config.equal_splits,
        "SPLIT_EXT_SUFFIX": config.split_ext_suffix,
        "EXCLUDED_EXTENSIONS": excluded.join(" "),
        "INCLUDED_EXTENSIONS": included.join(" "),
        "NAME_SUBSTITUTE": format_name_sub_rules(&config.name_substitute),
        "QUEUE_ALL": i64::try_from(config.queue_all).unwrap_or(0),
        "QUEUE_DOWNLOAD": i64::try_from(config.queue_download).unwrap_or(0),
        "QUEUE_UPLOAD": i64::try_from(config.queue_upload).unwrap_or(0),
        "BOT_MAX_TASKS": i64::try_from(config.bot_max_tasks).unwrap_or(0),
        "USER_MAX_TASKS": i64::try_from(config.user_max_tasks).unwrap_or(0),
        "UPLOAD_CONNECTIONS": i64::try_from(config.upload_connections).unwrap_or(4),
        "DOWNLOAD_CONNECTIONS": i64::try_from(config.download_connections).unwrap_or(6),
        "HTTP_CONNECTIONS": i64::try_from(config.http_connections).unwrap_or(8),
        "TORRENT_METADATA_TIMEOUT": i64::try_from(config.torrent_metadata_timeout).unwrap_or(120),
        "TORRENT_STALL_TIMEOUT": i64::try_from(config.torrent_stall_timeout).unwrap_or(300),
        "TORRENT_PEER_LIMIT": i64::try_from(config.torrent_peer_limit).unwrap_or(200),
        "TORRENT_REQUEST_WINDOW": i64::try_from(config.torrent_request_window).unwrap_or(512),
        "DATABASE_NAME": &config.database_name,
        "INCOMPLETE_TASK_NOTIFIER": config.incomplete_task_notifier,
        "RSS_DELAY": i64::try_from(config.rss_delay).unwrap_or(600),
        "RSS_CHAT": config.rss_chat,
    }
}

/// Apply non-secret runtime overrides from MongoDB `settings.config` when deploy config is unchanged.
fn apply_db_config_overrides(config: &mut Config, doc: &mltb_database::bson::Document) {
    if let Ok(v) = doc.get_str("CMD_SUFFIX") {
        config.cmd_suffix = v.to_owned();
    }
    if let Ok(v) = doc.get_i64("STATUS_LIMIT")
        && let Ok(n) = usize::try_from(v)
    {
        config.status_limit = n.clamp(1, 20);
    }
    if let Ok(v) = doc.get_i64("STATUS_UPDATE_INTERVAL")
        && let Ok(n) = u64::try_from(v)
    {
        config.status_update_interval = n.clamp(1, 60);
    }
    if let Ok(v) = doc.get_bool("AS_DOCUMENT") {
        config.as_document = v;
    }
    if let Ok(v) = doc.get_str("LEECH_FILENAME_PREFIX") {
        config.leech_filename_prefix = v.to_owned();
    }
    if let Ok(v) = doc.get_i64("LEECH_DUMP_CHAT") {
        config.leech_dump_chat = v;
    }
    if let Ok(v) = doc.get_i64("LEECH_SPLIT_SIZE")
        && let Ok(n) = u64::try_from(v)
    {
        config.leech_split_size = n;
    }
    if let Ok(v) = doc.get_bool("EQUAL_SPLITS") {
        config.equal_splits = v;
    }
    if let Ok(v) = doc.get_bool("SPLIT_EXT_SUFFIX") {
        config.split_ext_suffix = v;
    }
    if let Ok(v) = doc.get_str("EXCLUDED_EXTENSIONS") {
        config.excluded_extensions = mltb_config::environment::parse_extensions(v);
    }
    if let Ok(v) = doc.get_str("INCLUDED_EXTENSIONS") {
        config.included_extensions = mltb_config::environment::parse_extensions(v);
    }
    if let Ok(v) = doc.get_str("NAME_SUBSTITUTE") {
        config.name_substitute = mltb_config::environment::parse_name_substitutions(v);
    }
    if let Ok(v) = doc.get_i64("QUEUE_ALL")
        && let Ok(n) = usize::try_from(v)
    {
        config.queue_all = n;
    }
    if let Ok(v) = doc.get_i64("QUEUE_DOWNLOAD")
        && let Ok(n) = usize::try_from(v)
    {
        config.queue_download = n;
    }
    if let Ok(v) = doc.get_i64("QUEUE_UPLOAD")
        && let Ok(n) = usize::try_from(v)
    {
        config.queue_upload = n;
    }
    if let Ok(v) = doc.get_i64("BOT_MAX_TASKS")
        && let Ok(n) = usize::try_from(v)
    {
        config.bot_max_tasks = n;
    }
    if let Ok(v) = doc.get_i64("USER_MAX_TASKS")
        && let Ok(n) = usize::try_from(v)
    {
        config.user_max_tasks = n;
    }
    if let Ok(v) = doc.get_i64("UPLOAD_CONNECTIONS")
        && let Ok(n) = usize::try_from(v)
    {
        config.upload_connections =
            n.clamp(1, mltb_uploader::parallel_mtproto::MAX_UPLOAD_CONNECTIONS);
    }
    if let Ok(v) = doc.get_i64("DOWNLOAD_CONNECTIONS")
        && let Ok(n) = usize::try_from(v)
    {
        config.download_connections = n.clamp(1, mltb_telegram::MAX_DOWNLOAD_CONNECTIONS);
    }
    if let Ok(v) = doc.get_i64("HTTP_CONNECTIONS")
        && let Ok(n) = usize::try_from(v)
    {
        config.http_connections = n.clamp(1, 16);
    }
    if let Ok(v) = doc.get_i64("TORRENT_METADATA_TIMEOUT")
        && let Ok(n) = u64::try_from(v)
    {
        config.torrent_metadata_timeout = mltb_config::normalize_torrent_metadata_timeout(n);
    }
    if let Ok(v) = doc.get_i64("TORRENT_STALL_TIMEOUT")
        && let Ok(n) = u64::try_from(v)
    {
        config.torrent_stall_timeout = mltb_config::normalize_torrent_stall_timeout(n);
    }
    if let Ok(v) = doc.get_i64("TORRENT_PEER_LIMIT")
        && let Ok(n) = usize::try_from(v)
    {
        config.torrent_peer_limit = n.clamp(20, 500);
    }
    if let Ok(v) = doc.get_i64("TORRENT_REQUEST_WINDOW")
        && let Ok(n) = usize::try_from(v)
    {
        config.torrent_request_window = n.clamp(64, 1024);
    }
    if let Ok(v) = doc.get_bool("INCOMPLETE_TASK_NOTIFIER") {
        config.incomplete_task_notifier = v;
    }
    if let Ok(v) = doc.get_i64("RSS_DELAY")
        && let Ok(n) = u64::try_from(v)
    {
        config.rss_delay = n.clamp(60, 86_400);
    }
    if let Ok(v) = doc.get_i64("RSS_CHAT") {
        config.rss_chat = v;
    }
}

/// Sync `settings.deployConfig` and `settings.config` with MongoDB, matching Python's
/// `startup.py::load_settings` and `save_settings` (excluding secrets).
async fn sync_settings_with_db(db: &MongoDatabase, config: &mut Config) {
    let deploy_doc = build_non_secret_config_doc(config);
    let mut old_deploy = match db.load_deploy_config().await {
        Ok(d) => d,
        Err(err) => {
            warn!(error = %err, "failed to load settings.deployConfig from MongoDB");
            None
        }
    };
    if let Some(ref mut d) = old_deploy {
        d.remove("_id");
    }

    match old_deploy {
        None => {
            if let Err(err) = db.update_deploy_config(deploy_doc.clone()).await {
                warn!(error = %err, "failed to initialize settings.deployConfig");
            }
        }
        Some(prev) if prev != deploy_doc => {
            info!("Replacing existing deploy config in MongoDB");
            if let Err(err) = db.update_deploy_config(deploy_doc.clone()).await {
                warn!(error = %err, "failed to replace settings.deployConfig");
            }
        }
        Some(_) => match db.load_config().await {
            Ok(Some(saved)) => {
                apply_db_config_overrides(config, &saved);
                info!("Loaded non-secret config overrides from MongoDB settings.config");
            }
            Ok(None) => {}
            Err(err) => warn!(error = %err, "failed to load settings.config from MongoDB"),
        },
    }

    let current_doc = build_non_secret_config_doc(config);
    if let Err(err) = db.update_config(current_doc).await {
        warn!(error = %err, "failed to sync settings.config to MongoDB");
    }

    // Restore binary private files from `settings.files` (matching Python `startup.py`).
    if let Ok(Some(files_doc)) = db.load_private_files().await {
        let dir = PathBuf::from("private_files");
        let _ = tokio::fs::create_dir_all(&dir).await;
        for (k, v) in files_doc {
            if k == "_id" {
                continue;
            }
            let decoded = mltb_database::repositories::settings::private_file_path_from_db_key(&k);
            let Some(safe_name) = crate::settings_store::sanitize_private_filename(&decoded) else {
                continue;
            };
            if let mltb_database::bson::Bson::Binary(bin) = v
                && let Err(err) = tokio::fs::write(dir.join(&safe_name), &bin.bytes).await
            {
                warn!(file = %safe_name, error = %err, "failed to restore private file from MongoDB");
            }
        }
    }
}

/// Load configuration, connect `SenderPool`, sign in if needed, and build runtime services.
pub async fn initialize() -> Result<Bootstrapped, BotError> {
    let mut config = Config::from_env()?;
    let has_user_session = config.has_user_session();
    let mut secret_list = vec![
        config.bot_token.clone(),
        config.telegram_hash.clone(),
        config.database_url.clone(),
    ];
    if has_user_session {
        secret_list.push(config.user_session_string.clone());
    }
    let secrets: Arc<[String]> = Arc::from(secret_list);

    let db_bot_id = bot_id_from_token(&config.bot_token);
    let db = Arc::new(
        MongoDatabase::connect(
            &config.database_url,
            &config.database_name,
            db_bot_id,
            Arc::clone(&secrets),
        )
        .await?,
    );
    sync_settings_with_db(&db, &mut config).await;

    let session = MongoSession::load(Arc::clone(&db)).await?;
    let SenderPool {
        runner,
        updates,
        handle,
    } = SenderPool::new(Arc::clone(&session), config.telegram_api);
    let client = Client::new(handle.clone());
    let pool_task = tokio::spawn(runner.run());

    if !client
        .is_authorized()
        .await
        .map_err(|e| BotError::MtProto(redact_error(&e, &secrets)))?
    {
        info!("Signing in via MTProto with BOT_TOKEN...");
        client
            .bot_sign_in(&config.bot_token, &config.telegram_hash)
            .await
            .map_err(|e| BotError::MtProto(redact_error(&e, &secrets)))?;
        info!("Signed in successfully.");
    }

    let me = client
        .get_me()
        .await
        .map_err(|e| BotError::MtProto(redact_error(&e, &secrets)))?;
    let bot_username = me.username().unwrap_or_default().to_owned();
    let bot_id = me.id().bot_api_dialog_id().unwrap_or(0);
    let user_session = connect_user_session(&config, &secrets).await;
    let user_premium_ready = user_session.as_ref().is_some_and(|u| u.is_premium);
    info!(
        bot_id,
        username = %bot_username,
        database = %config.database_name,
        status_interval_secs = config.status_update_interval,
        log_file = %config.log_file,
        user_session_connected = user_session.is_some(),
        user_premium = user_premium_ready,
        "Bot started (MTProto / grammers + MongoSession)! Waiting for commands (Ctrl+C to stop)..."
    );

    let db = Some(db);

    let access_path = data_file_path(&config.session_file, "access.json");
    let restart_marker = data_file_path(&config.session_file, ".restartmsg");
    clean_downloads_on_boot().await;
    send_restart_and_incomplete_notifications(
        &client,
        &restart_marker,
        db.as_deref(),
        config.incomplete_task_notifier,
        &secrets,
    )
    .await;

    let access_store = Arc::new(AccessStore::load(
        config.access.clone(),
        access_path,
        db.clone(),
    ));
    access_store.merge_from_db().await;
    let ctx = Arc::new(BotContext::new(
        config.access,
        bot_username.clone(),
        config.cmd_suffix.clone(),
    ));
    register_bot_commands(&client, &config.cmd_suffix, &secrets).await;
    let tasks = Arc::new(TaskManager::new());
    let status_ui = Arc::new(StatusUi::new(
        tasks,
        Instant::now(),
        Duration::from_secs(config.status_update_interval),
        config.status_limit,
        Arc::clone(&secrets),
    ));
    let rdlp_client = create_rdlp_client()?;
    let http = create_http_client()?;
    let initial_runtime = RuntimeSettings {
        status_update_interval: config.status_update_interval,
        status_limit: config.status_limit,
        as_document: config.as_document,
        leech_filename_prefix: config.leech_filename_prefix,
        leech_dump_chat: config.leech_dump_chat,
        leech_split_size: config.leech_split_size,
        equal_splits: config.equal_splits,
        split_ext_suffix: config.split_ext_suffix,
        excluded_extensions: join_sorted_extensions(&config.excluded_extensions),
        included_extensions: join_sorted_extensions(&config.included_extensions),
        name_substitute: format_name_sub_rules(&config.name_substitute),
        queue_all: config.queue_all,
        queue_download: config.queue_download,
        queue_upload: config.queue_upload,
        bot_max_tasks: config.bot_max_tasks,
        user_max_tasks: config.user_max_tasks,
        upload_connections: config.upload_connections,
        download_connections: config.download_connections,
        http_connections: config.http_connections,
        torrent_metadata_timeout: config.torrent_metadata_timeout,
        torrent_stall_timeout: config.torrent_stall_timeout,
        torrent_peer_limit: config.torrent_peer_limit,
        torrent_request_window: config.torrent_request_window,
        incomplete_task_notifier: config.incomplete_task_notifier,
        rss_delay: config.rss_delay,
        rss_chat: config.rss_chat,
    };
    let settings_store = Arc::new(SettingsStore::new(
        initial_runtime,
        db.clone(),
        Arc::clone(&status_ui),
        Arc::clone(&secrets),
    ));
    settings_store.set_bot_username(bot_username).await;
    settings_store.set_has_user_session(user_premium_ready);
    settings_store.set_user_session(user_session.clone()).await;
    let bot_upload_conns = config
        .upload_connections
        .clamp(1, mltb_uploader::parallel_mtproto::MAX_UPLOAD_CONNECTIONS);
    let bot_upload_pool = mltb_uploader::parallel_mtproto::export_upload_session_data(&*session)
        .map(
            |session_data| mltb_uploader::parallel_mtproto::UploadPoolConfig {
                api_id: config.telegram_api,
                session_data,
                connections: bot_upload_conns,
            },
        );
    settings_store.set_bot_upload_pool(bot_upload_pool).await;
    settings_store
        .set_session(config.telegram_api, session)
        .await;
    settings_store.load_users_from_db().await;
    let rss = Arc::new(RssManager::new(
        db.clone(),
        http.clone(),
        Arc::clone(&settings_store),
        Arc::clone(&secrets),
    ));
    rss.load_from_db().await;
    let queues = QueueLimits::new(config.queue_all, config.queue_download, config.queue_upload);
    let disk_tracker = Arc::new(DiskTracker::new());
    settings_store.set_queues(queues.clone()).await;
    settings_store
        .set_task_limits(config.user_max_tasks, config.bot_max_tasks)
        .await;
    let download_http = create_download_http_client()?;
    let leech = Arc::new(LeechManager::new(
        download_http,
        Arc::clone(&status_ui),
        Arc::clone(&settings_store),
        queues.clone(),
        Arc::clone(&disk_tracker),
        db.clone(),
        user_session.clone(),
        Arc::clone(&secrets),
    ));
    let torrent_engine = leech.torrent_engine();
    torrent_engine.set_timeouts(
        config.torrent_metadata_timeout,
        config.torrent_stall_timeout,
    );
    settings_store.set_torrent_engine(torrent_engine).await;
    let ytdl = Arc::new(YtdlManager::new(
        rdlp_client,
        Arc::clone(&status_ui),
        Arc::clone(&settings_store),
        queues,
        disk_tracker,
        db.clone(),
        user_session.clone(),
        Arc::clone(&secrets),
    ));

    Ok(Bootstrapped {
        client,
        handle,
        updates,
        pool_task,
        user_session,
        ctx,
        access_store,
        settings_store,
        rss,
        db,
        restart_marker,
        status_ui,
        leech,
        ytdl,
        http,
        log_file: config.log_file,
        enable_shell: config.enable_shell,
        web_port: config.base_url_port,
        secrets,
    })
}

async fn register_bot_commands(client: &Client, cmd_suffix: &str, secrets: &[String]) {
    let commands: Vec<tl::enums::BotCommand> = HELP_META
        .iter()
        .map(|meta| {
            let cmd_name = format!("{}{cmd_suffix}", meta.name);
            let desc = if meta.aliases.is_empty() {
                meta.summary.to_owned()
            } else {
                let first = meta.aliases[0];
                format!("or /{first}{cmd_suffix} — {}", meta.summary)
            };
            tl::enums::BotCommand::Command(tl::types::BotCommand {
                ephemeral: false,
                command: cmd_name,
                description: desc,
            })
        })
        .collect();

    let req = tl::functions::bots::SetBotCommands {
        scope: tl::enums::BotCommandScope::Default,
        lang_code: String::new(),
        commands,
    };

    match client.invoke(&req).await {
        Ok(_) => info!(
            count = HELP_META.len(),
            "Bot commands menu registered with Telegram."
        ),
        Err(err) => {
            tracing::warn!(
                error = %redact_error(&err, secrets),
                "failed to register bot commands menu"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_config() -> Config {
        Config {
            telegram_api: 123,
            telegram_hash: "super_secret_hash".into(),
            bot_token: "7480227009:super_secret_token".into(),
            user_session_string: String::new(),
            session_file: "bot.session".into(),
            access: mltb_security::AccessPolicy::default(),
            cmd_suffix: String::new(),
            status_update_interval: 3,
            status_limit: 4,
            log_file: "log.txt".into(),
            as_document: false,
            leech_filename_prefix: String::new(),
            leech_dump_chat: 0,
            leech_split_size: 0,
            equal_splits: false,
            split_ext_suffix: false,
            excluded_extensions: std::collections::HashSet::new(),
            included_extensions: std::collections::HashSet::new(),
            name_substitute: Vec::new(),
            queue_all: 0,
            queue_download: 0,
            queue_upload: 0,
            user_max_tasks: 0,
            bot_max_tasks: 0,
            upload_connections: 4,
            download_connections: 6,
            http_connections: 8,
            torrent_metadata_timeout: 120,
            torrent_stall_timeout: 300,
            torrent_peer_limit: 200,
            torrent_request_window: 512,
            database_url: "mongodb+srv://secret_uri".into(),
            database_name: "mltb".into(),
            incomplete_task_notifier: false,
            rss_delay: 600,
            rss_chat: 0,
            enable_shell: false,
            base_url_port: 8080,
        }
    }

    #[test]
    fn non_secret_config_doc_excludes_credentials_and_overrides_apply() {
        let mut cfg = sample_config();
        let d = build_non_secret_config_doc(&cfg);
        assert!(!d.contains_key("BOT_TOKEN"));
        assert!(!d.contains_key("TELEGRAM_HASH"));
        assert!(!d.contains_key("DATABASE_URL"));
        assert_eq!(d.get_str("DATABASE_NAME").ok(), Some("mltb"));

        let overrides = doc! {
            "STATUS_LIMIT": 8_i64,
            "AS_DOCUMENT": true,
            "INCOMPLETE_TASK_NOTIFIER": true,
            "EXCLUDED_EXTENSIONS": "txt log",
            "INCLUDED_EXTENSIONS": "mp4 mkv",
            "NAME_SUBSTITUTE": "foo/bar/s",
            "UPLOAD_CONNECTIONS": 6_i64,
            "DOWNLOAD_CONNECTIONS": 8_i64,
            "HTTP_CONNECTIONS": 12_i64,
            "TORRENT_METADATA_TIMEOUT": 180_i64,
            "TORRENT_STALL_TIMEOUT": 420_i64,
            "TORRENT_PEER_LIMIT": 320_i64,
            "TORRENT_REQUEST_WINDOW": 768_i64,
            "BOT_TOKEN": "hijack",
        };
        apply_db_config_overrides(&mut cfg, &overrides);
        assert_eq!(cfg.status_limit, 8);
        assert!(cfg.as_document);
        assert!(cfg.incomplete_task_notifier);
        assert!(cfg.excluded_extensions.contains("txt"));
        assert!(cfg.excluded_extensions.contains("log"));
        assert!(cfg.included_extensions.contains("mp4"));
        assert!(cfg.included_extensions.contains("mkv"));
        assert_eq!(format_name_sub_rules(&cfg.name_substitute), "foo/bar/s");
        assert_eq!(cfg.upload_connections, 6);
        assert_eq!(cfg.download_connections, 8);
        assert_eq!(cfg.http_connections, 12);
        assert_eq!(cfg.torrent_metadata_timeout, 180);
        assert_eq!(cfg.torrent_stall_timeout, 420);
        assert_eq!(cfg.torrent_peer_limit, 320);
        assert_eq!(cfg.torrent_request_window, 768);

        let disable_overrides = doc! {
            "TORRENT_METADATA_TIMEOUT": 0_i64,
            "TORRENT_STALL_TIMEOUT": 0_i64,
        };
        apply_db_config_overrides(&mut cfg, &disable_overrides);
        assert_eq!(cfg.torrent_metadata_timeout, 0);
        assert_eq!(cfg.torrent_stall_timeout, 0);
        assert_eq!(cfg.bot_token, "7480227009:super_secret_token");
    }
}

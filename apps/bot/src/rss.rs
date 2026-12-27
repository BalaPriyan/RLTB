//! RSS 2.0 / Atom subscription manager and background poller backed by MongoDB
//! (`rss.<bot_id>`) matching Python's `bot/modules/rss.py` schema.
//!
//! Uses zero extra crates (`reqwest` + pure-`std` XML parser).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use grammers_client::Client;
use grammers_client::message::{Message as GrMessage, ReplyMarkup};
use grammers_client::update::CallbackQuery;
use grammers_session::types::{PeerAuth, PeerId, PeerRef};
use mltb_core::escape_html;
use mltb_database::{
    MongoDatabase,
    bson::{Bson, Document, doc},
};
use mltb_security::{AccessPolicy, redact_error};
use mltb_telegram::{ButtonMaker, ButtonPosition, html_message};
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::settings_store::{PendingKind, SettingsStore};

/// Maximum RSS/Atom feed response size (5 MiB) to prevent memory exhaustion.
const MAX_RSS_BYTES: usize = 5 * 1024 * 1024;

/// Parsed entry from an RSS 2.0 `<item>` or Atom `<entry>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedItem {
    pub title: String,
    pub link: String,
    pub guid: String,
}

/// Stored subscription matching Python's `rss.<bot_id>` nested document layout.
#[derive(Debug, Clone)]
pub struct RssSubscription {
    pub title: String,
    pub link: String,
    pub last_feed: String,
    pub last_name: String,
    pub paused: bool,
    pub inf: Vec<String>,
    pub exf: Vec<String>,
    pub chat_id: i64,
}

impl RssSubscription {
    fn to_doc(&self) -> Document {
        doc! {
            "link": &self.link,
            "last_feed": &self.last_feed,
            "last_name": &self.last_name,
            "paused": self.paused,
            "inf": self.inf.iter().cloned().map(Bson::String).collect::<Vec<_>>(),
            "exf": self.exf.iter().cloned().map(Bson::String).collect::<Vec<_>>(),
            "chat_id": self.chat_id,
        }
    }

    fn from_doc(title: String, doc: &Document) -> Option<Self> {
        let link = doc.get_str("link").ok()?.to_owned();
        let read_list = |k: &str| -> Vec<String> {
            doc.get_array(k)
                .ok()
                .map(|arr| {
                    arr.iter()
                        .filter_map(Bson::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default()
        };
        Some(Self {
            title,
            link,
            last_feed: doc.get_str("last_feed").unwrap_or("").to_owned(),
            last_name: doc.get_str("last_name").unwrap_or("").to_owned(),
            paused: doc.get_bool("paused").unwrap_or(false),
            inf: read_list("inf"),
            exf: read_list("exf"),
            chat_id: doc
                .get_i64("chat_id")
                .ok()
                .or_else(|| doc.get_i32("chat_id").ok().map(i64::from))
                .unwrap_or(0),
        })
    }

    /// Check whether a feed item title matches `-inf` (include) and `-exf` (exclude) filters.
    #[must_use]
    pub fn matches_filters(&self, title: &str) -> bool {
        let lower = title.to_ascii_lowercase();
        if !self.inf.is_empty()
            && !self
                .inf
                .iter()
                .any(|f| lower.contains(&f.to_ascii_lowercase()))
        {
            return false;
        }
        if self
            .exf
            .iter()
            .any(|f| lower.contains(&f.to_ascii_lowercase()))
        {
            return false;
        }
        true
    }
}

/// Shared RSS subscription manager and background monitor.
pub struct RssManager {
    feeds: RwLock<BTreeMap<i64, BTreeMap<String, RssSubscription>>>,
    db: Option<Arc<MongoDatabase>>,
    http: reqwest::Client,
    settings: Arc<SettingsStore>,
    secrets: Arc<[String]>,
}

impl RssManager {
    /// Construct a new RSS manager.
    pub fn new(
        db: Option<Arc<MongoDatabase>>,
        http: reqwest::Client,
        settings: Arc<SettingsStore>,
        secrets: Arc<[String]>,
    ) -> Self {
        Self {
            feeds: RwLock::new(BTreeMap::new()),
            db,
            http,
            settings,
            secrets,
        }
    }

    /// Load existing RSS subscriptions from MongoDB `rss.<bot_id>` on startup.
    pub async fn load_from_db(&self) {
        let Some(db) = &self.db else {
            return;
        };
        match db.rss_load_all().await {
            Ok(raw) => {
                let mut map = self.feeds.write().await;
                let mut total = 0usize;
                for (uid, user_doc) in raw {
                    let mut user_feeds = BTreeMap::new();
                    for (k, v) in user_doc {
                        if k == "_id" {
                            continue;
                        }
                        if let Some(sub_doc) = v.as_document()
                            && let Some(sub) = RssSubscription::from_doc(k.clone(), sub_doc)
                        {
                            user_feeds.insert(k, sub);
                            total += 1;
                        }
                    }
                    if !user_feeds.is_empty() {
                        map.insert(uid, user_feeds);
                    }
                }
                if total > 0 {
                    info!(count = total, "Loaded RSS subscriptions from MongoDB.");
                }
            }
            Err(err) => warn!(error = %err, "failed to load RSS subscriptions from MongoDB"),
        }
    }

    async fn persist_user(&self, user_id: i64, user_feeds: &BTreeMap<String, RssSubscription>) {
        let Some(db) = &self.db else {
            return;
        };
        if user_feeds.is_empty() {
            if let Err(err) = db.rss_delete(user_id).await {
                warn!(user_id, error = %err, "failed to delete RSS doc from MongoDB");
            }
            return;
        }
        let mut doc = Document::new();
        for (title, sub) in user_feeds {
            doc.insert(title.clone(), sub.to_doc());
        }
        if let Err(err) = db.rss_update(user_id, doc).await {
            warn!(user_id, error = %err, "failed to save RSS doc to MongoDB");
        }
    }

    /// Subscribe `user_id` to a feed parsed from `<Title> <URL> [-inf a|b] [-exf c|d]`.
    pub async fn subscribe(&self, user_id: i64, chat_id: i64, raw: &str) -> Result<String, String> {
        let (title, url, inf, exf) = parse_subscribe_input(raw)?;
        let items = self.fetch_feed(&url).await?;
        let (last_feed, last_name) = items
            .first()
            .map(|i| (i.link.clone(), i.title.clone()))
            .unwrap_or_default();
        let sub = RssSubscription {
            title: title.clone(),
            link: url,
            last_feed,
            last_name,
            paused: false,
            inf,
            exf,
            chat_id,
        };
        let mut map = self.feeds.write().await;
        let user_feeds = map.entry(user_id).or_default();
        user_feeds.insert(title.clone(), sub);
        let snap = user_feeds.clone();
        drop(map);
        self.persist_user(user_id, &snap).await;
        let count_s = items.len().to_string();
        Ok(mltb_core::ui().render(
            "rss.subscribed",
            &[("title", &escape_html(&title)), ("count", &count_s)],
        ))
    }

    /// Fetch and parse an RSS 2.0 or Atom feed URL (SSRF-guarded, 5 MiB streaming cap).
    pub async fn fetch_feed(&self, url: &str) -> Result<Vec<FeedItem>, String> {
        let lower = url.to_ascii_lowercase();
        if !(lower.starts_with("http://") || lower.starts_with("https://")) {
            return Err("Feed URL must start with http:// or https://".to_owned());
        }
        let allow_private = mltb_security::allow_private_urls_from_env();
        mltb_security::ensure_public_url(url, 80, allow_private).await?;
        let mut resp = self
            .http
            .get(url)
            .timeout(Duration::from_secs(20))
            .send()
            .await
            .map_err(|e| redact_error(&e, &self.secrets))?;
        mltb_security::ensure_public_url(resp.url().as_str(), 80, allow_private).await?;
        if !resp.status().is_success() {
            return Err(format!("HTTP {}", resp.status()));
        }
        if let Some(len) = resp.content_length()
            && len > u64::try_from(MAX_RSS_BYTES).unwrap_or(u64::MAX)
        {
            return Err(format!(
                "RSS feed exceeds {MAX_RSS_BYTES} byte safety limit"
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| redact_error(&e, &self.secrets))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_RSS_BYTES {
                return Err(format!(
                    "RSS feed exceeds {MAX_RSS_BYTES} byte safety limit"
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let body = String::from_utf8_lossy(&bytes);
        Ok(parse_feed_items(&body))
    }

    /// Handle `/rss` command opening the interactive RSS management menu.
    pub async fn handle_rss_cmd(&self, message: &GrMessage, access: &AccessPolicy) {
        let Some(uid) = message.sender_id().and_then(|id| id.bot_api_dialog_id()) else {
            return;
        };
        let is_sudo = access.can_admin(Some(uid));
        let count = self.feeds.read().await.get(&uid).map_or(0, BTreeMap::len);
        let (delay, rss_chat) = self.settings.rss_config().await;
        let (text, markup) = Self::build_menu(uid, count, delay, rss_chat, is_sudo);
        let _ = message
            .reply(html_message(&text).reply_markup(markup))
            .await;
    }

    fn build_menu(
        uid: i64,
        count: usize,
        delay: u64,
        rss_chat: i64,
        is_sudo: bool,
    ) -> (String, ReplyMarkup) {
        let count_s = count.to_string();
        let delay_s = delay.to_string();
        let chat_s = rss_chat.to_string();
        let text = mltb_core::ui().render(
            "rss.menu_header",
            &[
                ("count", &count_s),
                ("delay", &delay_s),
                ("rss_chat", &chat_s),
            ],
        );
        let mut bm = ButtonMaker::new();
        bm.data_button("Subscribe", format!("rsf:sub:{uid}"), ButtonPosition::Body);
        bm.data_button("List", format!("rsf:lst:{uid}"), ButtonPosition::Body);
        bm.data_button("Pause All", format!("rsf:pa:{uid}"), ButtonPosition::Body);
        bm.data_button("Resume All", format!("rsf:re:{uid}"), ButtonPosition::Body);
        bm.data_button("Delete All", format!("rsf:da:{uid}"), ButtonPosition::Body);
        if is_sudo {
            bm.data_button("Clear All", format!("rsf:tr:{uid}"), ButtonPosition::Body);
        }
        bm.data_button("Close", format!("rsf:cl:{uid}"), ButtonPosition::Footer);
        (text, bm.build_menu(2, 2, 2))
    }

    /// Handle `rsf:*` callback queries for `/rss`.
    pub async fn handle_rss_callback(
        &self,
        query: &CallbackQuery,
        parts: &[&str],
        access: &AccessPolicy,
    ) {
        let op = parts.get(1).copied().unwrap_or("");
        let owner_uid = parts
            .get(2)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        let clicker = query.sender_id().bot_api_dialog_id().unwrap_or(0);
        if clicker == 0 || clicker != owner_uid {
            let _ = query
                .answer()
                .alert(mltb_core::ui().get("common.not_yours"))
                .send()
                .await;
            return;
        }
        let chat_id = query.peer_id().bot_api_dialog_id().unwrap_or(0);
        let is_sudo = access.can_admin(Some(clicker));

        match op {
            "cl" => {
                self.settings.clear_prompt(chat_id, clicker).await;
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
            }
            "sub" => {
                self.settings
                    .set_prompt(chat_id, clicker, PendingKind::RssSubscribe)
                    .await;
                let _ = query.answer().send().await;
                let prompt = mltb_core::ui().get("rss.subscribe_prompt");
                let mut bm = ButtonMaker::new();
                bm.data_button(
                    mltb_core::ui().get("buttons.cancel"),
                    format!("rsf:cx:{clicker}"),
                    ButtonPosition::Body,
                );
                let _ = query
                    .answer()
                    .reply(html_message(prompt).reply_markup(bm.build_menu(1, 1, 1)))
                    .await;
            }
            "cx" => {
                self.settings.clear_prompt(chat_id, clicker).await;
                let _ = query.answer().send().await;
                if let Ok(msg) = query.load_message().await {
                    let _ = msg.delete().await;
                }
            }
            "lst" => {
                let _ = query.answer().send().await;
                let list_opt = self.feeds.read().await.get(&clicker).cloned();
                let Some(user_feeds) = list_opt.filter(|m| !m.is_empty()) else {
                    let _ = query
                        .answer()
                        .reply(html_message(mltb_core::ui().get("rss.empty")))
                        .await;
                    return;
                };
                let mut text = mltb_core::ui().get("rss.list_header").to_owned();
                let mut bm = ButtonMaker::new();
                for (idx, (title, sub)) in user_feeds.iter().enumerate() {
                    let fkey = feed_key(title);
                    let st = if sub.paused { "Paused" } else { "Active" };
                    let tog_label = if sub.paused { "Resume" } else { "Pause" };
                    text.push_str(&format!(
                        "\n<b>{}.</b> <code>{}</code> ({st})\n<code>{}</code>\n",
                        idx + 1,
                        escape_html(title),
                        escape_html(&sub.link),
                    ));
                    bm.data_button(
                        format!("Get {}", truncate_label(title, 9)),
                        format!("rsf:get:{clicker}:{fkey}"),
                        ButtonPosition::Body,
                    );
                    bm.data_button(
                        format!("{tog_label} {}", truncate_label(title, 8)),
                        format!("rsf:tg:{clicker}:{fkey}"),
                        ButtonPosition::Body,
                    );
                    bm.data_button(
                        format!("Del {}", truncate_label(title, 9)),
                        format!("rsf:del:{clicker}:{fkey}"),
                        ButtonPosition::Body,
                    );
                }
                bm.data_button("Close", format!("rsf:cl:{clicker}"), ButtonPosition::Footer);
                let _ = query
                    .answer()
                    .reply(html_message(&text).reply_markup(bm.build_menu(3, 3, 2)))
                    .await;
            }
            "get" => {
                let fkey = parts.get(3).copied().unwrap_or("");
                let target = self.feeds.read().await.get(&clicker).and_then(|m| {
                    m.iter()
                        .find(|(k, _)| feed_key(k) == fkey)
                        .map(|(_, v)| v.clone())
                });
                let _ = query.answer().send().await;
                let Some(sub) = target else {
                    return;
                };
                match self.fetch_feed(&sub.link).await {
                    Ok(items) if !items.is_empty() => {
                        let mut out = mltb_core::ui()
                            .render("rss.latest_header", &[("title", &escape_html(&sub.title))]);
                        for (i, it) in items.iter().take(5).enumerate() {
                            let safe_title = escape_html(&it.title);
                            if is_safe_feed_link(&it.link) {
                                out.push_str(&format!(
                                    "\n{}. <a href=\"{}\">{safe_title}</a>",
                                    i + 1,
                                    escape_html(&it.link),
                                ));
                            } else {
                                out.push_str(&format!("\n{}. {safe_title}", i + 1));
                            }
                        }
                        let _ = query.answer().reply(html_message(&out)).await;
                    }
                    Ok(_) => {
                        let _ = query
                            .answer()
                            .reply(html_message(mltb_core::ui().get("rss.list_empty")))
                            .await;
                    }
                    Err(err) => {
                        let _ = query
                            .answer()
                            .reply(html_message(&format!("✕ {}", escape_html(&err))))
                            .await;
                    }
                }
            }
            "tg" => {
                let fkey = parts.get(3).copied().unwrap_or("");
                let mut map = self.feeds.write().await;
                let updated = if let Some(user_feeds) = map.get_mut(&clicker) {
                    let match_key = user_feeds.keys().find(|k| feed_key(k) == fkey).cloned();
                    match_key.and_then(|k| {
                        let sub = user_feeds.get_mut(&k)?;
                        sub.paused = !sub.paused;
                        let st = if sub.paused { "Paused" } else { "Resumed" };
                        Some((k, st, user_feeds.clone()))
                    })
                } else {
                    None
                };
                drop(map);
                if let Some((title, st, snap)) = updated {
                    self.persist_user(clicker, &snap).await;
                    let _ = query.answer().text(format!("{st} {title}")).send().await;
                } else {
                    let _ = query
                        .answer()
                        .alert(mltb_core::ui().get("rss.not_found"))
                        .send()
                        .await;
                }
            }
            "del" => {
                let fkey = parts.get(3).copied().unwrap_or("");
                let mut map = self.feeds.write().await;
                let removed = if let Some(user_feeds) = map.get_mut(&clicker) {
                    let match_key = user_feeds.keys().find(|k| feed_key(k) == fkey).cloned();
                    match_key.map(|k| {
                        user_feeds.remove(&k);
                        (k, user_feeds.clone())
                    })
                } else {
                    None
                };
                drop(map);
                if let Some((title, snap)) = removed {
                    self.persist_user(clicker, &snap).await;
                    let _ = query.answer().text(format!("Deleted {title}")).send().await;
                } else {
                    let _ = query
                        .answer()
                        .alert(mltb_core::ui().get("rss.already_deleted"))
                        .send()
                        .await;
                }
            }
            "pa" | "re" => {
                let pause = op == "pa";
                let mut map = self.feeds.write().await;
                let snap = if let Some(user_feeds) = map.get_mut(&clicker) {
                    for sub in user_feeds.values_mut() {
                        sub.paused = pause;
                    }
                    Some(user_feeds.clone())
                } else {
                    None
                };
                drop(map);
                if let Some(s) = snap {
                    self.persist_user(clicker, &s).await;
                }
                let _ = query
                    .answer()
                    .text(mltb_core::ui().get(if pause {
                        "rss.paused_all"
                    } else {
                        "rss.resumed_all"
                    }))
                    .send()
                    .await;
            }
            "da" => {
                self.feeds.write().await.remove(&clicker);
                self.persist_user(clicker, &BTreeMap::new()).await;
                let _ = query
                    .answer()
                    .text(mltb_core::ui().get("rss.deleted_all"))
                    .send()
                    .await;
            }
            "tr" if is_sudo => {
                self.feeds.write().await.clear();
                if let Some(db) = &self.db
                    && let Err(err) = db.trunc_table("rss").await
                {
                    warn!(error = %err, "failed to truncate rss collection in MongoDB");
                }
                let _ = query
                    .answer()
                    .text(mltb_core::ui().get("rss.truncated"))
                    .send()
                    .await;
            }
            _ => {
                let _ = query.answer().send().await;
            }
        }
    }

    /// Spawn the background RSS polling loop, stopping cleanly when `shutdown_rx` becomes `true`.
    pub fn spawn_monitor(
        self: Arc<Self>,
        client: Client,
        mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let rss_notify = self.settings.rss_notify();
        tokio::spawn(async move {
            let mut last_poll = Instant::now();
            loop {
                if *shutdown_rx.borrow() {
                    break;
                }
                let notified = rss_notify.notified();
                let (delay, _) = self.settings.rss_config().await;
                let remaining =
                    Duration::from_secs(delay.max(60)).saturating_sub(last_poll.elapsed());
                tokio::select! {
                    () = tokio::time::sleep(remaining) => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                        let (_, rss_chat) = self.settings.rss_config().await;
                        self.poll_once(&client, rss_chat).await;
                        last_poll = Instant::now();
                    }
                    () = notified => {}
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    }

    async fn poll_once(&self, client: &Client, default_chat: i64) {
        let snapshot: Vec<(i64, String, RssSubscription)> = {
            let map = self.feeds.read().await;
            let mut out = Vec::new();
            for (&uid, user_feeds) in map.iter() {
                for (title, sub) in user_feeds {
                    if !sub.paused {
                        out.push((uid, title.clone(), sub.clone()));
                    }
                }
            }
            out
        };
        for (uid, title, sub) in snapshot {
            let Ok(items) = self.fetch_feed(&sub.link).await else {
                continue;
            };
            let new_items = collect_new_items(&items, &sub);
            if new_items.is_empty() {
                continue;
            }
            let target_chat = if default_chat != 0 {
                default_chat
            } else {
                sub.chat_id
            };
            let peer = match self.settings.resolve_session_peer(target_chat).await {
                Some(p) => Some(p),
                None => PeerId::from_bot_api_dialog_id(target_chat).map(|id| PeerRef {
                    id,
                    auth: PeerAuth::default(),
                }),
            };
            // Deliver oldest-first and only advance the cursor to the last item that succeeded.
            let mut last_delivered: Option<&FeedItem> = None;
            if let Some(peer) = peer {
                for item in new_items.iter().rev() {
                    let text = format!(
                        "<b>RSS: {}</b>\n<a href=\"{}\">{}</a>",
                        escape_html(&title),
                        escape_html(&item.link),
                        escape_html(&item.title)
                    );
                    if let Err(err) = client.send_message(peer, html_message(&text)).await {
                        warn!(
                            target_chat,
                            error = %redact_error(&err, &self.secrets),
                            "failed to deliver RSS update; keeping cursor so unsent items retry"
                        );
                        break;
                    }
                    last_delivered = Some(item);
                }
            }
            if let Some(delivered) = last_delivered {
                let cursor_key = if delivered.guid.is_empty() {
                    &delivered.link
                } else {
                    &delivered.guid
                };
                let mut map = self.feeds.write().await;
                let snap = if let Some(user_feeds) = map.get_mut(&uid) {
                    if let Some(entry) = user_feeds.get_mut(&title) {
                        entry.last_feed = cursor_key.clone();
                        entry.last_name = delivered.title.clone();
                    }
                    Some(user_feeds.clone())
                } else {
                    None
                };
                drop(map);
                if let Some(s) = snap {
                    self.persist_user(uid, &s).await;
                }
            }
        }
    }
}

/// Collect unseen matching items (newest-first) stopping on `guid` or `link` match
/// — never stopping on duplicate titles alone.
#[must_use]
fn collect_new_items(items: &[FeedItem], sub: &RssSubscription) -> Vec<FeedItem> {
    let mut new_items = Vec::new();
    for item in items {
        let seen = !sub.last_feed.is_empty()
            && (item.link == sub.last_feed
                || (!item.guid.is_empty() && item.guid == sub.last_feed));
        if seen {
            break;
        }
        if sub.matches_filters(&item.title) {
            new_items.push(item.clone());
        }
    }
    new_items
}

/// Stable deterministic 8-hex-char FNV-1a ID for RSS callback payloads (< 64 bytes),
/// preventing button index shifts when another feed is deleted.
#[must_use]
fn feed_key(title: &str) -> String {
    let mut hash: u32 = 0x811c_9dc5;
    for b in title.as_bytes() {
        hash ^= u32::from(*b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    format!("{hash:08x}")
}

fn truncate_label(s: &str, max_chars: usize) -> String {
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= max_chars {
        s.to_owned()
    } else {
        chars.into_iter().take(max_chars).collect()
    }
}

fn parse_subscribe_input(raw: &str) -> Result<(String, String, Vec<String>, Vec<String>), String> {
    let tokens: Vec<&str> = raw.split_whitespace().collect();
    if tokens.len() < 2 {
        return Err("Usage: Title https://feed-url [-inf w1|w2] [-exf w3|w4]".to_owned());
    }
    let title = tokens[0].to_owned();
    let url = tokens[1].to_owned();
    let mut inf = Vec::new();
    let mut exf = Vec::new();
    let mut i = 2;
    while i + 1 < tokens.len() {
        match tokens[i] {
            "-inf" => {
                inf.extend(
                    tokens[i + 1]
                        .split('|')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                );
                i += 2;
            }
            "-exf" => {
                exf.extend(
                    tokens[i + 1]
                        .split('|')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                );
                i += 2;
            }
            _ => i += 1,
        }
    }
    Ok((title, url, inf, exf))
}

/// Zero-dependency parser for RSS 2.0 `<item>` and Atom `<entry>` feeds.
#[must_use]
pub fn parse_feed_items(xml: &str) -> Vec<FeedItem> {
    let mut items = Vec::new();
    for block in extract_blocks(xml, "item") {
        let title = unescape_xml(&extract_tag_text(block, "title").unwrap_or_default());
        let link = unescape_xml(&extract_tag_text(block, "link").unwrap_or_default());
        let guid = unescape_xml(&extract_tag_text(block, "guid").unwrap_or_else(|| link.clone()));
        if !title.is_empty() && !link.is_empty() {
            items.push(FeedItem { title, link, guid });
        }
    }
    if !items.is_empty() {
        return items;
    }
    for block in extract_blocks(xml, "entry") {
        let title = unescape_xml(&extract_tag_text(block, "title").unwrap_or_default());
        let link = extract_atom_link(block)
            .or_else(|| extract_tag_text(block, "link"))
            .map(|s| unescape_xml(&s))
            .unwrap_or_default();
        let guid = unescape_xml(&extract_tag_text(block, "id").unwrap_or_else(|| link.clone()));
        if !title.is_empty() && !link.is_empty() {
            items.push(FeedItem { title, link, guid });
        }
    }
    items
}

fn extract_blocks<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let open_prefix = format!("<{tag}");
    let close_tag = format!("</{tag}>");
    let mut blocks = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open_prefix) {
        let after_prefix = &rest[start + open_prefix.len()..];
        let boundary_ok = after_prefix
            .chars()
            .next()
            .is_some_and(|c| c == '>' || c.is_ascii_whitespace());
        if !boundary_ok {
            rest = after_prefix;
            continue;
        }
        let Some(gt) = after_prefix.find('>') else {
            break;
        };
        let content_start = &after_prefix[gt + 1..];
        let Some(end) = content_start.find(&close_tag) else {
            break;
        };
        blocks.push(&content_start[..end]);
        rest = &content_start[end + close_tag.len()..];
    }
    blocks
}

fn extract_tag_text(block: &str, tag: &str) -> Option<String> {
    let inner = extract_blocks(block, tag).into_iter().next()?;
    let trimmed = inner.trim();
    if let Some(stripped) = trimmed
        .strip_prefix("<![CDATA[")
        .and_then(|s| s.strip_suffix("]]>"))
    {
        return Some(stripped.trim().to_owned());
    }
    Some(trimmed.to_owned())
}

fn extract_atom_link(block: &str) -> Option<String> {
    let mut rest = block;
    while let Some(pos) = rest.find("<link") {
        let after = &rest[pos..];
        let Some(end) = after.find('>') else {
            break;
        };
        let tag_src = &after[..end];
        if let Some(hpos) = tag_src.find("href=\"") {
            let val = &tag_src[hpos + 6..];
            if let Some(quote) = val.find('"') {
                return Some(val[..quote].to_owned());
            }
        }
        if let Some(hpos) = tag_src.find("href='") {
            let val = &tag_src[hpos + 6..];
            if let Some(quote) = val.find('\'') {
                return Some(val[..quote].to_owned());
            }
        }
        rest = &after[end + 1..];
    }
    None
}

fn unescape_xml(s: &str) -> String {
    let basic = s
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'");
    decode_numeric_xml_entities(&basic)
}

fn decode_numeric_xml_entities(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find("&#") {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + 2..];
        if let Some(semi) = after.find(';') {
            let body = &after[..semi];
            let parsed =
                if let Some(hex) = body.strip_prefix('x').or_else(|| body.strip_prefix('X')) {
                    u32::from_str_radix(hex, 16).ok()
                } else {
                    body.parse::<u32>().ok()
                };
            if let Some(ch) = parsed.and_then(char::from_u32) {
                out.push(ch);
                rest = &after[semi + 1..];
                continue;
            }
        }
        out.push_str("&#");
        rest = after;
    }
    out.push_str(rest);
    out
}

/// Allow only safe clickable URL schemes in Telegram `<a href="...">` RSS links.
fn is_safe_feed_link(link: &str) -> bool {
    let lower = link.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://") || lower.starts_with("magnet:")
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn parses_rss2_and_cdata_items() {
        let xml = r#"
        <rss version="2.0"><channel>
          <item>
            <title><![CDATA[Rust 1.94 & Cargo]]></title>
            <link>https://example.com/1</link>
            <guid>g1</guid>
          </item>
          <item>
            <title>Second Post</title>
            <link>https://example.com/2</link>
          </item>
        </channel></rss>"#;
        let items = parse_feed_items(xml);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].title, "Rust 1.94 & Cargo");
        assert_eq!(items[0].link, "https://example.com/1");
        assert_eq!(items[0].guid, "g1");
        assert_eq!(items[1].guid, "https://example.com/2");
    }

    #[test]
    fn parses_atom_entries_with_href() {
        let xml = r#"
        <feed xmlns="http://www.w3.org/2005/Atom">
          <entry>
            <title>Release v1.0</title>
            <link rel="alternate" href="https://example.com/rel?a=1&amp;b=2"/>
            <id>tag:example.com,2026:1</id>
          </entry>
        </feed>"#;
        let items = parse_feed_items(xml);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title, "Release v1.0");
        assert_eq!(items[0].link, "https://example.com/rel?a=1&b=2");
    }

    #[test]
    fn matches_include_and_exclude_filters() {
        let sub = RssSubscription {
            title: "t".into(),
            link: "https://example.com/rss".into(),
            last_feed: String::new(),
            last_name: String::new(),
            paused: false,
            inf: vec!["1080p".into(), "720p".into()],
            exf: vec!["cam".into()],
            chat_id: 1,
        };
        assert!(sub.matches_filters("Movie.1080p.WEB"));
        assert!(!sub.matches_filters("Movie.1080p.CAM"));
        assert!(!sub.matches_filters("Movie.480p.WEB"));
    }

    #[test]
    fn collect_new_items_dedups_by_guid_or_link_not_title() {
        let sub = RssSubscription {
            title: "t".into(),
            link: "https://example.com/rss".into(),
            last_feed: "g1".into(),
            last_name: "Episode".into(),
            paused: false,
            inf: vec![],
            exf: vec![],
            chat_id: 1,
        };
        let items = vec![
            FeedItem {
                title: "Episode".into(), // Same title, newer guid/link: must be included!
                link: "https://example.com/2".into(),
                guid: "g2".into(),
            },
            FeedItem {
                title: "Episode".into(),
                link: "https://example.com/1".into(),
                guid: "g1".into(),
            },
            FeedItem {
                title: "Old".into(),
                link: "https://example.com/0".into(),
                guid: "g0".into(),
            },
        ];
        let got = collect_new_items(&items, &sub);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].guid, "g2");
    }

    #[test]
    fn parses_subscribe_input_flags() {
        let (title, url, inf, exf) =
            parse_subscribe_input("Shows https://ex.com/rss -inf 1080p|720p -exf cam|ts").unwrap();
        assert_eq!(title, "Shows");
        assert_eq!(url, "https://ex.com/rss");
        assert_eq!(inf, vec!["1080p", "720p"]);
        assert_eq!(exf, vec!["cam", "ts"]);
    }

    #[test]
    fn unescapes_numeric_xml_entities() {
        assert_eq!(
            unescape_xml("Bob&#39;s &#x201C;Show&#x201D;"),
            "Bob's “Show”"
        );
        assert_eq!(unescape_xml("keep &#bad; literal"), "keep &#bad; literal");
    }

    #[test]
    fn rejects_unsafe_feed_link_schemes() {
        assert!(is_safe_feed_link("https://example.com/item"));
        assert!(is_safe_feed_link("http://example.com/item"));
        assert!(is_safe_feed_link("magnet:?xt=urn:btih:abc"));
        assert!(!is_safe_feed_link("javascript:alert(1)"));
        assert!(!is_safe_feed_link("data:text/html,hi"));
        assert!(!is_safe_feed_link("file:///etc/passwd"));
    }
}

//! MongoDB-backed `grammers_session::Session` implementation (`sessions.<bot_id>`).
//!
//! Keeps an in-memory [`SessionData`] cache so synchronous `home_dc_id()` and
//! `dc_option()` calls stay cheap while every mutating operation persists to
//! MongoDB immediately. Replaces `SqliteSession` completely.

use std::net::{SocketAddrV4, SocketAddrV6};
use std::sync::{Arc, Mutex, MutexGuard};

use grammers_session::types::{
    ChannelKind, ChannelState, DcOption, PeerAuth, PeerId, PeerInfo, UpdateState, UpdatesState,
};
use grammers_session::{BoxFuture, Session, SessionData};
use mltb_core::BotError;
use mltb_database::MongoDatabase;
use mltb_database::bson::{Binary, Bson, Document, doc, spec::BinarySubtype};

const META_DOC_ID: &str = "meta";

/// Persistent MTProto session stored in MongoDB collection `sessions.<bot_id>`.
pub struct MongoSession {
    db: Arc<MongoDatabase>,
    data: Mutex<SessionData>,
}

impl MongoSession {
    /// Load existing MTProto session state from MongoDB (or initialize defaults).
    pub async fn load(db: Arc<MongoDatabase>) -> Result<Arc<Self>, BotError> {
        let docs = db.session_load_all().await?;
        let data = decode_session_docs(&docs);
        Ok(Arc::new(Self {
            db,
            data: Mutex::new(data),
        }))
    }

    fn lock_data(&self) -> Result<MutexGuard<'_, SessionData>, BotError> {
        self.data
            .lock()
            .map_err(|_| BotError::session("MongoSession cache lock poisoned"))
    }
}

fn meta_to_doc(home_dc: i32, state: &UpdatesState) -> Document {
    doc! {
        "home_dc": home_dc,
        "pts": state.pts,
        "qts": state.qts,
        "date": state.date,
        "seq": state.seq,
    }
}

fn dc_to_doc(dc: &DcOption) -> Document {
    let mut d = doc! {
        "id": dc.id,
        "ipv4": dc.ipv4.to_string(),
        "ipv6": dc.ipv6.to_string(),
    };
    if let Some(key) = dc.auth_key {
        d.insert(
            "auth_key",
            Bson::Binary(Binary {
                subtype: BinarySubtype::Generic,
                bytes: key.to_vec(),
            }),
        );
    }
    d
}

fn dc_from_doc(doc: &Document) -> Option<DcOption> {
    let id = doc.get_i32("id").ok()?;
    let ipv4: SocketAddrV4 = doc.get_str("ipv4").ok()?.parse().ok()?;
    let ipv6: SocketAddrV6 = doc.get_str("ipv6").ok()?.parse().ok()?;
    let auth_key = match doc.get("auth_key") {
        Some(Bson::Binary(bin)) if bin.bytes.len() == 256 => {
            let mut key = [0u8; 256];
            key.copy_from_slice(&bin.bytes);
            Some(key)
        }
        _ => None,
    };
    Some(DcOption {
        id,
        ipv4,
        ipv6,
        auth_key,
    })
}

fn channel_kind_to_str(kind: ChannelKind) -> &'static str {
    match kind {
        ChannelKind::Broadcast => "broadcast",
        ChannelKind::Megagroup => "megagroup",
        ChannelKind::Gigagroup => "gigagroup",
        ChannelKind::Community => "community",
    }
}

fn channel_kind_from_str(s: &str) -> Option<ChannelKind> {
    match s {
        "broadcast" => Some(ChannelKind::Broadcast),
        "megagroup" => Some(ChannelKind::Megagroup),
        "gigagroup" => Some(ChannelKind::Gigagroup),
        "community" => Some(ChannelKind::Community),
        _ => None,
    }
}

fn peer_doc_id(peer: PeerId) -> String {
    match peer.bot_api_dialog_id() {
        Some(id) => format!("peer:{id}"),
        None => "peer:self".to_owned(),
    }
}

fn peer_to_doc(peer: &PeerInfo) -> Document {
    match peer {
        PeerInfo::User {
            id,
            auth,
            bot,
            is_self,
        } => {
            let mut d = doc! { "kind": "user", "id": *id };
            if let Some(a) = auth {
                d.insert("auth", a.hash());
            }
            if let Some(b) = bot {
                d.insert("bot", *b);
            }
            if let Some(s) = is_self {
                d.insert("is_self", *s);
            }
            d
        }
        PeerInfo::Chat { id } => doc! { "kind": "chat", "id": *id },
        PeerInfo::Channel { id, auth, kind } => {
            let mut d = doc! { "kind": "channel", "id": *id };
            if let Some(a) = auth {
                d.insert("auth", a.hash());
            }
            if let Some(k) = kind {
                d.insert("channel_kind", channel_kind_to_str(*k));
            }
            d
        }
    }
}

fn peer_from_doc(doc: &Document) -> Option<PeerInfo> {
    let kind = doc.get_str("kind").ok()?;
    let id = doc
        .get_i64("id")
        .ok()
        .or_else(|| doc.get_i32("id").ok().map(i64::from))?;
    let auth = doc.get_i64("auth").ok().map(PeerAuth::from_hash);
    match kind {
        "user" => Some(PeerInfo::User {
            id,
            auth,
            bot: doc.get_bool("bot").ok(),
            is_self: doc.get_bool("is_self").ok(),
        }),
        "chat" => Some(PeerInfo::Chat { id }),
        "channel" => Some(PeerInfo::Channel {
            id,
            auth,
            kind: doc
                .get_str("channel_kind")
                .ok()
                .and_then(channel_kind_from_str),
        }),
        _ => None,
    }
}

fn decode_session_docs(docs: &[Document]) -> SessionData {
    let mut data = SessionData::default();
    let mut channels = Vec::new();
    for doc in docs {
        let Ok(id) = doc.get_str("_id") else {
            continue;
        };
        if id == META_DOC_ID {
            if let Ok(home_dc) = doc.get_i32("home_dc") {
                data.home_dc = home_dc;
            }
            if let Ok(pts) = doc.get_i32("pts") {
                data.updates_state.pts = pts;
            }
            if let Ok(qts) = doc.get_i32("qts") {
                data.updates_state.qts = qts;
            }
            if let Ok(date) = doc.get_i32("date") {
                data.updates_state.date = date;
            }
            if let Ok(seq) = doc.get_i32("seq") {
                data.updates_state.seq = seq;
            }
        } else if id.starts_with("dc:") {
            if let Some(dc) = dc_from_doc(doc) {
                data.dc_options.insert(dc.id, dc);
            }
        } else if id.starts_with("peer:") {
            if let Some(peer) = peer_from_doc(doc) {
                data.peer_infos.insert(peer.id(), peer);
            }
        } else if id.starts_with("ch:")
            && let Ok(ch_id) = doc.get_i64("id")
            && let Ok(pts) = doc.get_i32("pts")
        {
            channels.push(ChannelState { id: ch_id, pts });
        }
    }
    data.updates_state.channels = channels;
    data
}

impl Session for MongoSession {
    type Error = BotError;

    fn home_dc_id(&self) -> Result<i32, Self::Error> {
        Ok(self.lock_data()?.home_dc)
    }

    fn set_home_dc_id(&self, dc_id: i32) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let meta = {
                let mut data = self.lock_data()?;
                data.home_dc = dc_id;
                meta_to_doc(data.home_dc, &data.updates_state)
            };
            self.db.session_upsert(META_DOC_ID, meta).await
        })
    }

    fn dc_option(&self, dc_id: i32) -> Result<Option<DcOption>, Self::Error> {
        Ok(self.lock_data()?.dc_options.get(&dc_id).cloned())
    }

    fn set_dc_option(&self, dc_option: &DcOption) -> BoxFuture<'_, Result<(), Self::Error>> {
        let dc_option = dc_option.clone();
        Box::pin(async move {
            self.lock_data()?
                .dc_options
                .insert(dc_option.id, dc_option.clone());
            self.db
                .session_upsert(&format!("dc:{}", dc_option.id), dc_to_doc(&dc_option))
                .await
        })
    }

    fn peer(&self, peer: PeerId) -> BoxFuture<'_, Result<Option<PeerInfo>, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.peer_infos.get(&peer).cloned()) })
    }

    fn cache_peer(&self, peer: PeerInfo) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let (doc_id, merged_doc) = {
                let mut data = self.lock_data()?;
                let entry = data
                    .peer_infos
                    .entry(peer.id())
                    .or_insert_with(|| peer.clone());
                entry.extend_info(&peer);
                (peer_doc_id(entry.id()), peer_to_doc(entry))
            };
            self.db.session_upsert(&doc_id, merged_doc).await
        })
    }

    fn cache_peers(&self, peers: Vec<PeerInfo>) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let entries = {
                let mut data = self.lock_data()?;
                let mut batch = Vec::with_capacity(peers.len());
                for peer in peers {
                    let entry = data
                        .peer_infos
                        .entry(peer.id())
                        .or_insert_with(|| peer.clone());
                    entry.extend_info(&peer);
                    batch.push((peer_doc_id(entry.id()), peer_to_doc(entry)));
                }
                batch
            };
            self.db.session_upsert_many(entries).await
        })
    }

    fn updates_state(&self) -> BoxFuture<'_, Result<UpdatesState, Self::Error>> {
        Box::pin(async move { Ok(self.lock_data()?.updates_state.clone()) })
    }

    fn set_update_state(&self, update: UpdateState) -> BoxFuture<'_, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut entries = Vec::new();
            let mut prune_channels: Option<Vec<String>> = None;
            {
                let mut data = self.lock_data()?;
                match update {
                    UpdateState::All(updates_state) => {
                        data.updates_state = updates_state;
                        entries.push((
                            META_DOC_ID.to_owned(),
                            meta_to_doc(data.home_dc, &data.updates_state),
                        ));
                        let mut active_ch = Vec::with_capacity(data.updates_state.channels.len());
                        for ch in &data.updates_state.channels {
                            let id = format!("ch:{}", ch.id);
                            active_ch.push(id.clone());
                            entries.push((id, doc! { "id": ch.id, "pts": ch.pts }));
                        }
                        prune_channels = Some(active_ch);
                    }
                    UpdateState::Primary { pts, date, seq } => {
                        data.updates_state.pts = pts;
                        data.updates_state.date = date;
                        data.updates_state.seq = seq;
                        entries.push((
                            META_DOC_ID.to_owned(),
                            meta_to_doc(data.home_dc, &data.updates_state),
                        ));
                    }
                    UpdateState::Secondary { qts } => {
                        data.updates_state.qts = qts;
                        entries.push((
                            META_DOC_ID.to_owned(),
                            meta_to_doc(data.home_dc, &data.updates_state),
                        ));
                    }
                    UpdateState::Channel { id, pts } => {
                        data.updates_state.channels.retain(|c| c.id != id);
                        data.updates_state.channels.push(ChannelState { id, pts });
                        entries.push((format!("ch:{id}"), doc! { "id": id, "pts": pts }));
                    }
                }
            }
            if let Some(active) = prune_channels {
                self.db.session_prune_channels(&active).await?;
            }
            self.db.session_upsert_many(entries).await
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_dc_peer_and_updates_docs() {
        let mut key = [0u8; 256];
        for (i, b) in key.iter_mut().enumerate() {
            *b = (i % 251) as u8;
        }
        let dc = DcOption {
            id: 5,
            ipv4: "91.108.56.130:443".parse().unwrap(),
            ipv6: "[2001:b28:f23f:f005::a]:443".parse().unwrap(),
            auth_key: Some(key),
        };
        let mut dc_doc = dc_to_doc(&dc);
        dc_doc.insert("_id", "dc:5");

        let user = PeerInfo::User {
            id: 12345,
            auth: Some(PeerAuth::from_hash(999)),
            bot: Some(true),
            is_self: Some(true),
        };
        let mut user_doc = peer_to_doc(&user);
        user_doc.insert("_id", peer_doc_id(user.id()));

        let chat = PeerInfo::Chat { id: 77 };
        let mut chat_doc = peer_to_doc(&chat);
        chat_doc.insert("_id", peer_doc_id(chat.id()));

        let ch = PeerInfo::Channel {
            id: 1_234_567,
            auth: Some(PeerAuth::from_hash(-42)),
            kind: Some(ChannelKind::Megagroup),
        };
        let mut ch_peer_doc = peer_to_doc(&ch);
        ch_peer_doc.insert("_id", peer_doc_id(ch.id()));

        let state = UpdatesState {
            pts: 11,
            qts: 22,
            date: 33,
            seq: 44,
            channels: vec![],
        };
        let mut meta_doc = meta_to_doc(5, &state);
        meta_doc.insert("_id", META_DOC_ID);

        let ch_state_doc = doc! { "_id": "ch:1234567", "id": 1_234_567_i64, "pts": 55_i32 };

        let decoded = decode_session_docs(&[
            meta_doc,
            dc_doc,
            user_doc,
            chat_doc,
            ch_peer_doc,
            ch_state_doc,
        ]);
        assert_eq!(decoded.home_dc, 5);
        assert_eq!(decoded.dc_options.get(&5), Some(&dc));
        assert_eq!(decoded.peer_infos.get(&user.id()), Some(&user));
        assert_eq!(decoded.peer_infos.get(&chat.id()), Some(&chat));
        assert_eq!(decoded.peer_infos.get(&ch.id()), Some(&ch));
        assert_eq!(decoded.updates_state.pts, 11);
        assert_eq!(decoded.updates_state.qts, 22);
        assert_eq!(decoded.updates_state.date, 33);
        assert_eq!(decoded.updates_state.seq, 44);
        assert_eq!(
            decoded.updates_state.channels,
            vec![ChannelState {
                id: 1_234_567,
                pts: 55
            }]
        );
    }
}

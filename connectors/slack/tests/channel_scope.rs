mod mock_slack;

use axum::{Json, Router, extract::State, routing::{get, post, put}};
use mock_slack::{MockSlackServer, MockSlackState, make_test_channel_members, make_test_channels, make_test_messages, make_test_users};
use omni_connector_sdk::{SdkClient, SourceType, SyncContext, SyncType};
use omni_slack_connector::{models::SlackConnectorState, sync::SyncManager};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, atomic::AtomicBool};

const SOURCE: &str = "source";
const RUN: &str = "run";
const DENIED: [&str; 5] = ["C002", "D001", "G001", "C003", "G002"];

#[derive(Default)]
struct Sink {
    config: Value,
    events: Vec<Value>,
    content: Vec<String>,
}

struct Fixture {
    slack: MockSlackServer,
    sink: Arc<Mutex<Sink>>,
    sdk: SdkClient,
    manager: SyncManager,
    ts: String,
}

impl Fixture {
    async fn new(config: Value) -> Self {
        let mut channels = make_test_channels();
        channels[0].is_public = false;
        channels[0].is_private = true;
        // Even if returned by discovery and explicitly listed, private-looking
        // IMs/MPIMs, nonmembers and ambiguous private groups must not be read.
        for (id, im, mpim, member) in [
            ("D001", true, Some(false), Some(true)),
            ("G001", false, Some(true), Some(true)),
            ("C003", false, Some(false), Some(false)),
            ("G002", false, None, None),
        ] {
            let mut channel = channels[0].clone();
            channel.id = id.into();
            channel.is_im = im;
            channel.is_mpim = mpim;
            channel.is_member = member;
            if id == "C003" {
                channel.is_public = true;
                channel.is_private = false;
            }
            channels.push(channel);
        }
        let now = chrono::Utc::now().timestamp();
        let mut messages = make_test_messages(now);
        for id in DENIED {
            let mut canary = messages["C001"][0].clone();
            canary.text = format!("forbidden-{id}");
            messages.insert(id.into(), vec![canary]);
        }
        let slack = MockSlackServer::start(MockSlackState {
            channels, messages, users: make_test_users(), channel_members: make_test_channel_members(),
            thread_replies: Default::default(),
        }).await;

        let sink = Arc::new(Mutex::new(Sink { config, ..Default::default() }));
        let date = "2025-01-01T00:00:00Z";
        let app = Router::new()
            .route("/sdk/source/source", get(move |State(s): State<Arc<Mutex<Sink>>>| async move {
                Json(json!({ "id": SOURCE, "name": "fixture", "source_type": "slack", "scope": "org",
                    "config": s.lock().unwrap().config, "user_filter_mode": "all", "is_active": true,
                    "is_deleted": false, "created_by": "fixture", "created_at": date, "updated_at": date }))
            }))
            .route("/sdk/credentials/source", get(move || async move {
                Json(json!({ "id": "credential", "source_id": SOURCE, "provider": "slack", "auth_type": "bot_token",
                    "config": {}, "credentials": { "bot_token": "xoxb-synthetic" }, "expires_at": null,
                    "last_validated_at": null, "created_at": date, "updated_at": date }))
            }))
            .route("/sdk/source/source/sync-config", get(|| async { Json(json!({})) }))
            .route("/sdk/sync/create", post(|| async { Json(json!({"sync_run_id": RUN})) }))
            .route("/sdk/sync/run/checkpoint", put(|| async {}))
            .route("/sdk/sync/run/complete", post(|| async {}))
            .route("/sdk/sync/run/scanned", post(|| async {}))
            .route("/sdk/sync/run/updated", post(|| async {}))
            .route("/sdk/events/batch", post(|State(s): State<Arc<Mutex<Sink>>>, Json(batch): Json<Value>| async move {
                s.lock().unwrap().events.extend(batch["events"].as_array().unwrap().iter().cloned());
            }))
            .route("/sdk/content", post(|State(s): State<Arc<Mutex<Sink>>>, Json(body): Json<Value>| async move {
                s.lock().unwrap().content.push(body["content"].as_str().unwrap().into());
                Json(json!({"content_id": "fixture-content"}))
            }))
            .with_state(sink.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sdk = SdkClient::new(&format!("http://{}", listener.local_addr().unwrap()));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let manager = SyncManager::with_slack_base_url(sdk.clone(), slack.base_url.clone());
        Self { slack, sink, sdk, manager, ts: format!("{now}.000100") }
    }

    async fn scheduled(&self, mode: SyncType) {
        let source = self.sdk.get_source(SOURCE).await.unwrap();
        let creds = self.sdk.get_credentials(SOURCE).await.unwrap();
        let ctx = SyncContext::new(self.sdk.clone(), RUN.into(), SOURCE.into(), SourceType::Slack,
            mode, Arc::new(AtomicBool::new(false)));
        let state = SlackConnectorState { channel_timestamps: DENIED.into_iter()
            .map(|id| (id.into(), self.ts.clone())).collect() };
        self.manager.run_sync(source, creds, Some(state), ctx).await.unwrap();
    }

    fn assert_only_allowed(&self, document_type: &str) {
        let mut sink = self.sink.lock().unwrap();
        assert_eq!(sink.events.len(), 2, "{:?}", sink.events);
        let acl = sink.events.iter().find(|e| e["type"] == "group_membership_sync").unwrap();
        assert_eq!(acl["group_email"], "slack-channel:T_TEST:C001");
        let doc = sink.events.iter().find(|e| e["type"] == document_type).unwrap();
        assert!(doc["document_id"].as_str().unwrap().starts_with("slack_channel_C001_"));
        assert_eq!(sink.content.len(), 1);
        assert!(sink.content[0].contains("Hello from general!"));
        assert!(!sink.content[0].contains("forbidden-"));
        sink.events.clear();
        sink.content.clear();

        let mut requests = self.slack.requests.lock().unwrap();
        for uri in requests.drain(..) {
            match uri.path() {
                "/auth.test" | "/users.list" => (),
                "/users.conversations" => assert!(uri.query().unwrap().split('&')
                    .any(|p| p == "types=public_channel,private_channel")),
                "/conversations.history" | "/conversations.members" | "/conversations.replies" | "/chat.getPermalink" => {
                    assert!(uri.query().unwrap().split('&').any(|p| p == "channel=C001"), "{uri}");
                }
                _ => panic!("unexpected Slack request: {uri}"),
            }
        }
    }
}

fn allowlist() -> Value {
    json!({"channel_ids": ["C001", "D001", "G001", "C003", "G002"]})
}

#[tokio::test]
async fn scheduled_reads_only_listed_joined_channels() {
    let f = Fixture::new(allowlist()).await;
    for mode in [SyncType::Full, SyncType::Incremental] {
        f.scheduled(mode).await;
        f.assert_only_allowed("document_created");
    }
}

#[tokio::test]
async fn realtime_rechecks_scope_for_channel_day_and_thread() {
    let f = Fixture::new(allowlist()).await;
    for id in DENIED {
        f.manager.sync_realtime_event(SOURCE, id).await.unwrap();
        f.manager.sync_realtime_message_event(SOURCE, id, &f.ts, None).await.unwrap();
        f.manager.sync_realtime_message_event(SOURCE, id, &f.ts, Some("1.000001")).await.unwrap();
    }
    f.manager.sync_realtime_event(SOURCE, "C001").await.unwrap();
    f.assert_only_allowed("document_updated");
    f.manager.sync_realtime_message_event(SOURCE, "C001", &f.ts, None).await.unwrap();
    f.assert_only_allowed("document_updated");

    f.sink.lock().unwrap().config = json!({"channel_ids": []});
    f.manager.sync_realtime_message_event(SOURCE, "C001", &f.ts, None).await.unwrap();
    assert!(f.slack.requests.lock().unwrap().is_empty());
    assert!(f.sink.lock().unwrap().events.is_empty());
}

#[tokio::test]
async fn omitted_and_empty_scope_do_not_contact_slack() {
    let f = Fixture::new(json!({})).await;
    for config in [json!({}), json!({"channel_ids": []})] {
        f.sink.lock().unwrap().config = config;
        for mode in [SyncType::Full, SyncType::Incremental] {
            f.scheduled(mode).await;
        }
        f.manager.sync_realtime_event(SOURCE, "C001").await.unwrap();
        f.manager.sync_realtime_message_event(SOURCE, "C001", &f.ts, None).await.unwrap();
        assert!(f.slack.requests.lock().unwrap().is_empty());
        assert!(f.sink.lock().unwrap().events.is_empty());
        assert!(f.sink.lock().unwrap().content.is_empty());
    }
}

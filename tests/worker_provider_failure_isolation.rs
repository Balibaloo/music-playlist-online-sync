//! Regression test: when one provider's authorization is dead, the healthy
//! provider must apply each queued event exactly once.  Previously events
//! were only marked synced when *all* providers succeeded, so a revoked
//! Spotify token made every worker run re-add the same tracks to TIDAL.

use mockito::{Matcher, Server};
use music_file_playlist_online_sync::config::Config;
use music_file_playlist_online_sync::db;
use music_file_playlist_online_sync::models::EventAction;
use music_file_playlist_online_sync::worker::{is_auth_revoked_error, run_worker_once};
use rusqlite::Connection;
use serde_json::json;
use tempfile::tempdir;

struct StderrLog;
impl log::Log for StderrLog {
    fn enabled(&self, _: &log::Metadata) -> bool {
        true
    }
    fn log(&self, r: &log::Record) {
        if r.target().starts_with("music_file") {
            eprintln!("[{}] {}", r.level(), r.args());
        }
    }
    fn flush(&self) {}
}
static LOGGER: StderrLog = StderrLog;

#[test]
fn auth_revoked_error_detection() {
    assert!(is_auth_revoked_error(
        r#"Failed to refresh token: 400 Bad Request - {"error":"invalid_grant","error_description":"Refresh token revoked"}"#
    ));
    assert!(!is_auth_revoked_error("rate_limited retry_after=Some(5)"));
    assert!(!is_auth_revoked_error(
        "error sending request: connection reset"
    ));
}

#[tokio::test]
async fn healthy_provider_applies_events_once_while_other_provider_auth_is_dead() {
    let _ = log::set_logger(&LOGGER).map(|_| log::set_max_level(log::LevelFilter::Debug));
    let mut server = Server::new_async().await;
    let base = server.url();
    std::env::set_var("SPOTIFY_AUTH_BASE", &base);
    std::env::set_var("SPOTIFY_API_BASE", &base);
    std::env::set_var("TIDAL_AUTH_BASE", &base);
    std::env::set_var("TIDAL_API_BASE", &base);

    // Spotify: refresh token has been revoked.
    let spotify_token = server
        .mock("POST", "/api/token")
        .with_status(400)
        .with_header("content-type", "application/json")
        .with_body(r#"{"error":"invalid_grant","error_description":"Refresh token revoked"}"#)
        .expect(2) // one preflight per worker run, nothing per playlist
        .create_async()
        .await;

    // TIDAL: adding tracks works.  Must be hit exactly once over two runs.
    let tidal_add = server
        .mock("POST", "/playlists/tid-1/relationships/items")
        .match_query(Matcher::Any)
        .with_status(201)
        .with_header("content-type", "application/vnd.api+json")
        .with_body("{}")
        .expect(1)
        .create_async()
        .await;

    let td = tempdir().unwrap();
    let root = td.path().join("root");
    std::fs::create_dir_all(root.join("PL")).unwrap();
    let track = root.join("PL").join("Artist - Song.mp3");
    std::fs::write(&track, b"x").unwrap();
    let track_str = track.to_string_lossy().to_string();

    let db_path = td.path().join("test.db");
    let cfg = Config {
        db_path: db_path.clone(),
        root_folder: root.clone(),
        // remote display name == logical name, so no rename call is needed
        remote_playlist_template: "${folder_name}".into(),
        remote_playlist_template_flat: "${folder_name}".into(),
        max_retries_on_error: 1,
        ..Default::default()
    };

    let now = chrono::Utc::now().timestamp();
    {
        let conn = Connection::open(&db_path).unwrap();
        db::run_migrations(&conn).unwrap();

        let expired = json!({
            "access_token": "old", "token_type": "Bearer",
            "expires_at": now - 1000, "refresh_token": "revoked", "scope": ""
        });
        db::save_credential_raw(
            &conn,
            "spotify",
            &expired.to_string(),
            Some("cid"),
            Some("sec"),
        )
        .unwrap();
        let valid = json!({
            "access_token": "tidal-ok", "token_type": "Bearer",
            "expires_at": now + 3600, "refresh_token": "r", "scope": "", "user_id": 1
        });
        db::save_credential_raw(&conn, "tidal", &valid.to_string(), Some("cid"), Some("sec"))
            .unwrap();

        db::upsert_playlist_map(&conn, "tidal", "PL", "tid-1").unwrap();
        db::set_remote_display_name(&conn, "tidal", "PL", "PL").unwrap();
        db::upsert_track_cache(&conn, "tidal", &track_str, None, Some("tidal:track:123")).unwrap();

        db::enqueue_event(&conn, "PL", &EventAction::Add, Some(&track_str), None).unwrap();
    }

    // Two worker cycles with Spotify still broken.
    run_worker_once(&cfg, None, true).await.unwrap();
    run_worker_once(&cfg, None, true).await.unwrap();

    tidal_add.assert_async().await;
    spotify_token.assert_async().await;

    let mut conn = Connection::open(&db_path).unwrap();
    // The event is still queued (for Spotify) ...
    let pending = db::fetch_unsynced_events(&conn).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "event must stay queued for the failed provider"
    );
    let id = pending[0].id;
    // ... but recorded as done for TIDAL only.
    assert!(db::fetch_provider_synced_event_ids(&conn, "tidal")
        .unwrap()
        .contains(&id));
    assert!(db::fetch_provider_synced_event_ids(&conn, "spotify")
        .unwrap()
        .is_empty());

    // A provider-filtered run (e.g. `reconcile-playlist --provider tidal`)
    // must not mark the event globally synced on Spotify's behalf either.
    run_worker_once(&cfg, Some("tidal"), true).await.unwrap();
    assert_eq!(
        db::fetch_unsynced_events(&conn).unwrap().len(),
        1,
        "filtered run must leave the event queued for the excluded provider"
    );

    // Once everything is synced the bookkeeping rows are cleaned up.
    db::mark_events_synced(&mut conn, &[id]).unwrap();
    let left: i64 = conn
        .query_row("SELECT COUNT(*) FROM event_provider_sync", [], |r| r.get(0))
        .unwrap();
    assert_eq!(left, 0);
}

#[test]
fn pending_events_are_read_per_provider_and_playlist() {
    let td = tempdir().unwrap();
    let mut conn = Connection::open(td.path().join("t.db")).unwrap();
    db::run_migrations(&conn).unwrap();
    db::enqueue_event(&conn, "P1", &EventAction::Add, Some("/a.flac"), None).unwrap();
    db::enqueue_event(&conn, "P1", &EventAction::Add, Some("/b.flac"), None).unwrap();
    db::enqueue_event(&conn, "P2", &EventAction::Add, Some("/c.flac"), None).unwrap();
    let ids: Vec<i64> = {
        let mut st = conn
            .prepare("SELECT id FROM event_queue ORDER BY id")
            .unwrap();
        let v = st
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        v
    };

    let pending = |c: &Connection, prov: &str, pl: &str| {
        let mut v: Vec<i64> = db::fetch_pending_event_ids_for_provider(c, prov, pl)
            .unwrap()
            .into_iter()
            .collect();
        v.sort();
        v
    };
    assert_eq!(pending(&conn, "tidal", "P1"), vec![ids[0], ids[1]]);

    // Another run finished the first event for tidal only.
    db::mark_events_synced_for_provider(&mut conn, "tidal", &[ids[0]]).unwrap();
    assert_eq!(pending(&conn, "tidal", "P1"), vec![ids[1]]);
    assert_eq!(pending(&conn, "spotify", "P1"), vec![ids[0], ids[1]]);

    // Globally synced events are pending for nobody.
    db::mark_events_synced(&mut conn, &[ids[1]]).unwrap();
    assert_eq!(pending(&conn, "tidal", "P1"), Vec::<i64>::new());
    assert_eq!(pending(&conn, "spotify", "P1"), vec![ids[0]]);
    assert_eq!(pending(&conn, "tidal", "P2"), vec![ids[2]]);
}

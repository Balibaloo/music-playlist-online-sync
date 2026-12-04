//! Two local folders can have the same name and therefore the same remote
//! display name. Each must get its own remote playlist: adopting an existing
//! playlist purely by name made two folders overwrite each other's contents.

use mockito::{Matcher, Server};
use music_file_playlist_online_sync::api::tidal::TidalProvider;
use music_file_playlist_online_sync::api::Provider;
use music_file_playlist_online_sync::db;
use rusqlite::Connection;
use serde_json::json;
use std::collections::HashSet;
use tempfile::tempdir;

#[test]
fn mapping_helpers_identify_shared_remote_ids() {
    let td = tempdir().unwrap();
    let conn = Connection::open(td.path().join("t.db")).unwrap();
    db::run_migrations(&conn).unwrap();
    db::upsert_playlist_map(&conn, "tidal", "A/Same", "id-1").unwrap();
    db::upsert_playlist_map(&conn, "tidal", "B/Same", "id-1").unwrap();
    db::upsert_playlist_map(&conn, "tidal", "C/Other", "id-2").unwrap();
    db::upsert_playlist_map(&conn, "spotify", "B/Same", "id-1").unwrap();

    let other = db::remote_ids_mapped_elsewhere(&conn, "tidal", "B/Same").unwrap();
    assert_eq!(
        other,
        HashSet::from(["id-1".to_string(), "id-2".to_string()])
    );
    let other = db::remote_ids_mapped_elsewhere(&conn, "tidal", "C/Other").unwrap();
    assert_eq!(other, HashSet::from(["id-1".to_string()]));

    // The earliest mapping keeps the id; the later one must give it up.
    assert!(!db::remote_id_owned_by_other_playlist(&conn, "tidal", "A/Same", "id-1").unwrap());
    assert!(db::remote_id_owned_by_other_playlist(&conn, "tidal", "B/Same", "id-1").unwrap());
    // Other providers' rows are irrelevant.
    assert!(!db::remote_id_owned_by_other_playlist(&conn, "spotify", "B/Same", "id-1").unwrap());
    assert!(!db::remote_id_owned_by_other_playlist(&conn, "tidal", "C/Other", "id-2").unwrap());
}

#[tokio::test]
async fn ensure_playlist_does_not_adopt_an_id_owned_by_another_folder() {
    let mut server = Server::new_async().await;
    std::env::set_var("TIDAL_API_BASE", server.url());

    let td = tempdir().unwrap();
    let db_path = td.path().join("t.db");
    let conn = Connection::open(&db_path).unwrap();
    db::run_migrations(&conn).unwrap();
    let now = chrono::Utc::now().timestamp();
    let token = json!({"access_token":"valid","token_type":"Bearer","expires_at":now+3600,
                       "refresh_token":null,"scope":""})
    .to_string();
    db::save_credential_raw(&conn, "tidal", &token, None, None).unwrap();
    // The account already has one playlist called "Same".
    db::upsert_provider_playlist_list_cache(
        &conn,
        "tidal",
        &[("existing-1".to_string(), "Same".to_string())],
    )
    .unwrap();
    drop(conn);

    let create = server
        .mock(
            "POST",
            Matcher::Regex("^//?playlists\\?countryCode=US$".into()),
        )
        .with_status(201)
        .with_header("content-type", "application/json")
        .with_body(json!({ "id": "new-2" }).to_string())
        .expect(1)
        .create_async()
        .await;

    let provider = TidalProvider::new(
        "cid".into(),
        "csecret".into(),
        db_path.clone(),
        None,
        Default::default(),
    );

    // No other folder owns it: adopt the existing playlist, create nothing.
    let id = provider
        .ensure_playlist_excluding("Same", "", &HashSet::new())
        .await
        .unwrap();
    assert_eq!(id, "existing-1");

    // Another folder owns "existing-1": this folder gets a new playlist.
    let id = provider
        .ensure_playlist_excluding("Same", "", &HashSet::from(["existing-1".to_string()]))
        .await
        .unwrap();
    assert_eq!(id, "new-2");
    create.assert_async().await;

    // Both now exist; with "existing-1" excluded the second one is reused.
    let id = provider
        .ensure_playlist_excluding("Same", "", &HashSet::from(["existing-1".to_string()]))
        .await
        .unwrap();
    assert_eq!(id, "new-2");
}

#[test]
fn claim_remote_id_is_exclusive_per_provider() {
    let td = tempdir().unwrap();
    let mut conn = Connection::open(td.path().join("t.db")).unwrap();
    db::run_migrations(&conn).unwrap();

    assert!(db::claim_remote_id(&mut conn, "tidal", "A/Same", "id-1").unwrap());
    // A second folder cannot take the same id...
    assert!(!db::claim_remote_id(&mut conn, "tidal", "B/Same", "id-1").unwrap());
    assert_eq!(
        db::get_remote_playlist_id(&conn, "tidal", "B/Same").unwrap(),
        None
    );
    // ...but the owner can re-claim it, and another provider is independent.
    assert!(db::claim_remote_id(&mut conn, "tidal", "A/Same", "id-1").unwrap());
    assert!(db::claim_remote_id(&mut conn, "spotify", "B/Same", "id-1").unwrap());
    assert!(db::claim_remote_id(&mut conn, "tidal", "B/Same", "id-2").unwrap());
}

#[test]
fn a_new_remote_id_owes_a_full_sync_until_cleared() {
    let td = tempdir().unwrap();
    let mut conn = Connection::open(td.path().join("t.db")).unwrap();
    db::run_migrations(&conn).unwrap();

    // No mapping at all: nothing recorded yet.
    assert!(!db::playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap());

    // First claim points the folder at a remote playlist of unknown contents.
    assert!(db::claim_remote_id(&mut conn, "tidal", "A/Same", "id-1").unwrap());
    assert!(db::playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap());

    // The requirement survives until the sync succeeds...
    assert!(db::claim_remote_id(&mut conn, "tidal", "A/Same", "id-1").unwrap());
    assert!(db::playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap());
    db::clear_playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap();
    assert!(!db::playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap());

    // ...re-claiming the same id does not bring it back, a replacement does.
    assert!(db::claim_remote_id(&mut conn, "tidal", "A/Same", "id-1").unwrap());
    assert!(!db::playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap());
    assert!(db::claim_remote_id(&mut conn, "tidal", "A/Same", "id-9").unwrap());
    assert!(db::playlist_needs_full_sync(&conn, "tidal", "A/Same").unwrap());
}

#[test]
fn renaming_a_mapping_keeps_an_owed_full_sync() {
    let td = tempdir().unwrap();
    let mut conn = Connection::open(td.path().join("t.db")).unwrap();
    db::run_migrations(&conn).unwrap();

    assert!(db::claim_remote_id(&mut conn, "tidal", "Old", "id-1").unwrap());
    assert_eq!(
        db::playlist_sync_state(&conn, "tidal", "Old").unwrap(),
        Some(("id-1".to_string(), true))
    );

    db::migrate_playlist_map(&conn, "tidal", "Old", "New").unwrap();
    assert_eq!(
        db::playlist_sync_state(&conn, "tidal", "Old").unwrap(),
        None
    );
    assert_eq!(
        db::playlist_sync_state(&conn, "tidal", "New").unwrap(),
        Some(("id-1".to_string(), true))
    );

    // A settled mapping stays settled across a rename.
    db::clear_playlist_needs_full_sync(&conn, "tidal", "New").unwrap();
    db::migrate_playlist_map(&conn, "tidal", "New", "Newer").unwrap();
    assert_eq!(
        db::playlist_sync_state(&conn, "tidal", "Newer").unwrap(),
        Some(("id-1".to_string(), false))
    );
}

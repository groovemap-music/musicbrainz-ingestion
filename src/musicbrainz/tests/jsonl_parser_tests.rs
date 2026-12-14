//! MusicBrainz JSONL parser module tests.

use super::*;

/// The dump version every parser test stamps on its messages.
const TEST_DUMP_VERSION: &str = "20260101";

/// Assert `hash` is a well-formed SHA-256 hex digest: 64 lowercase hex characters.
fn assert_valid_sha256(hash: &str) {
    assert_eq!(hash.len(), 64, "sha256 must be 64 hex characters, got {} in {:?}", hash.len(), hash);
    assert!(hash.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()), "sha256 must be lowercase hex: {hash:?}");
}

// ─── extract_discogs_id ───────────────────────────────────────────────────────

#[test]
fn test_extract_discogs_id_from_artist_url() {
    assert_eq!(extract_discogs_id("https://www.discogs.com/artist/108713", "artist"), Some(108713));
}

#[test]
fn test_extract_discogs_id_from_label_url() {
    assert_eq!(extract_discogs_id("https://www.discogs.com/label/1000", "label"), Some(1000));
}

#[test]
fn test_extract_discogs_id_no_match() {
    assert_eq!(extract_discogs_id("https://en.wikipedia.org/wiki/The_Beatles", "artist"), None);
}

#[test]
fn test_extract_discogs_id_malformed() {
    assert_eq!(extract_discogs_id("https://www.discogs.com/artist/notanumber", "artist"), None);
}

#[test]
fn test_extract_discogs_id_with_slug() {
    // Slug after hyphen should be ignored; leading numeric segment is the ID.
    assert_eq!(extract_discogs_id("https://www.discogs.com/artist/108713-The-Beatles", "artist"), Some(108713));
}

#[test]
fn test_extract_discogs_id_wrong_entity_type() {
    // URL is for "artist" but we request "label" — prefix won't match.
    assert_eq!(extract_discogs_id("https://www.discogs.com/artist/108713", "label"), None);
}

// ─── extract_external_links ──────────────────────────────────────────────────

#[test]
fn test_extract_external_links_filters_discogs() {
    let url_rels = serde_json::json!([
        {"type": "discogs", "url": {"resource": "https://www.discogs.com/artist/108713"}},
        {"type": "wikipedia", "url": {"resource": "https://en.wikipedia.org/wiki/The_Beatles"}}
    ]);
    let links = extract_external_links(url_rels.as_array().unwrap());
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["service"], "wikipedia");
    assert_eq!(links[0]["url"], "https://en.wikipedia.org/wiki/The_Beatles");
}

#[test]
fn test_extract_external_links_empty() {
    let links = extract_external_links(&[]);
    assert!(links.is_empty());
}

#[test]
fn test_extract_external_links_all_discogs() {
    let url_rels = serde_json::json!([
        {"type": "discogs", "url": {"resource": "https://www.discogs.com/artist/1"}}
    ]);
    let links = extract_external_links(url_rels.as_array().unwrap());
    assert!(links.is_empty());
}

// ─── extract_url_rels ───────────────────────────────────────────────────────

#[test]
fn test_extract_url_rels_filters_by_target_type() {
    let relations = serde_json::json!([
        {"type": "discogs", "target-type": "url", "url": {"resource": "https://www.discogs.com/artist/108713"}},
        {"type": "collaboration", "target-type": "artist", "artist": {"id": "some-mbid", "name": "Test"}},
        {"type": "wikipedia", "target-type": "url", "url": {"resource": "https://en.wikipedia.org/wiki/Test"}}
    ]);
    let url_rels = extract_url_rels(relations.as_array().unwrap());
    assert_eq!(url_rels.len(), 2);
    assert_eq!(url_rels[0]["type"], "discogs");
    assert_eq!(url_rels[1]["type"], "wikipedia");
}

#[test]
fn test_extract_url_rels_empty_relations() {
    let url_rels = extract_url_rels(&[]);
    assert!(url_rels.is_empty());
}

#[test]
fn test_extract_url_rels_no_url_type() {
    let relations = serde_json::json!([
        {"type": "collaboration", "target-type": "artist", "target": {"id": "some-mbid"}}
    ]);
    let url_rels = extract_url_rels(relations.as_array().unwrap());
    assert!(url_rels.is_empty());
}

// ─── extract_entity_rels ────────────────────────────────────────────────────

#[test]
fn test_extract_entity_rels_normalizes_format() {
    let relations = serde_json::json!([
        {
            "type": "member of band", "target-type": "artist", "direction": "backward",
            "artist": {"id": "artist-mbid-1", "name": "James Hetfield"},
            "attributes": ["guitar", "lead vocals"],
            "begin": "1981", "end": null, "ended": false
        },
        {
            "type": "discogs", "target-type": "url",
            "url": {"id": "url-uuid", "resource": "https://www.discogs.com/artist/18839"}
        }
    ]);
    let entity_rels = extract_entity_rels(relations.as_array().unwrap());
    // URL rel should be excluded
    assert_eq!(entity_rels.len(), 1);
    // Normalized fields
    assert_eq!(entity_rels[0]["type"], "member of band");
    assert_eq!(entity_rels[0]["target_type"], "artist");
    assert_eq!(entity_rels[0]["target_mbid"], "artist-mbid-1");
    assert_eq!(entity_rels[0]["direction"], "backward");
    assert_eq!(entity_rels[0]["begin_date"], "1981");
    assert!(entity_rels[0]["end_date"].is_null());
    assert_eq!(entity_rels[0]["ended"], false);
}

#[test]
fn test_extract_entity_rels_empty() {
    let entity_rels = extract_entity_rels(&[]);
    assert!(entity_rels.is_empty());
}

#[test]
fn test_extract_entity_rels_canonicalizes_underscore_release_group_target_type() {
    // MusicBrainz's ws/2 JSON serializer spells release groups "release_group";
    // the project's vocabulary (queues, PROCESSORS, consumer literals) is hyphenated.
    // Emitting the raw spelling split the vocabulary and defeated the relationships
    // natural-key dedup on the mirrored (backward-direction) row.
    let relations = serde_json::json!([
        {
            "type": "tribute", "target-type": "release_group", "direction": "forward",
            "release_group": {"id": "rg-mbid-1", "title": "Abbey Road"},
            "attributes": [], "begin": null, "end": null, "ended": false
        }
    ]);
    let entity_rels = extract_entity_rels(relations.as_array().unwrap());
    assert_eq!(entity_rels.len(), 1);
    assert_eq!(entity_rels[0]["target_type"], "release-group");
    // The nested entity object is keyed by the RAW spelling; the MBID must still resolve.
    assert_eq!(entity_rels[0]["target_mbid"], "rg-mbid-1");
}

#[test]
fn test_extract_entity_rels_resolves_mbid_for_hyphenated_nested_release_group_key() {
    // Dumps have been observed keying the nested object with the hyphenated spelling
    // even when target-type uses the underscore form; the MBID must resolve either way.
    let relations = serde_json::json!([
        {
            "type": "tribute", "target-type": "release_group", "direction": "forward",
            "release-group": {"id": "rg-mbid-2", "title": "Revolver"}
        }
    ]);
    let entity_rels = extract_entity_rels(relations.as_array().unwrap());
    assert_eq!(entity_rels.len(), 1);
    assert_eq!(entity_rels[0]["target_type"], "release-group");
    assert_eq!(entity_rels[0]["target_mbid"], "rg-mbid-2");
}

#[test]
fn test_canonical_entity_type_passes_through_single_word_types() {
    assert_eq!(canonical_entity_type("artist"), "artist");
    assert_eq!(canonical_entity_type("label"), "label");
    assert_eq!(canonical_entity_type("release"), "release");
    assert_eq!(canonical_entity_type("release-group"), "release-group");
    assert_eq!(canonical_entity_type("release_group"), "release-group");
}

#[test]
fn test_enrich_relations_matches_canonicalized_release_group_targets() {
    // enrich_relations compares target_type against the hyphenated singular form,
    // so canonicalization at extraction is what makes the match possible at all.
    let relations = extract_entity_rels(
        serde_json::json!([
            {"type": "tribute", "target-type": "release_group", "release_group": {"id": "rg-mbid-3"}}
        ])
        .as_array()
        .unwrap(),
    );
    let mut discogs_map = HashMap::new();
    discogs_map.insert("rg-mbid-3".to_string(), 777i64);
    let enriched = enrich_relations(relations, &discogs_map, "release-groups");
    assert_eq!(enriched[0]["target_discogs_release_group_id"], 777);
}

// ─── parse_mb_artist_line ────────────────────────────────────────────────────

#[test]
fn test_parse_mb_artist_line_with_discogs() {
    let line = r#"{"id":"b10bbbfc-cf9e-42e0-be17-e2c3e1d2600d","name":"The Beatles","sort-name":"Beatles, The","type":"Group","gender":null,"life-span":{"begin":"1960","end":"1970","ended":true},"area":{"name":"London"},"begin-area":{"name":"Liverpool"},"end-area":null,"disambiguation":"the band","aliases":[],"tags":[],"relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/artist/108713"}},{"type":"wikipedia","target-type":"url","url":{"resource":"https://en.wikipedia.org/wiki/The_Beatles"}}]}"#;
    let msg = parse_mb_artist_line(line, TEST_DUMP_VERSION).unwrap();
    assert_eq!(msg.id, "b10bbbfc-cf9e-42e0-be17-e2c3e1d2600d");
    assert_eq!(msg.data["discogs_artist_id"], 108713);
    assert_eq!(msg.data["mb_type"], "Group");
    assert_eq!(msg.data["name"], "The Beatles");
    assert_eq!(msg.data["area"], "London");
    assert_eq!(msg.data["begin_area"], "Liverpool");
    // sha256 must be the content hash of the final `data` payload, not left empty.
    assert_eq!(msg.sha256, calculate_content_hash(&msg.data));
    assert_valid_sha256(&msg.sha256);
    // Check external links include wikipedia but not discogs
    let links = msg.data["external_links"].as_array().unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["service"], "wikipedia");
}

#[test]
fn test_parse_mb_artist_line_no_discogs() {
    let line = r#"{"id":"some-mbid","name":"Unknown","sort-name":"Unknown","type":"Person","gender":"Male","life-span":{"begin":"1990","end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let msg = parse_mb_artist_line(line, TEST_DUMP_VERSION).unwrap();
    assert!(msg.data["discogs_artist_id"].is_null());
    assert_eq!(msg.data["gender"], "Male");
    assert_eq!(msg.data["mb_type"], "Person");
}

#[test]
fn test_parse_mb_artist_line_invalid_json() {
    let result = parse_mb_artist_line("not valid json{{{", TEST_DUMP_VERSION);
    assert!(result.is_err());
}

#[test]
fn test_parse_mb_artist_line_life_span_fields() {
    let line = r#"{"id":"test-id","name":"Solo Artist","sort-name":"Artist, Solo","type":"Person","gender":"Female","life-span":{"begin":"1985","end":null,"ended":false},"area":{"name":"New York"},"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let msg = parse_mb_artist_line(line, TEST_DUMP_VERSION).unwrap();
    assert_eq!(msg.data["life_span"]["begin"], "1985");
    assert!(msg.data["life_span"]["end"].is_null());
    assert_eq!(msg.data["life_span"]["ended"], false);
}

// ─── parse_mb_label_line ─────────────────────────────────────────────────────

#[test]
fn test_parse_mb_label_line_with_discogs() {
    let line = r#"{"id":"4cccc72a-0bd0-433a-905e-dad87871397d","name":"EMI","type":"Original Production","label-code":542,"life-span":{"begin":"1931","end":"2012","ended":true},"area":{"name":"United Kingdom"},"disambiguation":"","relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/label/542"}},{"type":"allmusic","target-type":"url","url":{"resource":"https://www.allmusic.com/artist/emi-mn0000929870"}}]}"#;
    let msg = parse_mb_label_line(line, TEST_DUMP_VERSION).unwrap();
    assert_eq!(msg.id, "4cccc72a-0bd0-433a-905e-dad87871397d");
    assert_eq!(msg.data["discogs_label_id"], 542);
    assert_eq!(msg.data["name"], "EMI");
    assert_eq!(msg.data["mb_type"], "Original Production");
    assert_eq!(msg.data["label_code"], 542);
    assert_eq!(msg.data["area"], "United Kingdom");
    let links = msg.data["external_links"].as_array().unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["service"], "allmusic");
}

#[test]
fn test_parse_mb_label_line_no_discogs() {
    let line = r#"{"id":"label-mbid","name":"Indie Label","type":"Imprint","label-code":null,"life-span":{"begin":"2000","end":null,"ended":false},"area":null,"disambiguation":"small indie","relations":[]}"#;
    let msg = parse_mb_label_line(line, TEST_DUMP_VERSION).unwrap();
    assert!(msg.data["discogs_label_id"].is_null());
    assert_eq!(msg.data["name"], "Indie Label");
    assert!(msg.data["area"].is_null());
}

#[test]
fn test_parse_mb_label_line_invalid_json() {
    let result = parse_mb_label_line("{bad json", TEST_DUMP_VERSION);
    assert!(result.is_err());
}

// ─── parse_mb_release_line ───────────────────────────────────────────────────

#[test]
fn test_parse_mb_release_line_with_discogs() {
    let line = r#"{"id":"c7b9bcd3-a23e-476b-be7f-f8e96c54b6a2","title":"Abbey Road","barcode":"077774644228","status":"Official","release-group":{"id":"1dc4c347-a1db-32aa-b14f-bc9cc507b843"},"relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/release/5027187"}},{"type":"youtube","target-type":"url","url":{"resource":"https://www.youtube.com/watch?v=abc"}}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    assert_eq!(msg.id, "c7b9bcd3-a23e-476b-be7f-f8e96c54b6a2");
    assert_eq!(msg.data["discogs_release_id"], 5_027_187);
    assert_eq!(msg.data["name"], "Abbey Road");
    assert_eq!(msg.data["barcode"], "077774644228");
    assert_eq!(msg.data["status"], "Official");
    assert_eq!(msg.data["release_group_mbid"], "1dc4c347-a1db-32aa-b14f-bc9cc507b843");
    let links = msg.data["external_links"].as_array().unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["service"], "youtube");
}

#[test]
fn test_parse_mb_release_line_no_discogs() {
    let line =
        r#"{"id":"release-mbid","title":"Unknown Release","barcode":null,"status":"Bootleg","release-group":{"id":"group-mbid"},"relations":[]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    assert!(msg.data["discogs_release_id"].is_null());
    assert_eq!(msg.data["name"], "Unknown Release");
    assert_eq!(msg.data["status"], "Bootleg");
}

#[test]
fn test_parse_mb_release_line_invalid_json() {
    let result = parse_mb_release_line("[]", TEST_DUMP_VERSION);
    // An array is valid JSON but will produce "unknown" id — it should succeed but produce null fields
    // Actually this won't error because serde_json::from_str succeeds on arrays.
    // The function returns Ok with "unknown" id.
    assert!(result.is_ok());
}

// ─── parse_mb_release_line: media_raw ────────────────────────────────────────

#[test]
fn test_parse_mb_release_line_media_raw_single_cd() {
    let line = r#"{"id":"release-cd","title":"Single CD Release","barcode":null,"status":"Official","release-group":{"id":"rg-1"},"relations":[],"media":[{"format":"CD","format-id":"9712d52a-4509-3d4b-a1a2-67c88c643e31","position":1,"title":null,"track-count":12,"tracks":[{"id":"t1","title":"Track One"}]}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    let media = msg.data["media_raw"].as_array().unwrap();
    assert_eq!(media.len(), 1);
    assert_eq!(media[0]["format"], "CD");
    assert_eq!(media[0]["format_id"], "9712d52a-4509-3d4b-a1a2-67c88c643e31");
    assert_eq!(media[0]["position"], 1);
    assert!(media[0]["title"].is_null());
    assert_eq!(media[0]["track_count"], 12);
    // tracks must never be emitted
    assert!(media[0].get("tracks").is_none());
}

#[test]
fn test_parse_mb_release_line_media_raw_vinyl_two_mediums_position_order() {
    // A 2x12" vinyl release: two mediums, each with its own format/title/track-count,
    // preserved in position order.
    let line = r#"{"id":"release-vinyl","title":"Double Vinyl Release","barcode":null,"status":"Official","release-group":{"id":"rg-2"},"relations":[],"media":[{"format":"12\" Vinyl","format-id":"fmt-1","position":1,"title":"Side A/B","track-count":6,"tracks":[{"id":"t1"}]},{"format":"12\" Vinyl","format-id":"fmt-1","position":2,"title":"Side C/D","track-count":5,"tracks":[{"id":"t2"}]}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    let media = msg.data["media_raw"].as_array().unwrap();
    assert_eq!(media.len(), 2);
    assert_eq!(media[0]["position"], 1);
    assert_eq!(media[0]["title"], "Side A/B");
    assert_eq!(media[0]["track_count"], 6);
    assert_eq!(media[1]["position"], 2);
    assert_eq!(media[1]["title"], "Side C/D");
    assert_eq!(media[1]["track_count"], 5);
}

#[test]
fn test_parse_mb_release_line_media_raw_digital_media() {
    let line = r#"{"id":"release-digital","title":"Digital Release","barcode":null,"status":"Official","release-group":{"id":"rg-3"},"relations":[],"media":[{"format":"Digital Media","format-id":"fmt-2","position":1,"title":null,"track-count":10,"tracks":[]}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    let media = msg.data["media_raw"].as_array().unwrap();
    assert_eq!(media.len(), 1);
    assert_eq!(media[0]["format"], "Digital Media");
    assert_eq!(media[0]["track_count"], 10);
}

#[test]
fn test_parse_mb_release_line_media_raw_missing_format() {
    // A medium lacking a `format` key: emit null, not omit the key.
    let line = r#"{"id":"release-noformat","title":"No Format Release","barcode":null,"status":"Official","release-group":{"id":"rg-4"},"relations":[],"media":[{"position":1,"title":null,"track-count":3,"tracks":[]}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    let media = msg.data["media_raw"].as_array().unwrap();
    assert_eq!(media.len(), 1);
    assert!(media[0]["format"].is_null());
    assert!(media[0]["format_id"].is_null());
    assert_eq!(media[0]["position"], 1);
    assert_eq!(media[0]["track_count"], 3);
}

#[test]
fn test_parse_mb_release_line_media_raw_no_media_field_emits_empty_list() {
    let line =
        r#"{"id":"release-mbid","title":"Unknown Release","barcode":null,"status":"Bootleg","release-group":{"id":"group-mbid"},"relations":[]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    let media = msg.data["media_raw"].as_array().unwrap();
    assert!(media.is_empty());
}

#[test]
fn test_parse_mb_release_line_media_raw_strips_discs() {
    // `discs` (per-medium disc-id listings) must never be emitted either.
    let line = r#"{"id":"release-discs","title":"Release With Discs","barcode":null,"status":"Official","release-group":{"id":"rg-5"},"relations":[],"media":[{"format":"CD","format-id":"fmt-3","position":1,"title":null,"track-count":8,"tracks":[],"discs":[{"id":"disc-1","sectors":123456}]}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();
    let media = msg.data["media_raw"].as_array().unwrap();
    assert_eq!(media.len(), 1);
    assert!(media[0].get("discs").is_none());
}

#[test]
fn test_parse_mb_release_line_media_raw_changes_sha256() {
    let base = r#"{"id":"release-hash","title":"Hash Release","barcode":null,"status":"Official","release-group":{"id":"rg-6"},"relations":[]"#;
    let line_no_media = format!("{base}}}");
    let line_with_media =
        format!(r#"{base},"media":[{{"format":"CD","format-id":"fmt-4","position":1,"title":null,"track-count":9,"tracks":[]}}]}}"#);

    let msg_no_media = parse_mb_release_line(&line_no_media, TEST_DUMP_VERSION).unwrap();
    let msg_with_media = parse_mb_release_line(&line_with_media, TEST_DUMP_VERSION).unwrap();

    assert_ne!(msg_no_media.sha256, msg_with_media.sha256, "sha256 must change when media differ");
    assert_eq!(msg_with_media.sha256, calculate_content_hash(&msg_with_media.data));
}

// ─── parse_mb_release_line: country, release_events, catalog_numbers ────────

#[test]
fn test_parse_mb_release_line_country_release_events_catalog_numbers() {
    let line = r#"{"id":"release-full","title":"Full Release","barcode":null,"country":"GB","status":"Official","release-group":{"id":"rg-7"},"relations":[],"release-events":[{"date":"1969-09-26","area":{"id":"area-1","name":"United Kingdom"}},{"date":"1969-10-01","area":{"id":"area-2","name":"United States"}}],"label-info":[{"catalog-number":"PCS 7088","label":{"id":"label-1","name":"Parlophone"}},{"catalog-number":"SO-383","label":{"id":"label-2","name":"Apple"}}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();

    assert_eq!(msg.data["country"], "GB");

    let events = msg.data["release_events"].as_array().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["date"], "1969-09-26");
    assert_eq!(events[0]["area_name"], "United Kingdom");
    assert_eq!(events[0]["area_mbid"], "area-1");
    assert_eq!(events[1]["date"], "1969-10-01");
    assert_eq!(events[1]["area_name"], "United States");
    assert_eq!(events[1]["area_mbid"], "area-2");

    let catalog_numbers = msg.data["catalog_numbers"].as_array().unwrap();
    assert_eq!(catalog_numbers.len(), 2);
    assert_eq!(catalog_numbers[0]["catalog_number"], "PCS 7088");
    assert_eq!(catalog_numbers[0]["label_mbid"], "label-1");
    assert_eq!(catalog_numbers[0]["label_name"], "Parlophone");
    assert_eq!(catalog_numbers[1]["catalog_number"], "SO-383");
    assert_eq!(catalog_numbers[1]["label_mbid"], "label-2");
    assert_eq!(catalog_numbers[1]["label_name"], "Apple");
}

#[test]
fn test_parse_mb_release_line_no_country_events_or_catalog_numbers() {
    let line = r#"{"id":"release-empty","title":"No Extras","barcode":null,"status":"Official","release-group":{"id":"rg-8"},"relations":[]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();

    assert!(msg.data["country"].is_null());
    assert!(msg.data["release_events"].as_array().unwrap().is_empty());
    assert!(msg.data["catalog_numbers"].as_array().unwrap().is_empty());
}

#[test]
fn test_parse_mb_release_line_drops_malformed_release_events_and_catalog_numbers() {
    // A release-event with neither `date` nor `area` carries nothing and is dropped;
    // a label-info entry without a `catalog-number` carries no identifier and is dropped.
    let line = r#"{"id":"release-malformed","title":"Malformed Release","barcode":null,"status":"Official","release-group":{"id":"rg-9"},"relations":[],"release-events":[{},{"date":"1970-01-01","area":{"id":"area-3","name":"France"}}],"label-info":[{"label":{"id":"label-3","name":"No Catalog Label"}},{"catalog-number":"CAT-1","label":{"id":"label-4","name":"Good Label"}}]}"#;
    let msg = parse_mb_release_line(line, TEST_DUMP_VERSION).unwrap();

    let events = msg.data["release_events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "the all-null release-event entry must be dropped");
    assert_eq!(events[0]["date"], "1970-01-01");
    assert_eq!(events[0]["area_name"], "France");

    let catalog_numbers = msg.data["catalog_numbers"].as_array().unwrap();
    assert_eq!(catalog_numbers.len(), 1, "the label-info entry without a catalog-number must be dropped");
    assert_eq!(catalog_numbers[0]["catalog_number"], "CAT-1");
    assert_eq!(catalog_numbers[0]["label_name"], "Good Label");
}

#[test]
fn test_parse_mb_release_line_country_changes_sha256() {
    let base = r#"{"id":"release-country-hash","title":"Country Hash Release","barcode":null,"status":"Official","release-group":{"id":"rg-10"},"relations":[]"#;
    let line_no_country = format!("{base}}}");
    let line_with_country = format!(r#"{base},"country":"US"}}"#);

    let msg_no_country = parse_mb_release_line(&line_no_country, TEST_DUMP_VERSION).unwrap();
    let msg_with_country = parse_mb_release_line(&line_with_country, TEST_DUMP_VERSION).unwrap();

    assert_ne!(msg_no_country.sha256, msg_with_country.sha256, "sha256 must change when country differs");
    assert_eq!(msg_with_country.sha256, calculate_content_hash(&msg_with_country.data));
}

#[test]
fn test_parse_mb_release_line_release_events_change_sha256() {
    let base = r#"{"id":"release-events-hash","title":"Events Hash Release","barcode":null,"status":"Official","release-group":{"id":"rg-11"},"relations":[]"#;
    let line_no_events = format!("{base}}}");
    let line_with_events = format!(r#"{base},"release-events":[{{"date":"1971-01-01","area":{{"id":"area-4","name":"Germany"}}}}]}}"#);

    let msg_no_events = parse_mb_release_line(&line_no_events, TEST_DUMP_VERSION).unwrap();
    let msg_with_events = parse_mb_release_line(&line_with_events, TEST_DUMP_VERSION).unwrap();

    assert_ne!(msg_no_events.sha256, msg_with_events.sha256, "sha256 must change when release_events differ");
    assert_eq!(msg_with_events.sha256, calculate_content_hash(&msg_with_events.data));
}

#[test]
fn test_parse_mb_release_line_catalog_numbers_change_sha256() {
    let base = r#"{"id":"release-catalog-hash","title":"Catalog Hash Release","barcode":null,"status":"Official","release-group":{"id":"rg-12"},"relations":[]"#;
    let line_no_catalog = format!("{base}}}");
    let line_with_catalog = format!(r#"{base},"label-info":[{{"catalog-number":"CAT-2","label":{{"id":"label-5","name":"Hash Label"}}}}]}}"#);

    let msg_no_catalog = parse_mb_release_line(&line_no_catalog, TEST_DUMP_VERSION).unwrap();
    let msg_with_catalog = parse_mb_release_line(&line_with_catalog, TEST_DUMP_VERSION).unwrap();

    assert_ne!(msg_no_catalog.sha256, msg_with_catalog.sha256, "sha256 must change when catalog_numbers differ");
    assert_eq!(msg_with_catalog.sha256, calculate_content_hash(&msg_with_catalog.data));
}

#[test]
fn test_parse_mb_release_line_true_invalid_json() {
    let result = parse_mb_release_line("definitely not json", TEST_DUMP_VERSION);
    assert!(result.is_err());
}

// ─── parse_mb_release_group_line ────────────────────────────────────────────

#[test]
fn test_parse_mb_release_group_line_with_discogs() {
    let line = r#"{"id":"1dc4c347-a1db-32aa-b14f-bc9cc507b843","title":"Abbey Road","primary-type":"Album","secondary-types":["Compilation"],"first-release-date":"1969-09-26","disambiguation":"","relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/master/23853"}},{"type":"wikipedia","target-type":"url","url":{"resource":"https://en.wikipedia.org/wiki/Abbey_Road"}}]}"#;
    let msg = parse_mb_release_group_line(line, TEST_DUMP_VERSION).unwrap();
    assert_eq!(msg.id, "1dc4c347-a1db-32aa-b14f-bc9cc507b843");
    assert_eq!(msg.data["discogs_master_id"], 23853);
    assert_eq!(msg.data["name"], "Abbey Road");
    assert_eq!(msg.data["mb_type"], "Album");
    assert_eq!(msg.data["secondary_types"], serde_json::json!(["Compilation"]));
    assert_eq!(msg.data["first_release_date"], "1969-09-26");
    // sha256 must be the content hash of the final `data` payload, not left empty.
    assert_eq!(msg.sha256, calculate_content_hash(&msg.data));
    assert_valid_sha256(&msg.sha256);
    let links = msg.data["external_links"].as_array().unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["service"], "wikipedia");
}

#[test]
fn test_parse_mb_release_group_line_no_discogs() {
    let line = r#"{"id":"rg-mbid","title":"Unknown Album","primary-type":"Album","secondary-types":[],"first-release-date":"2020","disambiguation":"test","relations":[]}"#;
    let msg = parse_mb_release_group_line(line, TEST_DUMP_VERSION).unwrap();
    assert!(msg.data["discogs_master_id"].is_null());
    assert_eq!(msg.data["name"], "Unknown Album");
    assert_eq!(msg.data["mb_type"], "Album");
}

#[test]
fn test_parse_mb_release_group_line_invalid_json() {
    let result = parse_mb_release_group_line("not valid json", TEST_DUMP_VERSION);
    assert!(result.is_err());
}

// ─── sha256 content hash: all four entity types ─────────────────────────────
//
// Every parser must set `sha256` to `calculate_content_hash(&data)` computed from
// the final `data` value, right before constructing the `DataMessage` — never an
// empty string. Each check below covers one entity type: well-formed (64 lowercase
// hex chars), deterministic for identical input, and different for differing input.

#[test]
fn test_parse_mb_artist_line_sha256_deterministic_and_differs() {
    let line_a = r#"{"id":"artist-1","name":"A","sort-name":"A","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let line_b = r#"{"id":"artist-1","name":"B","sort-name":"B","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;

    let msg_a1 = parse_mb_artist_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_a2 = parse_mb_artist_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_b = parse_mb_artist_line(line_b, TEST_DUMP_VERSION).unwrap();

    assert_valid_sha256(&msg_a1.sha256);
    assert_eq!(msg_a1.sha256, msg_a2.sha256, "identical input must hash identically");
    assert_eq!(msg_a1.sha256, calculate_content_hash(&msg_a1.data));
    assert_ne!(msg_a1.sha256, msg_b.sha256, "differing input must hash differently");
}

#[test]
fn test_parse_mb_label_line_sha256_deterministic_and_differs() {
    let line_a = r#"{"id":"label-1","name":"A","type":"Imprint","label-code":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"disambiguation":"","relations":[]}"#;
    let line_b = r#"{"id":"label-1","name":"B","type":"Imprint","label-code":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"disambiguation":"","relations":[]}"#;

    let msg_a1 = parse_mb_label_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_a2 = parse_mb_label_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_b = parse_mb_label_line(line_b, TEST_DUMP_VERSION).unwrap();

    assert_valid_sha256(&msg_a1.sha256);
    assert_eq!(msg_a1.sha256, msg_a2.sha256, "identical input must hash identically");
    assert_eq!(msg_a1.sha256, calculate_content_hash(&msg_a1.data));
    assert_ne!(msg_a1.sha256, msg_b.sha256, "differing input must hash differently");
}

#[test]
fn test_parse_mb_release_line_sha256_deterministic_and_differs() {
    let line_a = r#"{"id":"release-1","title":"A","barcode":null,"status":"Official","release-group":{"id":"rg-1"},"relations":[]}"#;
    let line_b = r#"{"id":"release-1","title":"B","barcode":null,"status":"Official","release-group":{"id":"rg-1"},"relations":[]}"#;

    let msg_a1 = parse_mb_release_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_a2 = parse_mb_release_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_b = parse_mb_release_line(line_b, TEST_DUMP_VERSION).unwrap();

    assert_valid_sha256(&msg_a1.sha256);
    assert_eq!(msg_a1.sha256, msg_a2.sha256, "identical input must hash identically");
    assert_eq!(msg_a1.sha256, calculate_content_hash(&msg_a1.data));
    assert_ne!(msg_a1.sha256, msg_b.sha256, "differing input must hash differently");
}

#[test]
fn test_parse_mb_release_group_line_sha256_deterministic_and_differs() {
    let line_a =
        r#"{"id":"rg-1","title":"A","primary-type":"Album","secondary-types":[],"first-release-date":"2020","disambiguation":"","relations":[]}"#;
    let line_b =
        r#"{"id":"rg-1","title":"B","primary-type":"Album","secondary-types":[],"first-release-date":"2020","disambiguation":"","relations":[]}"#;

    let msg_a1 = parse_mb_release_group_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_a2 = parse_mb_release_group_line(line_a, TEST_DUMP_VERSION).unwrap();
    let msg_b = parse_mb_release_group_line(line_b, TEST_DUMP_VERSION).unwrap();

    assert_valid_sha256(&msg_a1.sha256);
    assert_eq!(msg_a1.sha256, msg_a2.sha256, "identical input must hash identically");
    assert_eq!(msg_a1.sha256, calculate_content_hash(&msg_a1.data));
    assert_ne!(msg_a1.sha256, msg_b.sha256, "differing input must hash differently");
}

// ─── dump_version ────────────────────────────────────────────────────────────

/// One minimal valid line per entity kind, so a test can cover every kind the same way.
fn minimal_line(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Artists => r#"{"id":"mbid-a","name":"Artist","sort-name":"Artist","type":"Person","relations":[]}"#,
        DataType::Labels => r#"{"id":"mbid-l","name":"Label","type":"Original Production","relations":[]}"#,
        DataType::ReleaseGroups => r#"{"id":"mbid-rg","title":"Group","primary-type":"Album","relations":[]}"#,
        DataType::Releases => r#"{"id":"mbid-r","title":"Release","status":"Official","relations":[]}"#,
    }
}

fn parse_minimal(data_type: DataType, dump_version: &str) -> DataMessage {
    let line = minimal_line(data_type);
    match data_type {
        DataType::Artists => parse_mb_artist_line(line, dump_version),
        DataType::Labels => parse_mb_label_line(line, dump_version),
        DataType::ReleaseGroups => parse_mb_release_group_line(line, dump_version),
        DataType::Releases => parse_mb_release_line(line, dump_version),
    }
    .unwrap()
}

#[test]
fn test_every_entity_kind_carries_dump_version_on_the_wire() {
    for data_type in DataType::musicbrainz() {
        let wire: Value = serde_json::to_value(crate::types::Message::Data(parse_minimal(data_type, "20260101-000000"))).unwrap();
        assert_eq!(wire["type"], "data", "{data_type}");
        let field = crate::generated::catalog_contract::DUMP_VERSION_FIELD;
        assert_eq!(wire[field], "20260101-000000", "{data_type} must carry {field} as a top-level string");
    }
}

#[test]
fn test_dump_version_is_outside_the_content_hash() {
    // A record that is unchanged between two dumps must keep its hash, or consumers could
    // no longer tell "re-published" from "changed".
    for data_type in DataType::musicbrainz() {
        let older = parse_minimal(data_type, "20260101-000000");
        let newer = parse_minimal(data_type, "20260201-000000");
        assert_eq!(older.sha256, newer.sha256, "{data_type}: dump_version must not feed sha256");
        assert_ne!(older.dump_version, newer.dump_version, "{data_type}");
    }
}

#[test]
fn test_parse_mb_jsonl_file_stamps_every_message_with_dump_version() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let content = format!("{}\n{}\n", minimal_line(DataType::Labels), minimal_line(DataType::Labels).replace("mbid-l", "mbid-l2"));
    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    temp_file.write_all(&encoder.finish().unwrap()).unwrap();
    temp_file.flush().unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Labels, sender, None, "20260301-000000").unwrap().records;
    assert_eq!(count, 2);

    for _ in 0..2 {
        let msg = rt.block_on(receiver.recv()).unwrap();
        assert_eq!(msg.dump_version, "20260301-000000");
    }
}

// ─── parse_mb_jsonl_file (integration via in-memory xz) ─────────────────────

#[test]
fn test_parse_mb_jsonl_file_artists() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let line1 = r#"{"id":"mbid-1","name":"Artist One","sort-name":"One, Artist","type":"Person","gender":"Male","life-span":{"begin":"1970","end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let line2 = r#"{"id":"mbid-2","name":"Artist Two","sort-name":"Two, Artist","type":"Group","gender":null,"life-span":{"begin":"1990","end":"2000","ended":true},"area":{"name":"Berlin"},"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let content = format!("{}\n{}\n", line1, line2);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Artists, sender, None, TEST_DUMP_VERSION).unwrap().records;
    assert_eq!(count, 2);

    let msg1 = rt.block_on(receiver.recv()).unwrap();
    assert_eq!(msg1.id, "mbid-1");

    let msg2 = rt.block_on(receiver.recv()).unwrap();
    assert_eq!(msg2.id, "mbid-2");
    assert_eq!(msg2.data["area"], "Berlin");
}

#[test]
fn test_parse_mb_jsonl_file_skips_malformed_lines() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let good = r#"{"id":"ok-id","name":"Good Artist","sort-name":"Artist, Good","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let content = format!("not json at all\n{}\n{{broken}}\n", good);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let summary = parse_mb_jsonl_file(temp_file.path(), DataType::Artists, sender, None, TEST_DUMP_VERSION).unwrap();
    // Only the good line is a record; the two bad ones are counted as skipped, by line number.
    assert_eq!(summary, ParseSummary { records: 1, skipped_lines: 2, first_skipped_lines: vec![1, 3] });
    let msg = rt.block_on(receiver.recv()).unwrap();
    assert_eq!(msg.id, "ok-id");
}

/// Every skipped line is counted, but only the first `SKIPPED_LINE_SAMPLE` line numbers are
/// kept. Line numbers are physical: blank lines are not skips, but they do advance the count.
#[test]
fn test_parse_mb_jsonl_file_counts_every_skip_and_samples_line_numbers() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let good = r#"{"id":"ok-id","name":"Good Artist","sort-name":"Artist, Good","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    // Line 1 good, line 2 blank, lines 3-10 broken (8 of them), line 11 good.
    let mut lines = vec![good.to_string(), String::new()];
    lines.extend((0..8).map(|n| format!("{{broken {n}")));
    lines.push(good.to_string());
    let content = lines.join("\n") + "\n";

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    temp_file.write_all(&encoder.finish().unwrap()).unwrap();
    temp_file.flush().unwrap();

    let (sender, _receiver) = mpsc::channel(10);
    let summary = parse_mb_jsonl_file(temp_file.path(), DataType::Artists, sender, None, TEST_DUMP_VERSION).unwrap();

    assert_eq!(summary.records, 2);
    assert_eq!(summary.skipped_lines, 8);
    assert_eq!(SKIPPED_LINE_SAMPLE, 5);
    assert_eq!(summary.first_skipped_lines, vec![3, 4, 5, 6, 7]);
}

// ─── build_mbid_discogs_map_from_file ─────────────────────────────────────────

#[test]
fn test_build_mbid_discogs_map() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use xz2::write::XzEncoder;

    // Line 1: has a Discogs URL relation → should appear in map
    let line_with_discogs = r#"{"id":"artist-mbid-1","name":"Artist With Discogs","sort-name":"With Discogs, Artist","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/artist/12345"}}]}"#;
    // Line 2: no Discogs URL relation → should NOT appear in map
    let line_without_discogs = r#"{"id":"artist-mbid-2","name":"Artist Without Discogs","sort-name":"Without Discogs, Artist","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[{"type":"wikipedia","target-type":"url","url":{"resource":"https://en.wikipedia.org/wiki/Some_Artist"}}]}"#;
    let content = format!("{}\n{}\n", line_with_discogs, line_without_discogs);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let map = build_mbid_discogs_map_from_file(temp_file.path(), "artist").unwrap();
    assert_eq!(map.len(), 1);
    assert_eq!(map.get("artist-mbid-1"), Some(&12345i64));
    assert!(!map.contains_key("artist-mbid-2"));
}

// ─── enrich_relations ─────────────────────────────────────────────────────────

#[test]
fn test_enrich_relations_with_map() {
    use std::collections::HashMap;

    let mut map = HashMap::new();
    map.insert("target-mbid-1".to_string(), 200i64);

    // Relations already normalized by extract_entity_rels
    let relations = vec![
        serde_json::json!({
            "type": "member of band",
            "target_type": "artist",
            "target_mbid": "target-mbid-1"
        }),
        serde_json::json!({
            "type": "tribute",
            "target_type": "artist",
            "target_mbid": "target-mbid-2"
        }),
    ];

    let enriched = enrich_relations(relations, &map, "artists");
    assert_eq!(enriched.len(), 2);
    assert_eq!(enriched[0]["target_discogs_artist_id"], 200);
    assert!(enriched[1]["target_discogs_artist_id"].is_null());
    // Original fields preserved
    assert_eq!(enriched[0]["type"], "member of band");
    assert_eq!(enriched[1]["type"], "tribute");
}

#[test]
fn test_enrich_relations_empty() {
    use std::collections::HashMap;
    let map: HashMap<String, i64> = HashMap::new();
    let enriched = enrich_relations(vec![], &map, "artists");
    assert!(enriched.is_empty());
}

#[test]
fn test_enrich_relations_no_target_id() {
    use std::collections::HashMap;
    let mut map = HashMap::new();
    map.insert("some-mbid".to_string(), 999i64);

    // Relation with empty target_mbid — should get null
    let relations = vec![serde_json::json!({"type": "misc", "target_type": "artist", "target_mbid": ""})];
    let enriched = enrich_relations(relations, &map, "artists");
    assert_eq!(enriched.len(), 1);
    assert!(enriched[0]["target_discogs_artist_id"].is_null());
}

#[test]
fn test_enrich_relations_skips_non_matching_target_type() {
    use std::collections::HashMap;
    let mut map = HashMap::new();
    map.insert("label-mbid".to_string(), 500i64);

    // Relation with target_type "label" should not be enriched when entity_type is "artists"
    let relations = vec![serde_json::json!({"type": "misc", "target_type": "label", "target_mbid": "label-mbid"})];
    let enriched = enrich_relations(relations, &map, "artists");
    assert_eq!(enriched.len(), 1);
    // Should not have the artist enrichment field since target_type doesn't match
    assert!(enriched[0].get("target_discogs_artist_id").is_none());
}

// ─── parse_mb_jsonl_file with discogs_map ─────────────────────────────────────

#[test]
fn test_parse_mb_jsonl_file_with_discogs_map_enriches_relations() {
    use std::collections::HashMap;
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let line = r#"{"id":"mbid-artist","name":"Test Artist","sort-name":"Artist, Test","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[{"type":"collaboration","target-type":"artist","artist":{"id":"target-mbid-A","name":"Collab Artist"}}]}"#;
    let content = format!("{}\n", line);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let mut map = HashMap::new();
    map.insert("target-mbid-A".to_string(), 777i64);

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Artists, sender, Some(&map), TEST_DUMP_VERSION).unwrap().records;
    assert_eq!(count, 1);

    let msg = rt.block_on(receiver.recv()).unwrap();
    let relations = msg.data["relations"].as_array().unwrap();
    assert_eq!(relations.len(), 1);
    assert_eq!(relations[0]["target_discogs_artist_id"], 777);
    // Verify normalized format
    assert_eq!(relations[0]["target_mbid"], "target-mbid-A");
    assert_eq!(relations[0]["target_type"], "artist");
    assert_eq!(relations[0]["type"], "collaboration");
}

// ─── find_discogs_id edge case: discogs type but no url resource ─────────────

#[test]
fn test_find_discogs_id_discogs_type_but_no_url() {
    let url_rels = vec![serde_json::json!({"type": "discogs", "url": {}})];
    let result = find_discogs_id(&url_rels, "artist");
    assert!(result.is_null());
}

#[test]
fn test_find_discogs_id_discogs_type_but_empty_resource() {
    let url_rels = vec![serde_json::json!({"type": "discogs", "url": {"resource": ""}})];
    let result = find_discogs_id(&url_rels, "artist");
    assert!(result.is_null());
}

// ─── parse_mb_jsonl_file: Labels and Releases branches ──────────────────────

#[test]
fn test_parse_mb_jsonl_file_labels() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let line = r#"{"id":"label-mbid-1","name":"Test Label","type":"Original Production","label-code":100,"life-span":{"begin":"1950","end":null,"ended":false},"area":{"name":"Germany"},"disambiguation":"","relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/label/9999"}}]}"#;
    let content = format!("{}\n", line);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Labels, sender, None, TEST_DUMP_VERSION).unwrap().records;
    assert_eq!(count, 1);

    let msg = rt.block_on(receiver.recv()).unwrap();
    assert_eq!(msg.id, "label-mbid-1");
    assert_eq!(msg.data["discogs_label_id"], 9999);
    assert_eq!(msg.data["name"], "Test Label");
}

#[test]
fn test_parse_mb_jsonl_file_releases() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let line = r#"{"id":"release-mbid-1","title":"Test Album","barcode":"1234567890","status":"Official","release-group":{"id":"rg-mbid-1"},"relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/release/55555"}}]}"#;
    let content = format!("{}\n", line);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Releases, sender, None, TEST_DUMP_VERSION).unwrap().records;
    assert_eq!(count, 1);

    let msg = rt.block_on(receiver.recv()).unwrap();
    assert_eq!(msg.id, "release-mbid-1");
    assert_eq!(msg.data["discogs_release_id"], 55555);
    assert_eq!(msg.data["name"], "Test Album");
}

// ─── parse_mb_jsonl_file: empty lines mixed with valid data ─────────────────

#[test]
fn test_parse_mb_jsonl_file_with_empty_lines() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    let good = r#"{"id":"ok-id","name":"Good Artist","sort-name":"Artist, Good","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    // Mix empty lines, whitespace-only lines, and valid data
    let content = format!("\n\n{}\n   \n\n", good);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (sender, mut receiver) = mpsc::channel(10);
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Artists, sender, None, TEST_DUMP_VERSION).unwrap().records;
    assert_eq!(count, 1);

    let msg = rt.block_on(receiver.recv()).unwrap();
    assert_eq!(msg.id, "ok-id");
}

// ─── build_mbid_discogs_map_from_file: malformed lines ──────────────────────

#[test]
fn test_build_mbid_discogs_map_with_malformed_lines() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use xz2::write::XzEncoder;

    let valid_line =
        r#"{"id":"mbid-good","relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/artist/42"}}]}"#;
    let no_id_line =
        r#"{"name":"no id field","relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/artist/99"}}]}"#;
    let invalid_json = "not json at all";
    // Mix: valid, invalid JSON, empty line, line with no id, valid again
    let content = format!("{}\n{}\n\n{}\n{}\n", valid_line, invalid_json, no_id_line, valid_line);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    let map = build_mbid_discogs_map_from_file(temp_file.path(), "artist").unwrap();
    // Only the valid line with id should appear (duplicated = 1 entry)
    assert_eq!(map.len(), 1);
    assert_eq!(map.get("mbid-good"), Some(&42i64));
}

#[test]
fn test_build_mbid_discogs_map_nonexistent_file() {
    let result = build_mbid_discogs_map_from_file(std::path::Path::new("/tmp/nonexistent-file.jsonl.xz"), "artist");
    assert!(result.is_err());
}

// ─── parse_mb_jsonl_file: receiver dropped ──────────────────────────────────

#[test]
fn test_parse_mb_jsonl_file_receiver_dropped() {
    use std::io::Write;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;
    use xz2::write::XzEncoder;

    // Create a file with multiple valid lines
    let line = r#"{"id":"mbid-1","name":"Artist","sort-name":"Artist","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let content = format!("{}\n{}\n{}\n{}\n{}\n", line, line, line, line, line);

    let mut temp_file = NamedTempFile::new().unwrap();
    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    temp_file.write_all(&compressed).unwrap();
    temp_file.flush().unwrap();

    // Create channel and immediately drop receiver
    let (sender, receiver) = mpsc::channel(1);
    drop(receiver);

    // Should stop gracefully without error — returns count of records sent before drop
    let count = parse_mb_jsonl_file(temp_file.path(), DataType::Artists, sender, None, TEST_DUMP_VERSION).unwrap().records;
    // Count should be 0 since the very first blocking_send should fail (receiver dropped)
    assert_eq!(count, 0);
}

// ─── truncated/corrupt .jsonl.xz: read errors must be fatal, not busy-loop ──────
//
// Regression for parse_mb_jsonl_file and build_mbid_discogs_map_from_file. A
// corrupt or truncated xz stream makes XzDecoder return the *same* io::Error on
// every subsequent read; the old `continue` arm spun forever at 100% CPU. Both
// functions must instead surface the error. Each test runs the call on a worker thread and asserts it
// TERMINATES within a timeout — a reintroduced busy-loop would never return and
// fail the recv_timeout rather than hanging CI indefinitely.

/// Build a valid xz stream from `content`, then truncate the compressed bytes so
/// the decoder hits a premature-EOF error partway through the stream.
fn truncated_xz_bytes(content: &str) -> Vec<u8> {
    use std::io::Write;
    use xz2::write::XzEncoder;

    let mut encoder = XzEncoder::new(Vec::new(), 1);
    encoder.write_all(content.as_bytes()).unwrap();
    let compressed = encoder.finish().unwrap();
    // Drop the trailing quarter of the stream (index + footer + tail of the block)
    // so the decoder never reaches StreamEnd and returns a persistent read error.
    let keep = (compressed.len() * 3) / 4;
    compressed[..keep].to_vec()
}

#[test]
fn test_build_mbid_discogs_map_truncated_xz_is_fatal_not_busyloop() {
    use std::io::Write;
    use std::sync::mpsc;
    use std::time::Duration;
    use tempfile::NamedTempFile;

    // Many lines so the compressed stream is large enough to truncate mid-body.
    let line = r#"{"id":"mbid-x","relations":[{"type":"discogs","target-type":"url","url":{"resource":"https://www.discogs.com/artist/42"}}]}"#;
    let content = std::iter::repeat_n(line, 500).collect::<Vec<_>>().join("\n") + "\n";

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(&truncated_xz_bytes(&content)).unwrap();
    temp_file.flush().unwrap();
    let path = temp_file.path().to_path_buf();

    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let result = build_mbid_discogs_map_from_file(&path, "artist");
        let _ = tx.send(result.is_err());
    });

    match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(is_err) => assert!(is_err, "truncated xz must yield Err, not Ok"),
        Err(_) => panic!("build_mbid_discogs_map_from_file busy-looped on a truncated xz stream (never returned)"),
    }
}

#[test]
fn test_parse_mb_jsonl_file_truncated_xz_is_fatal_not_busyloop() {
    use std::io::Write;
    use std::sync::mpsc as std_mpsc;
    use std::time::Duration;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc;

    let line = r#"{"id":"mbid-1","name":"Artist","sort-name":"Artist","type":"Person","gender":null,"life-span":{"begin":null,"end":null,"ended":false},"area":null,"begin-area":null,"end-area":null,"disambiguation":"","aliases":[],"tags":[],"relations":[]}"#;
    let content = std::iter::repeat_n(line, 500).collect::<Vec<_>>().join("\n") + "\n";

    let mut temp_file = NamedTempFile::new().unwrap();
    temp_file.write_all(&truncated_xz_bytes(&content)).unwrap();
    temp_file.flush().unwrap();
    let path = temp_file.path().to_path_buf();

    let (tx, rx) = std_mpsc::channel();
    std::thread::spawn(move || {
        // Generous channel so blocking_send never blocks; we want the read error, not backpressure.
        let (sender, _receiver) = mpsc::channel(100_000);
        // Keep the receiver alive for the duration of the parse.
        let result = parse_mb_jsonl_file(&path, DataType::Artists, sender, None, TEST_DUMP_VERSION);
        let _ = tx.send(result.is_err());
        drop(_receiver);
    });

    match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(is_err) => assert!(is_err, "truncated xz must yield Err, not Ok"),
        Err(_) => panic!("parse_mb_jsonl_file busy-looped on a truncated xz stream (never returned)"),
    }
}

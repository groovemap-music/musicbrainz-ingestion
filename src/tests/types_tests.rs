use super::*;
use crate::generated::catalog_contract::ENTITY_TYPES;

#[test]
fn data_type_vocabulary_matches_versioned_contract() {
    let musicbrainz: Vec<&str> = DataType::musicbrainz().iter().map(DataType::as_str).collect();
    assert_eq!(musicbrainz, ENTITY_TYPES);
}
use serde_json::{Map, json};

#[test]
fn test_data_type_conversion() {
    assert_eq!(DataType::from_str("artists"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("LABELS"), Ok(DataType::Labels));
    assert!(DataType::from_str("unknown").is_err());
    assert_eq!(DataType::Artists.as_str(), "artists");
}

#[test]
fn test_data_type_all_types() {
    assert_eq!(DataType::from_str("artists"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("labels"), Ok(DataType::Labels));
    assert_eq!(DataType::from_str("releases"), Ok(DataType::Releases));
}

#[test]
fn test_data_type_case_insensitive() {
    assert_eq!(DataType::from_str("ARTISTS"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("Artists"), Ok(DataType::Artists));
    assert_eq!(DataType::from_str("aRtIsTs"), Ok(DataType::Artists));
}

#[test]
fn test_data_type_invalid() {
    assert!(DataType::from_str("invalid").is_err());
    assert!(DataType::from_str("").is_err());
    assert!(DataType::from_str("artist").is_err()); // singular
}

#[test]
fn test_data_type_as_str() {
    assert_eq!(DataType::Artists.as_str(), "artists");
    assert_eq!(DataType::Labels.as_str(), "labels");
    assert_eq!(DataType::ReleaseGroups.as_str(), "release-groups");
    assert_eq!(DataType::Releases.as_str(), "releases");
}

#[test]
fn test_data_type_display() {
    assert_eq!(format!("{}", DataType::Artists), "artists");
    assert_eq!(format!("{}", DataType::Labels), "labels");
    assert_eq!(format!("{}", DataType::ReleaseGroups), "release-groups");
    assert_eq!(format!("{}", DataType::Releases), "releases");
}

#[test]
fn test_data_type_all() {
    let all = DataType::all();
    assert_eq!(all.len(), 4);
    assert!(all.contains(&DataType::Artists));
    assert!(all.contains(&DataType::Labels));
    assert!(all.contains(&DataType::ReleaseGroups));
    assert!(all.contains(&DataType::Releases));
}

#[test]
fn test_extraction_progress() {
    let mut progress = ExtractionProgress::default();
    progress.increment(DataType::Artists);
    progress.increment(DataType::Artists);
    progress.increment(DataType::Labels);

    assert_eq!(progress.get(DataType::Artists), 2);
    assert_eq!(progress.get(DataType::Labels), 1);
    assert_eq!(progress.total(), 3);
}

#[test]
fn test_extraction_progress_all_types() {
    let mut progress = ExtractionProgress::default();
    progress.increment(DataType::Artists);
    progress.increment(DataType::Labels);
    progress.increment(DataType::ReleaseGroups);
    progress.increment(DataType::Releases);

    assert_eq!(progress.get(DataType::Artists), 1);
    assert_eq!(progress.get(DataType::Labels), 1);
    assert_eq!(progress.get(DataType::ReleaseGroups), 1);
    assert_eq!(progress.get(DataType::Releases), 1);
    assert_eq!(progress.total(), 4);
}

#[test]
fn test_extraction_progress_default() {
    let progress = ExtractionProgress::default();
    assert_eq!(progress.artists, 0);
    assert_eq!(progress.labels, 0);
    assert_eq!(progress.release_groups, 0);
    assert_eq!(progress.releases, 0);
    assert_eq!(progress.total(), 0);
}

#[test]
fn test_message_serialization() {
    let data_msg = DataMessage {
        id: "123".to_string(),
        sha256: "abc".to_string(),
        data: serde_json::json!({"test": "value"}),
        dump_version: "20260101".to_string(),
        raw_xml: None,
    };

    let serialized = serde_json::to_string(&data_msg).unwrap();
    let deserialized: DataMessage = serde_json::from_str(&serialized).unwrap();

    assert_eq!(deserialized.id, "123");
    assert_eq!(deserialized.sha256, "abc");
    assert_eq!(deserialized.dump_version, "20260101");
}

#[test]
fn test_data_message_serializes_dump_version_beside_flattened_fields() {
    let data_msg = DataMessage {
        id: "1".to_string(),
        sha256: "h".to_string(),
        dump_version: "20260101".to_string(),
        data: serde_json::json!({"name": "n"}),
        raw_xml: None,
    };

    let wire = serde_json::to_value(Message::Data(data_msg)).unwrap();

    assert_eq!(wire, serde_json::json!({"type": "data", "id": "1", "sha256": "h", "dump_version": "20260101", "name": "n"}));
}

#[test]
fn test_file_complete_message() {
    let msg = FileCompleteMessage {
        data_type: "artists".to_string(),
        timestamp: Utc::now(),
        total_processed: 1000,
        file: "test.xml".to_string(),
        skipped_lines: 0,
    };

    assert_eq!(msg.data_type, "artists");
    assert_eq!(msg.total_processed, 1000);
    assert_eq!(msg.file, "test.xml");
}

#[test]
fn test_message_enum_data() {
    let data_msg = DataMessage {
        id: "1".to_string(),
        sha256: "hash".to_string(),
        data: serde_json::json!({}),
        dump_version: "20260101".to_string(),
        raw_xml: None,
    };

    let message = Message::Data(data_msg);
    match message {
        Message::Data(msg) => assert_eq!(msg.id, "1"),
        _ => panic!("Expected Data variant"),
    }
}

#[test]
fn test_message_enum_file_complete() {
    let file_msg = FileCompleteMessage {
        data_type: "labels".to_string(),
        timestamp: Utc::now(),
        total_processed: 500,
        file: "test.xml".to_string(),
        skipped_lines: 0,
    };

    let message = Message::FileComplete(file_msg);
    match message {
        Message::FileComplete(msg) => assert_eq!(msg.total_processed, 500),
        _ => panic!("Expected FileComplete variant"),
    }
}

#[test]
fn test_message_enum_extraction_complete() {
    let mut record_counts = std::collections::HashMap::new();
    record_counts.insert("artists".to_string(), 9957079);
    record_counts.insert("labels".to_string(), 2349729);

    let msg = ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: Utc::now(),
        started_at: Utc::now(),
        record_counts,
        skipped_line_counts: Default::default(),
    };

    let message = Message::ExtractionComplete(msg);
    match message {
        Message::ExtractionComplete(m) => {
            assert_eq!(m.version, "20260101");
            assert_eq!(m.record_counts["artists"], 9957079);
            assert_eq!(m.record_counts["labels"], 2349729);
        }
        _ => panic!("Expected ExtractionComplete variant"),
    }
}

#[test]
fn test_extraction_complete_serialization_format() {
    let mut record_counts = std::collections::HashMap::new();
    record_counts.insert("artists".to_string(), 100);

    let msg = ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: Utc::now(),
        started_at: Utc::now(),
        record_counts,
        skipped_line_counts: Default::default(),
    };

    let message = Message::ExtractionComplete(msg);
    let json_str = serde_json::to_string(&message).unwrap();

    assert!(json_str.contains(r#""type":"extraction_complete""#), "Expected type tag, got: {}", json_str);
    assert!(json_str.contains(r#""version":"20260101""#), "Expected version field, got: {}", json_str);
    assert!(json_str.contains(r#""started_at""#), "Expected started_at field, got: {}", json_str);
    assert!(json_str.contains(r#""record_counts""#), "Expected record_counts field, got: {}", json_str);
}

#[test]
fn test_musicbrainz_types() {
    let mb_types = DataType::musicbrainz();
    assert_eq!(mb_types.len(), 4);
    assert!(mb_types.contains(&DataType::Artists));
    assert!(mb_types.contains(&DataType::Labels));
    assert!(mb_types.contains(&DataType::ReleaseGroups));
    assert!(mb_types.contains(&DataType::Releases));
}

#[test]
fn test_calculate_content_hash_deterministic() {
    let record = json!({"id": "123", "name": "Test"});
    let hash1 = calculate_content_hash(&record);
    let hash2 = calculate_content_hash(&record);

    assert_eq!(hash1, hash2);
    assert_eq!(hash1.len(), 64); // SHA256 hex string length
}

#[test]
fn test_calculate_content_hash_different_records() {
    let record1 = json!({"id": "123"});
    let record2 = json!({"id": "456"});

    let hash1 = calculate_content_hash(&record1);
    let hash2 = calculate_content_hash(&record2);

    assert_ne!(hash1, hash2);
}

#[test]
fn test_calculate_content_hash_empty_value() {
    let null_hash = calculate_content_hash(&serde_json::Value::Null);
    assert_eq!(null_hash.len(), 64);

    let empty_obj_hash = calculate_content_hash(&serde_json::Value::Object(Map::new()));
    assert_eq!(empty_obj_hash.len(), 64);

    // Null and empty object should produce different hashes
    assert_ne!(null_hash, empty_obj_hash);
}

#[test]
fn test_control_messages_carry_skipped_line_counts_on_the_wire() {
    let file = FileCompleteMessage {
        data_type: "artists".to_string(),
        timestamp: Utc::now(),
        total_processed: 7,
        file: "artist.jsonl.xz".to_string(),
        skipped_lines: 3,
    };
    let wire = serde_json::to_value(Message::FileComplete(file)).unwrap();
    assert_eq!(wire["total_processed"], 7);
    assert_eq!(wire["skipped_lines"], 3);

    let mut skipped_line_counts = std::collections::HashMap::new();
    skipped_line_counts.insert("artists".to_string(), 3);
    let extraction = ExtractionCompleteMessage {
        version: "20260101".to_string(),
        timestamp: Utc::now(),
        started_at: Utc::now(),
        record_counts: std::collections::HashMap::from([("artists".to_string(), 7)]),
        skipped_line_counts,
    };
    let wire = serde_json::to_value(Message::ExtractionComplete(extraction)).unwrap();
    assert_eq!(wire["skipped_line_counts"]["artists"], 3);
}

#[test]
fn test_control_messages_from_before_skipped_line_counts_still_deserialize() {
    let file: FileCompleteMessage =
        serde_json::from_str(r#"{"data_type":"artists","timestamp":"2000-01-01T00:00:00Z","total_processed":1,"file":"artist.jsonl.xz"}"#).unwrap();
    assert_eq!(file.skipped_lines, 0);

    let extraction: ExtractionCompleteMessage = serde_json::from_str(
        r#"{"version":"v","timestamp":"2000-01-01T00:00:00Z","started_at":"2000-01-01T00:00:00Z","record_counts":{"artists":1}}"#,
    )
    .unwrap();
    assert!(extraction.skipped_line_counts.is_empty());
}

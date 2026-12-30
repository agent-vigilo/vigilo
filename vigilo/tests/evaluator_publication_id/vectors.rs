//! Frozen syntax and serialization contracts.
use super::*;
#[test]
fn canonical_publication_vectors() -> Result<()> {
    let vectors: Value = serde_json::from_str(VECTORS)?;
    let rows = vectors["valid"].as_array().unwrap();
    assert_eq!(rows.len(), 28);
    for row in rows {
        let text = row["publication_id"].as_str().unwrap();
        let pin = text.parse::<PublicationId>()?;
        assert_eq!(pin.to_string(), text);
        assert_eq!(serde_json::to_value(pin)?, text);
        assert_eq!(
            serde_json::from_value::<PublicationId>(row["publication_id"].clone())?,
            pin
        );
    }
    let edits = vectors["reject_overrides"].as_array().unwrap();
    assert_eq!(edits.len(), 23);

    for edit in edits {
        let value = edit["value"].as_str().unwrap();
        match edit["field"].as_str().unwrap() {
            "publication_id" if rows.iter().any(|row| row["publication_id"] == value) => {
                assert_ne!(
                    value.parse::<PublicationId>()?,
                    rows[0]["publication_id"].as_str().unwrap().parse()?
                );
            }
            "publication_id" => {
                assert!(value.parse::<PublicationId>().is_err(), "{edit}");
                assert!(serde_json::from_value::<PublicationId>(edit["value"].clone()).is_err());
            }
            "signed_reference" => continue, // Exercised with real signatures in proofs.
            "original_key_id" => assert!(
                PublisherSignature::new(value, &[0; 4627]).is_err(),
                "{edit}"
            ),
            "archive_blake3" => assert!(
                format!("v1:{value}").parse::<PublicationId>().is_err(),
                "{edit}"
            ),
            _ => panic!("unknown override {edit}"),
        }
    }
    Ok(())
}

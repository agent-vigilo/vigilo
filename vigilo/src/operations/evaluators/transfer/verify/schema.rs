//! Decode bounded, ordered objects directly from the authenticated bytes.
//! Serde also accepts positional arrays for structs, so require JSON objects
//! explicitly. A missing cases field is distinct from explicit null.
use std::fmt;

use serde::{
    Deserialize,
    Deserializer,
    de::{
        self,
        DeserializeOwned,
        SeqAccess,
        Visitor,
    },
};
use serde_json::value::RawValue;

use super::super::{
    Commitments,
    Entry,
    PublicationEvidence,
};
use crate::contracts::evaluator_abi::MAX_DEPENDENCIES;

fn object<T: DeserializeOwned, E: de::Error>(raw: &RawValue) -> Result<T, E> {
    if !raw.get().starts_with('{') {
        return Err(E::custom("expected transfer object"));
    }
    serde_json::from_str(raw.get()).map_err(E::custom)
}

pub(in crate::operations::evaluators::transfer) fn entries<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Vec<Entry>, D::Error> {
    struct Entries;
    impl<'de> Visitor<'de> for Entries {
        type Value = Vec<Entry>;
        fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
            out.write_str("1..=256 transfer publications")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<Entry>, A::Error> {
            let mut entries = Vec::new();
            while let Some(raw) = seq.next_element::<&RawValue>()? {
                if entries.len() >= MAX_DEPENDENCIES {
                    return Err(de::Error::custom("too many transfer publications"));
                }
                entries.push(object(raw)?);
            }
            if entries.is_empty() {
                return Err(de::Error::custom("empty evaluator transfer"));
            }
            Ok(entries)
        }
    }
    d.deserialize_seq(Entries)
}

pub(in crate::operations::evaluators::transfer) fn evidence<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<PublicationEvidence, D::Error> {
    let raw = <&RawValue>::deserialize(d)?;
    object(raw)
}

pub(in crate::operations::evaluators::transfer) fn commitments<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<Commitments>, D::Error> {
    Option::<&RawValue>::deserialize(d)?.map(object).transpose()
}

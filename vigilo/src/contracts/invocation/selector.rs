//! Bounded selectors shared by case projections and response evidence. Keys and
//! indexes stay distinct after parsing, including during authorization. Object
//! construction borrows selected values so repeated selections cannot amplify
//! memory use before the caller's bounded serializer runs.
use std::collections::BTreeMap;

use serde::{
    Deserialize,
    Deserializer,
    Serialize,
    de::{
        Error,
        MapAccess,
        Visitor,
    },
};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Segment {
    Key(String),
    Index(usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Selector {
    spelling: String,
    #[serde(skip)]
    segments: Vec<Segment>,
}

impl Selector {
    /// An empty advanced selection refers to the current item itself.
    pub(crate) fn relative(spelling: String) -> Result<Self, String> {
        if spelling.is_empty() {
            Ok(Self {
                spelling,
                segments: Vec::new(),
            })
        } else {
            Self::new(spelling)
        }
    }
    pub fn new(spelling: String) -> Result<Self, String> {
        const INVALID: &str = "invalid selector (use fields, quoted keys or zero-based indexes)";
        if spelling.is_empty() || spelling.len() > 4096 {
            return Err("selector requires 1..=4096 bytes".into());
        }
        let mut tail = spelling.as_str();
        let mut segments = Vec::new();
        while !tail.is_empty() {
            if segments.len() == 64 {
                return Err("selector exceeds 64 segments".into());
            }
            if let Some(inner) = tail.strip_prefix('[') {
                if inner.starts_with('"') {
                    let mut stream =
                        serde_json::Deserializer::from_str(inner).into_iter::<String>();
                    let key = stream.next().and_then(Result::ok).ok_or(INVALID)?;
                    tail = inner[stream.byte_offset()..]
                        .strip_prefix(']')
                        .ok_or(INVALID)?;
                    segments.push(Segment::Key(key));
                } else {
                    let (index, rest) = inner.split_once(']').ok_or(INVALID)?;
                    if (index.starts_with('0') && index.len() > 1)
                        || !index.bytes().all(|b| b.is_ascii_digit())
                    {
                        return Err(INVALID.into());
                    }
                    let index = index
                        .parse::<usize>()
                        .ok()
                        .filter(|n| *n <= 999_999)
                        .ok_or(INVALID)?;
                    segments.push(Segment::Index(index));
                    tail = rest;
                }
            } else {
                if !segments.is_empty() {
                    tail = tail.strip_prefix('.').ok_or(INVALID)?;
                }
                let end = tail.find(['.', '[']).unwrap_or(tail.len());
                let key = &tail[..end];
                if key.is_empty()
                    || !key.bytes().enumerate().all(|(i, b)| {
                        b.is_ascii_alphabetic()
                            || b == b'_'
                            || (i > 0 && (b.is_ascii_digit() || b == b'-'))
                    })
                {
                    return Err(INVALID.into());
                }
                segments.push(Segment::Key(key.into()));
                tail = &tail[end..];
            }
        }
        Ok(Self { spelling, segments })
    }
    pub fn segments(&self) -> &[Segment] {
        &self.segments
    }
    /// Select without coercing numeric object keys to array indexes.
    pub fn lookup<'a>(
        mut value: &'a Value,
        segments: &[Segment],
    ) -> Result<Option<&'a Value>, &'static str> {
        for segment in segments {
            let next = match (value, segment) {
                (Value::Object(map), Segment::Key(k)) => map.get(k),
                (Value::Array(array), Segment::Index(i)) => array.get(*i),
                _ => return Err("selector traverses an incompatible value"),
            };
            let Some(v) = next else { return Ok(None) };
            value = v;
        }
        Ok(Some(value))
    }
}
impl<'de> Deserialize<'de> for Selector {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(d)?).map_err(D::Error::custom)
    }
}

/// Destination names stay literal until the encoder selects object or form rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Fields {
    fields: BTreeMap<String, Selector>,
    #[serde(skip)]
    destinations: Result<Vec<Vec<String>>, &'static str>,
}

impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Entries;
        impl<'de> Visitor<'de> for Entries {
            type Value = Fields;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a mapping of destinations to selectors")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Fields, A::Error> {
                let mut fields = BTreeMap::new();
                while let Some((key, value)) = map.next_entry::<String, Selector>()? {
                    if fields.len() >= 128
                        || key.is_empty()
                        || key.len() > 4096
                        || fields.insert(key, value).is_some()
                    {
                        return Err(A::Error::custom(
                            "invalid or duplicate mapping field (maximum 128 fields)",
                        ));
                    }
                }
                if fields.is_empty() {
                    return Err(A::Error::custom("mapping cannot be empty"));
                }
                Ok(Fields {
                    destinations: destinations(fields.keys()),
                    fields,
                })
            }
        }
        d.deserialize_map(Entries)
    }
}

/// Compile JSON paths once. Form encoders use the literal names even when
/// those names would not form a valid set of object destinations.
fn destinations<'a>(
    keys: impl Iterator<Item = &'a String>,
) -> Result<Vec<Vec<String>>, &'static str> {
    let paths = keys
        .map(|key| {
            Selector::new(key.clone())
                .map_err(|_| "invalid mapping destination")?
                .segments
                .into_iter()
                .map(|s| match s {
                    Segment::Key(k) => Ok(k),
                    Segment::Index(_) => Err("array destinations are unsupported"),
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut ordered = paths.iter().collect::<Vec<_>>();
    ordered.sort_unstable();
    if ordered.windows(2).any(|pair| pair[1].starts_with(pair[0])) {
        return Err("overlapping mapping destinations");
    }
    Ok(paths)
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum Projection<'a, T> {
    Object(BTreeMap<&'a str, Self>),
    Leaf(T),
}

impl Fields {
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Selector)> {
        self.fields.iter().map(|(k, v)| (k.as_str(), v))
    }
    pub fn validate_object(&self) -> Result<(), &'static str> {
        self.destinations.as_ref().map(|_| ()).map_err(|e| *e)
    }

    /// Build a borrowed projection from validated paths without copying values.
    pub fn project<T, E>(
        &self,
        invalid: E,
        mut select: impl FnMut(usize, &Selector) -> Result<T, E>,
    ) -> Result<Projection<'_, T>, E> {
        let paths = self.destinations.as_ref().map_err(|_| invalid)?;
        let mut root = Projection::Object(BTreeMap::new());
        for (index, (path, source)) in paths.iter().zip(self.fields.values()).enumerate() {
            let value = select(index, source)?;
            let mut node = &mut root;
            for (i, key) in path.iter().enumerate() {
                let Projection::Object(map) = node else {
                    unreachable!("validated paths never overlap")
                };
                if i + 1 == path.len() {
                    map.insert(key, Projection::Leaf(value));
                    break;
                }
                node = map
                    .entry(key)
                    .or_insert_with(|| Projection::Object(BTreeMap::new()));
            }
        }
        Ok(root)
    }
}

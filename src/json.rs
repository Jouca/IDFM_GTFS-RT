//! A compact, read-only JSON tree for the SIRI-Lite payload.
//!
//! The payload runs to hundreds of megabytes, mostly made of tiny objects such as
//! `{"value": ...}`. `serde_json::Value` gives each of them its own hash table and copies every field name, which
//! made one cycle cost several gigabytes. Here an object holds just its entries, and the field
//! names, repeated millions of times, are shared.

use std::cell::RefCell;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Deserializer, Serialize};

#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    String(Box<str>),
    Array(Box<[Node]>),
    /// In document order.
    Object(Box<[(Arc<str>, Node)]>),
}

impl Node {
    /// The value of a field of an object, the last one when the name is repeated.
    pub fn get(&self, field: &str) -> Option<&Node> {
        match self {
            Node::Object(entries) => entries.iter().rev().find(|(name, _)| &**name == field).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Follows a `/`-separated path of field names and array indexes.
    pub fn pointer(&self, path: &str) -> Option<&Node> {
        path.split('/').skip(1).try_fold(self, |node, part| match node {
            Node::Array(items) => items.get(part.parse::<usize>().ok()?),
            _ => node.get(part),
        })
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Node::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Node]> {
        match self {
            Node::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Node::Integer(n) => Some(*n),
            _ => None,
        }
    }
}

thread_local! {
    /// The field names met so far: a few dozen in SIRI.
    static NAMES: RefCell<HashSet<Arc<str>>> = RefCell::default();
}

/// Beyond this many names the payload is not what we expect: stop remembering them.
const MAX_SHARED_NAMES: usize = 4096;

fn shared(name: &str) -> Arc<str> {
    NAMES.with_borrow_mut(|names| {
        if let Some(known) = names.get(name) {
            return known.clone();
        }
        let name: Arc<str> = name.into();
        if names.len() < MAX_SHARED_NAMES {
            names.insert(name.clone());
        }
        name
    })
}

struct Name;

impl<'de> DeserializeSeed<'de> for Name {
    type Value = Arc<str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Name {
    type Value = Arc<str>;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a field name")
    }

    fn visit_str<E>(self, name: &str) -> Result<Self::Value, E> {
        Ok(shared(name))
    }
}

struct NodeVisitor;

impl<'de> Visitor<'de> for NodeVisitor {
    type Value = Node;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_unit<E>(self) -> Result<Node, E> {
        Ok(Node::Null)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Node, E> {
        Ok(Node::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Node, E> {
        Ok(Node::Integer(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Node, E> {
        Ok(i64::try_from(value).map_or(Node::Float(value as f64), Node::Integer))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Node, E> {
        Ok(Node::Float(value))
    }

    fn visit_str<E>(self, value: &str) -> Result<Node, E> {
        Ok(Node::String(value.into()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Node, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Node::Array(items.into_boxed_slice()))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Node, A::Error> {
        let mut entries = Vec::new();
        while let Some(name) = map.next_key_seed(Name)? {
            entries.push((name, map.next_value()?));
        }
        Ok(Node::Object(entries.into_boxed_slice()))
    }
}

impl<'de> Deserialize<'de> for Node {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Node, D::Error> {
        deserializer.deserialize_any(NodeVisitor)
    }
}

impl Serialize for Node {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Node::Null => serializer.serialize_unit(),
            Node::Bool(b) => serializer.serialize_bool(*b),
            Node::Integer(n) => serializer.serialize_i64(*n),
            Node::Float(n) => serializer.serialize_f64(*n),
            Node::String(s) => serializer.serialize_str(s),
            Node::Array(items) => items.serialize(serializer),
            Node::Object(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (name, value) in entries {
                    map.serialize_entry(&**name, value)?;
                }
                map.end()
            }
        }
    }
}

#[cfg(test)]
impl From<serde_json::Value> for Node {
    fn from(value: serde_json::Value) -> Node {
        serde_json::from_value(value).expect("any JSON value is a node")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reads_like_the_json_it_comes_from() {
        let text = r#"{"a":{"value":"x"},"list":[{"Order":2},null,true,1.5,-3],"a2":"é\n"}"#;
        let node: Node = serde_json::from_str(text).unwrap();
        assert_eq!(node.pointer("/a/value").and_then(Node::as_str), Some("x"));
        assert_eq!(node.pointer("/list/0/Order").and_then(Node::as_i64), Some(2));
        assert_eq!(node.get("list").and_then(Node::as_array).map(<[Node]>::len), Some(5));
        assert_eq!(node.get("a2").and_then(Node::as_str), Some("é\n"));
        assert!(node.get("absent").is_none() && node.pointer("/list/9").is_none());
        assert_eq!(serde_json::to_string(&node).unwrap(), text);
    }

    #[test]
    fn a_repeated_field_keeps_its_last_value() {
        let node: Node = serde_json::from_str(r#"{"a":1,"a":2}"#).unwrap();
        assert_eq!(node.get("a").and_then(Node::as_i64), Some(2));
        assert_eq!(Node::from(json!({"b": 1})).get("b"), Some(&Node::Integer(1)));
    }
}

use std::collections::{BTreeMap, HashMap};
use std::mem::discriminant;

use serde_derive::{Deserialize, Serialize};
/// Implements various sharding functions.
use sha1::{Digest, Sha1};
use uuid::Uuid;

/// See: <https://github.com/postgres/postgres/blob/27b77ecf9f4d5be211900eda54d8155ada50d696/src/include/catalog/partition.h#L20>.
const PARTITION_HASH_SEED: u64 = 0x7A5B22367996DCFD;

/// A sharding key. Keys of different types are never equal: `Int(42)` isn't
/// `Text("42")`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Key {
    Int(i64),
    Uuid(Uuid),
    Text(String),
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Key::Int(key) => key.fmt(f),
            Key::Uuid(key) => key.fmt(f),
            Key::Text(key) => key.fmt(f),
        }
    }
}

/// The type of a pool's sharding keys (`sharding_key_type`): how a key is
/// read from a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyType {
    /// `smallint`, `integer` or `bigint`.
    #[default]
    Int,
    Uuid,
    /// `text` or `varchar`.
    Text,
}

impl std::fmt::Display for KeyType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            KeyType::Int => "int",
            KeyType::Uuid => "uuid",
            KeyType::Text => "text",
        })
    }
}

impl KeyType {
    /// The key type of a column, from its type's OID in `pg_type`.
    pub fn of(oid: &str) -> Option<KeyType> {
        match oid {
            "20" | "21" | "23" => Some(KeyType::Int),
            "2950" => Some(KeyType::Uuid),
            "25" | "1043" => Some(KeyType::Text),
            _ => None,
        }
    }

    /// A key written as text.
    pub fn key(self, text: &str) -> Option<Key> {
        match self {
            KeyType::Int => text.parse().ok().map(Key::Int),
            KeyType::Uuid => text.parse().ok().map(Key::Uuid),
            KeyType::Text => Some(Key::Text(text.to_string())),
        }
    }

    /// A key sent as a parameter, in the binary format or as text.
    pub fn parameter(self, bytes: &[u8], binary: bool) -> Option<Key> {
        match (self, binary) {
            (KeyType::Int, true) => {
                let key = match bytes.len() {
                    2 => i16::from_be_bytes(bytes.try_into().ok()?).into(),
                    4 => i32::from_be_bytes(bytes.try_into().ok()?).into(),
                    8 => i64::from_be_bytes(bytes.try_into().ok()?),
                    _ => return None,
                };
                Some(Key::Int(key))
            }
            (KeyType::Uuid, true) => Uuid::from_slice(bytes).ok().map(Key::Uuid),
            // Text is the same bytes in both formats.
            _ => self.key(std::str::from_utf8(bytes).ok()?),
        }
    }
}

/// The sharding functions we support.
#[derive(Debug, PartialEq, Clone, Serialize, Deserialize, Hash, std::cmp::Eq)]
pub enum ShardingFunction {
    #[serde(alias = "pg_bigint_hash", alias = "PgBigintHash")]
    PgBigintHash,
    #[serde(alias = "sha1", alias = "Sha1")]
    Sha1,
    /// A module's `shard` function: `[pools.<name>.sharding_function.wasm]`.
    #[cfg(feature = "wasm")]
    #[serde(rename = "wasm")]
    Wasm(crate::wasm::Router),
}

impl std::fmt::Display for ShardingFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ShardingFunction::PgBigintHash => write!(f, "pg_bigint_hash"),
            ShardingFunction::Sha1 => write!(f, "sha1"),
            #[cfg(feature = "wasm")]
            ShardingFunction::Wasm(_) => write!(f, "wasm"),
        }
    }
}

impl ShardingFunction {
    /// The one of `shards` shards `key` lives on. A hash always has one; a
    /// module may not.
    pub fn shard(&self, key: &Key, shards: usize) -> Option<usize> {
        let hash = match self {
            ShardingFunction::PgBigintHash => Sharder::pg_hash(key),
            ShardingFunction::Sha1 => Sharder::sha1(key),
            #[cfg(feature = "wasm")]
            ShardingFunction::Wasm(router) => return router.shard(key, shards),
        };
        Some(hash as usize % shards)
    }
}

/// Maps sharding keys to shards.
pub enum Sharder {
    /// The pool's `sharding_function` picks one of `shards` shards.
    Function {
        shards: usize,
        function: ShardingFunction,
    },

    /// Each listed key has a shard.
    List(HashMap<Key, usize>),

    /// Each entry is the first key of a range that runs up to the next entry.
    /// Text compares byte by byte, like Postgres' "C" collation.
    Range(BTreeMap<Key, usize>),
}

impl Sharder {
    /// Create a sharder of a pool's `sharding_function`.
    pub fn new(shards: usize, function: ShardingFunction) -> Sharder {
        Sharder::Function { shards, function }
    }

    /// The shard `key` lives on. A list, a range or a module may have none.
    pub fn shard(&self, key: &Key) -> Option<usize> {
        match self {
            Sharder::Function { shards, function } => function.shard(key, *shards),

            Sharder::List(shards) => shards.get(key).copied(),

            // Keys sort by type first, so the range found can start with a key
            // of another type. Then `key` is below every range of its own type.
            Sharder::Range(ranges) => ranges
                .range(..=key)
                .next_back()
                .filter(|(start, _)| discriminant(*start) == discriminant(key))
                .map(|(_, shard)| *shard),
        }
    }

    /// Hash function used by Postgres to determine which partition
    /// to put the row in when using HASH(column) partitioning.
    /// Source: <https://github.com/postgres/postgres/blob/27b77ecf9f4d5be211900eda54d8155ada50d696/src/common/hashfn.c#L631>.
    /// Supports only 1 column at the moment, but we can add more later.
    fn pg_hash(key: &Key) -> u64 {
        let hash = match key {
            // `hashint8extended`: an int8 hashes like the int4 of the same value.
            Key::Int(key) => {
                let mut lohalf = *key as u32;
                let hihalf = (*key >> 32) as u32;
                lohalf ^= if *key >= 0 { hihalf } else { !hihalf };
                Self::pg_bytes_hash(&lohalf.to_le_bytes())
            }
            // `uuid_hash_extended`.
            Key::Uuid(key) => Self::pg_bytes_hash(key.as_bytes()),
            // `hashtextextended`, for any deterministic collation.
            Key::Text(key) => Self::pg_bytes_hash(key.as_bytes()),
        };
        Self::combine(0, hash)
    }

    /// Example of a hashing function based on SHA1, of the key as text.
    fn sha1(key: &Key) -> u64 {
        let digest = Sha1::digest(key.to_string());

        // The last 4 bytes of the digest, as an integer.
        u32::from_be_bytes(digest[16..].try_into().unwrap()) as u64
    }

    #[inline]
    fn rot(x: u32, k: u32) -> u32 {
        (x << k) | (x >> (32 - k))
    }

    #[inline]
    fn mix(mut a: u32, mut b: u32, mut c: u32) -> (u32, u32, u32) {
        a = a.wrapping_sub(c);
        a ^= Self::rot(c, 4);
        c = c.wrapping_add(b);

        b = b.wrapping_sub(a);
        b ^= Self::rot(a, 6);
        a = a.wrapping_add(c);

        c = c.wrapping_sub(b);
        c ^= Self::rot(b, 8);
        b = b.wrapping_add(a);

        a = a.wrapping_sub(c);
        a ^= Self::rot(c, 16);
        c = c.wrapping_add(b);

        b = b.wrapping_sub(a);
        b ^= Self::rot(a, 19);
        a = a.wrapping_add(c);

        c = c.wrapping_sub(b);
        c ^= Self::rot(b, 4);
        b = b.wrapping_add(a);

        (a, b, c)
    }

    #[inline]
    fn _final(mut a: u32, mut b: u32, mut c: u32) -> (u32, u32, u32) {
        c ^= b;
        c = c.wrapping_sub(Self::rot(b, 14));
        a ^= c;
        a = a.wrapping_sub(Self::rot(c, 11));
        b ^= a;
        b = b.wrapping_sub(Self::rot(a, 25));
        c ^= b;
        c = c.wrapping_sub(Self::rot(b, 16));
        a ^= c;
        a = a.wrapping_sub(Self::rot(c, 4));
        b ^= a;
        b = b.wrapping_sub(Self::rot(a, 14));
        c ^= b;
        c = c.wrapping_sub(Self::rot(b, 24));
        (a, b, c)
    }

    #[inline]
    fn combine(mut a: u64, b: u64) -> u64 {
        a ^= b
            .wrapping_add(0x49a0f4dd15e5a8e3_u64)
            .wrapping_add(a << 54)
            .wrapping_add(a >> 7);
        a
    }

    /// Postgres' `hash_bytes_extended` on a little-endian server, seeded for
    /// partitioning.
    fn pg_bytes_hash(key: &[u8]) -> u64 {
        let mut a = 0x9e3779b9_u32
            .wrapping_add(key.len() as u32)
            .wrapping_add(3923095);
        let mut b = a;
        let c = a;

        a = a.wrapping_add((PARTITION_HASH_SEED >> 32) as u32);
        b = b.wrapping_add(PARTITION_HASH_SEED as u32);
        let (mut a, mut b, mut c) = Self::mix(a, b, c);

        // Twelve bytes at a time, as three words.
        let word = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap());
        let (chunks, rest) = key.as_chunks::<12>();
        for chunk in chunks {
            a = a.wrapping_add(word(&chunk[..4]));
            b = b.wrapping_add(word(&chunk[4..8]));
            c = c.wrapping_add(word(&chunk[8..]));
            (a, b, c) = Self::mix(a, b, c);
        }

        // The bytes left over, padded with zeros. They skip the low byte of
        // `c`, which Postgres keeps for the length.
        let mut last = [0; 12];
        last[..rest.len()].copy_from_slice(rest);
        a = a.wrapping_add(word(&last[..4]));
        b = b.wrapping_add(word(&last[4..8]));
        c = c.wrapping_add(word(&last[8..]) << 8);

        let (_a, b, c) = Self::_final(a, b, c);

        ((b as u64) << 32) | (c as u64)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    // See tests/sharding/partition_hash_test_setup.sql
    // The output of those SELECT statements will match this test,
    // confirming that we implemented Postgres BIGINT hashing correctly.
    #[test]
    fn test_pg_bigint_hash() {
        let sharder = Sharder::new(5, ShardingFunction::PgBigintHash);

        let shard_0 = vec![1, 4, 5, 14, 19, 39, 40, 46, 47, 53];

        for v in shard_0 {
            assert_eq!(sharder.shard(&Key::Int(v)), Some(0));
        }

        let shard_1 = vec![2, 3, 11, 17, 21, 23, 30, 49, 51, 54];

        for v in shard_1 {
            assert_eq!(sharder.shard(&Key::Int(v)), Some(1));
        }

        let shard_2 = vec![6, 7, 15, 16, 18, 20, 25, 28, 34, 35];

        for v in shard_2 {
            assert_eq!(sharder.shard(&Key::Int(v)), Some(2));
        }

        let shard_3 = vec![8, 12, 13, 22, 29, 31, 33, 36, 41, 43];

        for v in shard_3 {
            assert_eq!(sharder.shard(&Key::Int(v)), Some(3));
        }

        let shard_4 = vec![9, 10, 24, 26, 27, 32, 37, 38, 42, 45];

        for v in shard_4 {
            assert_eq!(sharder.shard(&Key::Int(v)), Some(4));
        }
    }

    // The text and uuid tables of the same file, hashed by Postgres 14.
    #[test]
    fn test_pg_text_hash() {
        let sharder = Sharder::new(5, ShardingFunction::PgBigintHash);
        let shards = [
            ("", 1),
            ("a", 2),
            ("42", 0),
            ("ab", 2),
            ("abc", 3),
            ("abcd", 4),
            ("acme", 1),
            ("abcde", 4),
            ("abcdefg", 0),
            ("abcdefgh", 4),
            ("abcdefghi", 1),
            ("tenant_42", 0),
            ("日本語", 1),
            ("abcdefghijk", 1),
            ("abcdefghijkl", 1),
            ("abcdefghijklm", 2),
            ("héllo wörld", 3),
            ("the quick brown fox jumps", 0),
        ];

        for (key, shard) in shards {
            assert_eq!(sharder.shard(&text(key)), Some(shard), "{key:?}");
        }
    }

    #[test]
    fn test_pg_uuid_hash() {
        let sharder = Sharder::new(5, ShardingFunction::PgBigintHash);
        let shards = [
            ("00000000-0000-0000-0000-000000000000", 0),
            ("01890a5d-ac96-774b-bcce-b302099a8057", 1),
            ("123e4567-e89b-12d3-a456-426614174000", 1),
            ("3f2504e0-4f89-11d3-9a0c-0305e82c3301", 1),
            ("550e8400-e29b-41d4-a716-446655440000", 1),
            ("6ba7b810-9dad-11d1-80b4-00c04fd430c8", 4),
            ("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", 1),
            ("c9bf9e57-1685-4c89-bafb-ff5af830be8a", 2),
            ("f47ac10b-58cc-4372-a567-0e02b2c3d479", 0),
            ("ffffffff-ffff-ffff-ffff-ffffffffffff", 3),
        ];

        for (key, shard) in shards {
            assert_eq!(sharder.shard(&uuid(key)), Some(shard), "{key}");
        }
    }

    #[test]
    fn test_sha1_hash() {
        let sharder = Sharder::new(12, ShardingFunction::Sha1);
        let ids = [
            0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19,
        ];
        let shards = [
            4, 7, 8, 3, 6, 0, 0, 10, 3, 11, 1, 7, 4, 4, 11, 2, 5, 0, 8, 3,
        ];

        for (i, id) in ids.iter().enumerate() {
            assert_eq!(sharder.shard(&Key::Int(*id)), Some(shards[i]));
        }
    }

    // `printf acme | shasum`: the last 8 hex digits, modulo 12.
    #[test]
    fn test_sha1_hash_of_text() {
        let sharder = Sharder::new(12, ShardingFunction::Sha1);

        assert_eq!(sharder.shard(&text("acme")), Some(7));
        assert_eq!(sharder.shard(&text("42")), sharder.shard(&Key::Int(42)));
        assert_eq!(
            sharder.shard(&uuid("123e4567-e89b-12d3-a456-426614174000")),
            Some(6)
        );
    }

    #[test]
    fn test_list() {
        let sharder = Sharder::List(HashMap::from([
            (text("eu"), 0),
            (text("us"), 1),
            (Key::Int(7), 2),
        ]));

        for (key, shard) in [
            (text("eu"), Some(0)),
            (text("us"), Some(1)),
            (Key::Int(7), Some(2)),
            (text("7"), None),
            (text("asia"), None),
        ] {
            assert_eq!(sharder.shard(&key), shard, "{key}");
        }
    }

    #[test]
    fn test_range() {
        let sharder = Sharder::Range(BTreeMap::from([
            (Key::Int(0), 0),
            (Key::Int(1000), 1),
            (text("n"), 2),
        ]));

        for (key, shard) in [
            (Key::Int(-1), None),
            (Key::Int(0), Some(0)),
            (Key::Int(999), Some(0)),
            (Key::Int(1000), Some(1)),
            (Key::Int(i64::MAX), Some(1)),
            (text("m"), None),
            (text("n"), Some(2)),
            (text("zebra"), Some(2)),
            (uuid("00000000-0000-0000-0000-000000000000"), None),
        ] {
            assert_eq!(sharder.shard(&key), shard, "{key}");
        }
    }

    #[test]
    fn test_key_types() {
        let id = "123e4567-e89b-12d3-a456-426614174000";

        // bigint, integer, smallint, uuid, text, varchar; numeric isn't one.
        for (oid, key_type) in [
            ("20", Some(KeyType::Int)),
            ("23", Some(KeyType::Int)),
            ("21", Some(KeyType::Int)),
            ("2950", Some(KeyType::Uuid)),
            ("25", Some(KeyType::Text)),
            ("1043", Some(KeyType::Text)),
            ("1700", None),
        ] {
            assert_eq!(KeyType::of(oid), key_type, "{oid}");
        }

        for (key_type, value, key) in [
            (KeyType::Int, "42", Some(Key::Int(42))),
            (KeyType::Int, "-42", Some(Key::Int(-42))),
            (KeyType::Int, "acme", None),
            (KeyType::Uuid, id, Some(uuid(id))),
            (KeyType::Uuid, "42", None),
            (KeyType::Text, "42", Some(text("42"))),
        ] {
            assert_eq!(key_type.key(value), key, "{key_type:?} {value}");
        }

        for (key_type, value, key) in [
            (KeyType::Int, &[0xff, 0xfe][..], Some(Key::Int(-2))),
            (KeyType::Int, &[0, 0, 1, 0], Some(Key::Int(256))),
            (
                KeyType::Int,
                &i64::MIN.to_be_bytes(),
                Some(Key::Int(i64::MIN)),
            ),
            (KeyType::Int, &[1, 2, 3], None),
            (KeyType::Uuid, uuid(id).to_string().as_bytes(), None),
            (KeyType::Text, "né".as_bytes(), Some(text("né"))),
            (KeyType::Text, &[0xff], None),
        ] {
            assert_eq!(
                key_type.parameter(value, true),
                key,
                "{key_type:?} {value:?}"
            );
        }
        // As text, a parameter is read like a literal.
        assert_eq!(KeyType::Int.parameter(b"42", false), Some(Key::Int(42)));
        assert_eq!(
            KeyType::Uuid.parameter(id.as_bytes(), false),
            Some(uuid(id))
        );
        let bytes = [0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3];
        let bytes = [
            &bytes[..],
            &[0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00],
        ]
        .concat();
        assert_eq!(KeyType::Uuid.parameter(&bytes, true), Some(uuid(id)));
    }

    #[test]
    fn a_key_type_is_configured_by_its_name() {
        for key_type in [KeyType::Int, KeyType::Uuid, KeyType::Text] {
            let name = format!("\"{key_type}\"");
            assert_eq!(serde_json::from_str::<KeyType>(&name).unwrap(), key_type);
        }
        assert_eq!(KeyType::Uuid.to_string(), "uuid");
    }

    fn text(key: &str) -> Key {
        Key::Text(key.to_string())
    }

    fn uuid(key: &str) -> Key {
        Key::Uuid(key.parse().unwrap())
    }
}

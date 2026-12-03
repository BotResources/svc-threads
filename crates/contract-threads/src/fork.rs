//! The ids of a fork's copies.
//!
//! A fork copies messages, entries, blocks, citations, annotations and
//! artifacts of its origin. Each copy takes an id derived from the fork's id
//! and the id it copies, so that the same fork always gives the same ids and a
//! service that knows an origin id computes its copy's without asking Threads.

use sha2::{Digest, Sha256};
use uuid::Uuid;

/// The most messages one fork copies; a larger one is refused `FORK_TOO_LARGE`.
pub const FORK_MAX_MESSAGES: usize = 10_000;

/// The id, in the fork `fork_thread_id`, of the copy of the origin object
/// `origin_id`.
///
/// A UUIDv7 that keeps the origin id's 48-bit millisecond timestamp and takes
/// its other bits from `SHA-256("fork" ‖ fork_thread_id ‖ origin_id)`,
/// version and variant bits set. Copies of ids minted in different
/// milliseconds sort as those ids do; within one millisecond their order is
/// the hash's, not their origins'.
pub fn fork_copy_id(fork_thread_id: Uuid, origin_id: Uuid) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(b"fork");
    hasher.update(fork_thread_id.as_bytes());
    hasher.update(origin_id.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes[..6].copy_from_slice(&origin_id.as_bytes()[..6]);
    bytes[6..].copy_from_slice(&digest[..10]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    Uuid::from_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_id_is_a_uuidv7_keeping_its_origins_timestamp() {
        let fork = Uuid::now_v7();
        let origin = Uuid::now_v7();
        let copy = fork_copy_id(fork, origin);
        assert_eq!(copy.get_version_num(), 7);
        assert_eq!(copy.get_variant(), uuid::Variant::RFC4122);
        assert_eq!(&copy.as_bytes()[..6], &origin.as_bytes()[..6]);
        assert_ne!(copy, origin);
    }

    #[test]
    fn the_same_fork_and_origin_always_give_the_same_id_and_any_other_another() {
        let fork = Uuid::now_v7();
        let origin = Uuid::now_v7();
        assert_eq!(fork_copy_id(fork, origin), fork_copy_id(fork, origin));
        assert_ne!(
            fork_copy_id(fork, origin),
            fork_copy_id(Uuid::now_v7(), origin)
        );
        assert_ne!(
            fork_copy_id(fork, origin),
            fork_copy_id(fork, Uuid::now_v7())
        );
    }

    #[test]
    fn the_derivation_is_pinned() {
        let fork = Uuid::parse_str("0190f0a2-1c2b-7d3e-8f40-123456789abc").unwrap();
        let origin = Uuid::parse_str("0190f0a3-0000-7000-8000-000000000001").unwrap();
        let copy = fork_copy_id(fork, origin);
        assert_eq!(&copy.to_string()[..13], "0190f0a3-0000");
        assert_eq!(copy.to_string(), PINNED);
    }

    /// Changing the rule changes every consumer's computed ids: a new value
    /// here is a breaking change of the published language.
    const PINNED: &str = "0190f0a3-0000-7ab2-b30a-f8ae1402b6a2";
}

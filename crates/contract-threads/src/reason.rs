//! The reason codes a refusal event carries. A code is the contract: the
//! commanding service localizes it, Threads renders no sentence. Structured
//! detail rides beside it in the refusal's `params`.

use crate::wire::wire_enum;

wire_enum! {
    /// Why a command was refused. Every code is named by the functional
    /// specification.
    ///
    /// The enum is closed: a consumer built on an earlier version of this
    /// crate cannot decode a code added later.
    pub enum ReasonCode {
        /// The id a creation names is already held.
        KeyReused => "KEY_REUSED",
        /// An owner or a member is not a known user still in the roster.
        UserUnknown => "USER_UNKNOWN",
        /// The owner cannot be removed from the members.
        OwnerNotRemovable => "OWNER_NOT_REMOVABLE",
        /// A child thread's owner is not a member of the parent thread.
        OwnerNotParentMember => "OWNER_NOT_PARENT_MEMBER",
        /// A child thread names its parent without the block it was started
        /// from.
        OriginBlockRequired => "ORIGIN_BLOCK_REQUIRED",
        /// An id the caller mints that is not a UUIDv7.
        IdNotUuidV7 => "ID_NOT_UUIDV7",
        /// A resource key that is blank.
        ResourceKeyInvalid => "RESOURCE_KEY_INVALID",
        /// The thread is completed, failed or cancelled.
        ThreadNotOpen => "THREAD_NOT_OPEN",
        /// No thread holds the id the command names.
        ThreadNotFound => "THREAD_NOT_FOUND",
        /// A title of no character.
        TitleEmpty => "TITLE_EMPTY",
        /// A title longer than 200 characters.
        TitleTooLong => "TITLE_TOO_LONG",
        /// No message of the thread holds the id the command names.
        MessageNotFound => "MESSAGE_NOT_FOUND",
        /// The conversation model refuses the message, or a step of its stream.
        MessageInvalid => "MESSAGE_INVALID",
        /// An `ARTIFACT` block names an artifact of another thread, or one
        /// whose bytes are absent or of another digest.
        ArtifactNotReady => "ARTIFACT_NOT_READY",
        /// The acting user of a deletion or an edit is not the message's author.
        NotTheAuthor => "NOT_THE_AUTHOR",
        /// A user author who is not a member of the thread.
        NotAMember => "NOT_A_MEMBER",
        /// Completing, failing or cancelling a message that is not `STREAMING`.
        MessageNotStreaming => "MESSAGE_NOT_STREAMING",
        /// A seal whose last chunk or digest differs from what Threads received.
        StreamMismatch => "STREAM_MISMATCH",
        /// Storing, editing, deleting or erasing messages on a resolved
        /// thread.
        ThreadResolved => "THREAD_RESOLVED",
        /// Resolving a thread that is already resolved.
        ThreadAlreadyResolved => "THREAD_ALREADY_RESOLVED",
        /// Reopening a thread that is not resolved.
        ThreadNotResolved => "THREAD_NOT_RESOLVED",
        /// Editing an AI message, a message that is not `COMPLETED`, or a
        /// deleted one.
        MessageNotEditable => "MESSAGE_NOT_EDITABLE",
        /// An edit made from a version the message has left; the refusal names
        /// the current one (`current_version`).
        VersionConflict => "VERSION_CONFLICT",
        /// A version of a command Threads no longer accepts (`message.store`
        /// v1 and v2, which named a parent): nothing is stored, send the
        /// current version.
        CommandVersionRetired => "COMMAND_VERSION_RETIRED",
        /// A fork that would copy more messages than Threads copies at once
        /// (`max_messages`, `messages`).
        ForkTooLarge => "FORK_TOO_LARGE",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_code_is_screaming_snake_case_and_maps_back() {
        for code in ReasonCode::ALL {
            let literal = code.as_str();
            assert!(
                literal
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                "{literal}"
            );
            assert_eq!(ReasonCode::parse(literal), Ok(*code));
        }
    }

    #[test]
    fn the_codes_the_specification_names_are_all_there() {
        for named in [
            "KEY_REUSED",
            "USER_UNKNOWN",
            "OWNER_NOT_REMOVABLE",
            "OWNER_NOT_PARENT_MEMBER",
            "THREAD_NOT_OPEN",
            "THREAD_NOT_FOUND",
            "TITLE_EMPTY",
            "TITLE_TOO_LONG",
            "MESSAGE_NOT_FOUND",
            "MESSAGE_INVALID",
            "ARTIFACT_NOT_READY",
            "NOT_THE_AUTHOR",
            "NOT_A_MEMBER",
            "MESSAGE_NOT_STREAMING",
            "STREAM_MISMATCH",
            "THREAD_RESOLVED",
            "THREAD_ALREADY_RESOLVED",
            "THREAD_NOT_RESOLVED",
            "MESSAGE_NOT_EDITABLE",
            "VERSION_CONFLICT",
            "ID_NOT_UUIDV7",
            "ORIGIN_BLOCK_REQUIRED",
            "RESOURCE_KEY_INVALID",
            "COMMAND_VERSION_RETIRED",
            "FORK_TOO_LARGE",
        ] {
            assert!(ReasonCode::parse(named).is_ok(), "{named}");
        }
    }
}

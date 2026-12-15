//! Session protection: the application's store, the latch over it, and the check of
//! every answer for the server's `mirrored` mark.

use std::{
    borrow::Cow,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::Error;

/// The state a [`SessionProtectionStore`] reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionProtectionState {
    /// No answer of the conversation carried text of a mirrored source.
    Clean,
    /// One did: nothing is sent from the conversation on its own.
    Protected,
}

/// The durable session protection state of one logical conversation.
///
/// The application owns the store and gives the same store to every client of that
/// conversation. The state only moves from clean to protected; the trait has no reset.
/// The client calls both methods on Tokio's blocking thread pool, possibly from several
/// threads at once, so a store may do file or database I/O. The client's timeouts
/// bound the HTTP exchange and not the store: a store call that does not return
/// holds the client's call that waits for it.
///
/// The client waits for `mark` before it returns an answer it marked or withheld.
/// One mark is not awaited by the caller: when a call or a stream is dropped after
/// its answer began, a stream passes its total deadline, or the client stops a
/// stream at an event it checked (the text limit, an event of a known kind it cannot
/// read), the client stops its own automatic sends at once and hands `mark` to the
/// blocking pool, or calls it on the dropping thread where no runtime is entered.
pub trait SessionProtectionStore: Send + Sync + 'static {
    /// The stored state. Return an error for a missing, damaged or unreadable state;
    /// never report such a state as clean.
    fn read(&self) -> Result<SessionProtectionState, Box<dyn std::error::Error + Send + Sync>>;

    /// Store the protected state, and return only after it is durably stored. The
    /// client calls this for every flagged answer and for every answer it cannot
    /// check, so it succeeds on a state that is already protected.
    fn mark(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

impl<T: SessionProtectionStore + ?Sized> SessionProtectionStore for Arc<T> {
    fn read(&self) -> Result<SessionProtectionState, Box<dyn std::error::Error + Send + Sync>> {
        (**self).read()
    }
    fn mark(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        (**self).mark()
    }
}

/// The nodes one answer's walk visits.
const WALK_NODES: usize = 10_000;
/// The bytes of text blocks one answer's walk reads.
const WALK_TEXT_BYTES: usize = 4 * 1024 * 1024;

/// One answer, event or text block object as JSON, decoded as `T`, with an escape for
/// half of a surrogate pair read as U+FFFD. The decoder refuses bytes that are not
/// UTF-8, a byte order mark, anything after the value and arrays and objects nested
/// past its own bound, and keeps a number of any length.
pub(crate) fn decode_answer<T: DeserializeOwned>(raw: &[u8]) -> serde_json::Result<T> {
    serde_json::from_slice(&without_lone_surrogates(raw))
}

/// The bytes of one answer as the decoder is given them, after one pass that tracks
/// whether it is inside a string. Inside a string it overwrites the four digits of an
/// escape for half of a surrogate pair with `fffd`, in a copy taken at the first such
/// escape: the escape for U+FFFD is as long as the one it replaces, so no byte moves.
/// Everything else is left to the decoder.
fn without_lone_surrogates(raw: &[u8]) -> Cow<'_, [u8]> {
    let mut text = Cow::Borrowed(raw);
    let mut in_string = false;
    let mut at = 0;
    while let Some(&byte) = raw.get(at) {
        at += 1;
        match (in_string, byte) {
            (_, b'"') => in_string = !in_string,
            (true, b'\\') => {
                // A backslash takes the byte after it with it.
                let digits = at + 1;
                at = match (raw.get(at), code_unit(raw, digits)) {
                    (Some(b'u'), Some(0xd800..=0xdbff)) if low_escape_at(raw, digits + 4) => {
                        digits + 10
                    }
                    (Some(b'u'), Some(0xd800..=0xdfff)) => {
                        text.to_mut()[digits..digits + 4].copy_from_slice(b"fffd");
                        digits + 4
                    }
                    _ => digits,
                };
            }
            _ => {}
        }
    }
    text
}

/// The value of the four hex digits, of either case, that an escape holds at `at`.
fn code_unit(raw: &[u8], at: usize) -> Option<u32> {
    raw.get(at..at + 4)?.iter().try_fold(0, |value, digit| {
        Some((value << 4) | char::from(*digit).to_digit(16)?)
    })
}

/// Whether an escape for the low half of a surrogate pair starts at `at`.
fn low_escape_at(raw: &[u8], at: usize) -> bool {
    raw.get(at..at + 2) == Some(b"\\u") && matches!(code_unit(raw, at + 2), Some(0xdc00..=0xdfff))
}

/// What a text block may carry around the object it holds: Unicode white space, U+001C to
/// U+001F, U+FEFF and NUL. Every client's walk drops the same characters.
const PADDING: [char; 31] = [
    '\u{0}', '\u{9}', '\u{a}', '\u{b}', '\u{c}', '\u{d}', '\u{1c}', '\u{1d}', '\u{1e}', '\u{1f}',
    '\u{20}', '\u{85}', '\u{a0}', '\u{1680}', '\u{2000}', '\u{2001}', '\u{2002}', '\u{2003}',
    '\u{2004}', '\u{2005}', '\u{2006}', '\u{2007}', '\u{2008}', '\u{2009}', '\u{200a}', '\u{2028}',
    '\u{2029}', '\u{202f}', '\u{205f}', '\u{3000}', '\u{feff}',
];

/// An answer the walk cannot vouch for.
pub(crate) struct Unobservable;

/// The in-memory latch over one store. It only moves to protected.
pub(crate) struct SessionProtection {
    store: Arc<dyn SessionProtectionStore>,
    tainted: AtomicBool,
}

impl SessionProtection {
    pub(crate) fn new(store: Arc<dyn SessionProtectionStore>) -> Self {
        Self {
            store,
            tainted: AtomicBool::new(false),
        }
    }

    /// Whether a send the application makes on its own is refused. A store that
    /// cannot be read, or that reads anything but clean, latches; the store is not
    /// read again after that.
    pub(crate) async fn protected(&self) -> bool {
        if self.tainted.load(Ordering::Acquire) {
            return true;
        }
        let store = self.store.clone();
        // A panic in the store or a runtime that is shutting down is a failed read.
        let read = tokio::task::spawn_blocking(move || store.read().ok()).await;
        if !matches!(read, Ok(Some(SessionProtectionState::Clean))) {
            self.tainted.store(true, Ordering::Release);
        }
        self.tainted.load(Ordering::Acquire)
    }

    /// Latch first, so no send of the application's own starts while the store is
    /// written, then ask the store to confirm. The blocking task runs to its end when
    /// the caller drops the call. Every flagged answer asks again: nothing is
    /// remembered as confirmed. The store's own error is dropped.
    pub(crate) async fn mark(&self) -> bool {
        self.tainted.store(true, Ordering::Release);
        let store = self.store.clone();
        let confirmed = tokio::task::spawn_blocking(move || {
            store.mark().is_ok() && matches!(store.read(), Ok(SessionProtectionState::Protected))
        })
        .await;
        matches!(confirmed, Ok(true))
    }

    /// Protect the conversation for an answer that is withheld.
    pub(crate) async fn refuse(&self) -> Error {
        self.mark().await;
        Error::SessionProtectionUnavailable
    }

    /// Check one answer for the mirrored mark before any of its bytes reach the
    /// caller. A marked answer is released only after the store confirms the
    /// protected state. An answer that cannot be checked (a body that is not one JSON
    /// object, one whose arrays and objects nest past the decoder's bound, a mark
    /// that is not a Boolean) marks the store and is withheld. An escape for half of
    /// a surrogate pair is read, as U+FFFD.
    pub(crate) async fn observe(&self, status: u16, body: &[u8]) -> Result<(), Error> {
        if body.is_empty() {
            return match status {
                204 | 304 => Ok(()),
                _ => Err(self.refuse().await),
            };
        }
        self.observe_decoded(decode_answer(body)).await
    }

    /// Check one event of the assistant's stream as [`Self::observe`] checks a body.
    pub(crate) async fn observe_event(&self, data: &str) -> Result<(), Error> {
        if data == "[DONE]" {
            return Ok(());
        }
        self.observe_decoded(decode_answer(data.as_bytes())).await
    }

    async fn observe_decoded(&self, decoded: serde_json::Result<Value>) -> Result<(), Error> {
        let marked = match decoded {
            Ok(value @ Value::Object(_)) => marked_envelope(value),
            _ => Err(Unobservable),
        };
        match marked {
            Ok(false) => Ok(()),
            Ok(true) if self.mark().await => Ok(()),
            Ok(true) => Err(Error::SessionProtectionUnavailable),
            Err(Unobservable) => Err(self.refuse().await),
        }
    }
}

/// The mark for an answer the server began and the client did not check to its end.
///
/// Armed once a response head has arrived on a client with a store, and disarmed when
/// the answer was checked or refused. Dropped while armed (a call or a stream the
/// caller drops, a stream past its total deadline, a stream the client stops at an
/// event it checked) it sets the latch at once, so no clone sends on its own after
/// it, and hands the store's mark to the runtime's blocking pool. Where no runtime is
/// entered it marks on the dropping thread.
pub(crate) struct Unchecked(Option<Arc<SessionProtection>>);

impl Unchecked {
    pub(crate) fn armed(protection: Option<&Arc<SessionProtection>>) -> Self {
        Self(protection.cloned())
    }

    pub(crate) fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for Unchecked {
    fn drop(&mut self) {
        let Some(protection) = self.0.take() else {
            return;
        };
        protection.tainted.store(true, Ordering::Release);
        let mark = MarkOnDrop(protection.store.clone());
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            // A pool that is shutting down drops the task unrun, which marks there.
            runtime.spawn_blocking(move || drop(mark));
        }
    }
}

/// Marks the store where it is dropped: on the blocking pool, or on the thread that
/// drops it when no pool runs it.
struct MarkOnDrop(Arc<dyn SessionProtectionStore>);

impl Drop for MarkOnDrop {
    fn drop(&mut self) {
        // A store that panics is a store that failed, and the latch is already set.
        let mark = std::panic::AssertUnwindSafe(|| self.0.mark());
        let _ = std::panic::catch_unwind(mark);
    }
}

/// Whether a decoded answer carries `"mirrored": true`: at the top level, under
/// `result`, `structuredContent` or `error.data`, in a row of `items`, or in the JSON
/// object a text block of `content` holds. It fails for a mark that is not a Boolean,
/// a text block that starts an object after its padding and is not one, and an answer
/// past the walk's limits. The decoded tree is owned, so it holds no node twice.
pub(crate) fn marked_envelope(value: Value) -> Result<bool, Unobservable> {
    let mut stack = vec![value];
    let mut remaining = WALK_NODES;
    let mut text_bytes = WALK_TEXT_BYTES;
    while let Some(node) = stack.pop() {
        remaining = remaining.checked_sub(1).ok_or(Unobservable)?;
        let Value::Object(mut fields) = node else {
            continue;
        };
        match fields.get("mirrored") {
            None | Some(Value::Bool(false)) => {}
            Some(Value::Bool(true)) => return Ok(true),
            Some(_) => return Err(Unobservable),
        }
        for key in ["result", "structuredContent"] {
            if let Some(child @ Value::Object(_)) = fields.remove(key) {
                stack.push(child);
            }
        }
        if let Some(Value::Object(mut failure)) = fields.remove("error") {
            if let Some(data @ Value::Object(_)) = failure.remove("data") {
                stack.push(data);
            }
        }
        if let Some(Value::Array(items)) = fields.remove("items") {
            if stack.len() + items.len() > remaining {
                return Err(Unobservable);
            }
            stack.extend(items);
        }
        let Some(Value::Array(content)) = fields.remove("content") else {
            continue;
        };
        if stack.len() + content.len() > remaining {
            return Err(Unobservable);
        }
        remaining -= content.len();
        for block in content {
            let Value::Object(mut block) = block else {
                continue;
            };
            if block.get("type").and_then(Value::as_str) != Some("text") {
                continue;
            }
            let Some(Value::String(text)) = block.remove("text") else {
                continue;
            };
            text_bytes = text_bytes.checked_sub(text.len()).ok_or(Unobservable)?;
            let held = text.trim_matches(PADDING);
            if held.starts_with('{') {
                stack.push(decode_answer(held.as_bytes()).map_err(|_| Unobservable)?);
            }
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use serde::Deserialize;
    use serde_json::json;

    use super::*;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Vectors {
        description: String,
        vectors: Vec<Vector>,
    }

    /// A vector holds an envelope, with its fills, or the parts of a body.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Vector {
        name: String,
        envelope: Option<Value>,
        body: Option<Vec<Value>>,
        expect: String,
        fill: Option<Vec<Fill>>,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Fill {
        key: String,
        count: usize,
        value: Value,
        text_repeat: Option<TextRepeat>,
    }

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TextRepeat {
        unit: String,
        count: usize,
    }

    impl Vector {
        /// The envelope with each fill applied in order: the key holds `count`
        /// separate copies of the fill's value.
        fn built(&self, envelope: &Value) -> Value {
            let mut envelope = envelope.clone();
            let fields = envelope
                .as_object_mut()
                .unwrap_or_else(|| panic!("{}: the envelope is not an object", self.name));
            for fill in self.fill.iter().flatten() {
                assert!(
                    fields.contains_key(&fill.key),
                    "{}: fill names {:?}, which the envelope lacks",
                    self.name,
                    fill.key
                );
                let mut value = fill.value.clone();
                if let Some(repeat) = &fill.text_repeat {
                    value["text"] = Value::String(repeat.unit.repeat(repeat.count));
                }
                fields.insert(fill.key.clone(), Value::Array(vec![value; fill.count]));
            }
            envelope
        }

        /// The bytes of the answer that the parts of a body join into: a string is its
        /// UTF-8 bytes, a number from 0 to 255 is one byte, and an object is its
        /// unit's UTF-8 bytes `count` times.
        fn joined(&self, parts: &[Value]) -> Vec<u8> {
            let mut bytes = Vec::new();
            for part in parts {
                match part {
                    Value::String(text) => bytes.extend_from_slice(text.as_bytes()),
                    Value::Number(byte) => bytes.push(
                        byte.as_u64()
                            .and_then(|byte| u8::try_from(byte).ok())
                            .unwrap_or_else(|| panic!("{}: {part} is not one byte", self.name)),
                    ),
                    Value::Object(_) => {
                        let repeat: TextRepeat = serde_json::from_value(part.clone())
                            .unwrap_or_else(|error| panic!("{}: {part}: {error}", self.name));
                        assert!(
                            !repeat.unit.is_empty() && repeat.count > 0,
                            "{}: {part} repeats nothing",
                            self.name
                        );
                        bytes.extend_from_slice(repeat.unit.repeat(repeat.count).as_bytes());
                    }
                    _ => panic!(
                        "{}: {part} is not a string, a byte or a unit and a count",
                        self.name
                    ),
                }
            }
            bytes
        }

        /// The walk over the vector's envelope, or the check of a latch over a clean
        /// store on the bytes of the vector's body, as every route hands it a body.
        async fn outcome(&self) -> &'static str {
            match (&self.envelope, &self.body) {
                (Some(envelope), None) => match marked_envelope(self.built(envelope)) {
                    Ok(true) => "mirrored",
                    Ok(false) => "clean",
                    Err(Unobservable) => "refused",
                },
                (None, Some(parts)) => {
                    assert!(self.fill.is_none(), "{}: a fill beside a body", self.name);
                    let (store, protection) = latch();
                    let observed = protection.observe(200, &self.joined(parts)).await;
                    let marks = store.marks.load(Ordering::SeqCst);
                    match (observed, marks, store.protected.load(Ordering::SeqCst)) {
                        (Ok(()), 0, false) => "clean",
                        (Ok(()), 1, true) => "mirrored",
                        (Err(Error::SessionProtectionUnavailable), 1, true) => "refused",
                        (observed, ..) => {
                            panic!("{}: {observed:?} with {marks} marks", self.name)
                        }
                    }
                }
                _ => panic!("{}: neither or both of envelope and body", self.name),
            }
        }
    }

    /// The arrays and objects the decoder reads inside one another. It refuses an
    /// answer that holds one more.
    const DECODER_DEPTH: usize = 127;

    /// The shared rows this client withholds and the other clients read, each with
    /// the reason.
    const WITHHELD_BY_THIS_CLIENT: [(&str, &str); 3] = [
        ("body-nested-512", "nested past the decoder's bound"),
        (
            "body-text-nested-512",
            "its text block's object is nested past the decoder's bound",
        ),
        ("body-objects-nested-512", "nested past the decoder's bound"),
    ];

    /// Every vector has the outcome every Loom client gives it, but for the rows of
    /// `WITHHELD_BY_THIS_CLIENT`, each withheld with one mark. The file is read at run
    /// time from the repository, and a missing or empty file fails.
    #[tokio::test]
    async fn the_shared_vectors_give_each_outcome() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../testdata/session_protection_vectors.json"
        );
        let raw = std::fs::read(path).unwrap_or_else(|error| panic!("{path}: {error}"));
        let file: Vectors = serde_json::from_slice(&raw).expect("the vector file");
        assert!(!file.description.is_empty());
        assert!(!file.vectors.is_empty(), "the vector file holds no vector");
        let mut names = HashSet::new();
        let mut differing = Vec::new();
        for vector in &file.vectors {
            assert!(
                !vector.name.is_empty() && names.insert(vector.name.as_str()),
                "vector name {:?} is empty or repeated",
                vector.name
            );
            assert!(
                matches!(vector.expect.as_str(), "mirrored" | "clean" | "refused"),
                "{}: unknown outcome {:?}",
                vector.name,
                vector.expect
            );
            let withheld = WITHHELD_BY_THIS_CLIENT
                .iter()
                .any(|(name, _)| *name == vector.name);
            assert!(
                !withheld || vector.expect != "refused",
                "{}: every client withholds it",
                vector.name
            );
            let expect = if withheld { "refused" } else { &vector.expect };
            let outcome = vector.outcome().await;
            if outcome != expect {
                differing.push(format!("{}: {outcome}, want {expect}", vector.name));
            }
        }
        assert!(differing.is_empty(), "{differing:#?}");
        for (name, reason) in WITHHELD_BY_THIS_CLIENT {
            assert!(
                names.contains(name),
                "{name} ({reason}) is not a shared row"
            );
        }
    }

    /// A store of atomics for the cases that call the latch directly.
    #[derive(Default)]
    struct Counting {
        protected: AtomicBool,
        marks: std::sync::atomic::AtomicUsize,
    }

    impl SessionProtectionStore for Counting {
        fn read(&self) -> Result<SessionProtectionState, Box<dyn std::error::Error + Send + Sync>> {
            Ok(match self.protected.load(Ordering::SeqCst) {
                true => SessionProtectionState::Protected,
                false => SessionProtectionState::Clean,
            })
        }

        fn mark(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.marks.fetch_add(1, Ordering::SeqCst);
            self.protected.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    fn latch() -> (Arc<Counting>, Arc<SessionProtection>) {
        let store = Arc::new(Counting::default());
        let protection = Arc::new(SessionProtection::new(store.clone()));
        (store, protection)
    }

    /// What is this client's own in how `serde_json`, built as this crate builds it,
    /// reads a body: a mark written twice in one object is read as its last value, the
    /// depth is bounded while the body is parsed, so every value of a key written
    /// twice counts, and an object whose first key is the decoder's number key is a
    /// number. Each row that cannot be checked is withheld and marks.
    #[tokio::test]
    async fn a_repeated_mark_and_the_decoders_number_key_are_read_as_pinned() {
        let number = "$serde_json::private::Number";
        for (case, body, expected) in [
            (
                "a repeated mark reads as its last value",
                br#"{"mirrored": true, "mirrored": false}"#.to_vec(),
                Some(false),
            ),
            (
                "a repeated mark reads as its last value",
                br#"{"mirrored": false, "mirrored": true}"#.to_vec(),
                Some(true),
            ),
            (
                "a key written twice whose first value nests past the decoder's bound",
                format!(
                    r#"{{"a": {}{}, "a": 0}}"#,
                    "[".repeat(DECODER_DEPTH),
                    "]".repeat(DECODER_DEPTH)
                )
                .into_bytes(),
                None,
            ),
            // The decoder reads an object whose first key is its number key as a
            // number, which is not an object, and refuses a second key after it.
            (
                "the decoder's number key alone",
                format!(r#"{{"{number}": "1"}}"#).into_bytes(),
                None,
            ),
            (
                "the decoder's number key before the mark",
                format!(r#"{{"{number}": "1", "mirrored": true}}"#).into_bytes(),
                None,
            ),
            (
                "the decoder's number key after the mark",
                format!(r#"{{"mirrored": true, "{number}": "1"}}"#).into_bytes(),
                Some(true),
            ),
            (
                "the decoder's number key in a nested object",
                format!(r#"{{"mirrored": true, "value": {{"{number}": "1"}}}}"#).into_bytes(),
                Some(true),
            ),
        ] {
            let (store, protection) = latch();
            let observed = protection.observe(200, &body).await;
            let marks = store.marks.load(Ordering::SeqCst);
            match expected {
                // Withheld: the answer cannot be checked.
                None => {
                    assert!(
                        matches!(observed, Err(Error::SessionProtectionUnavailable)),
                        "{case}"
                    );
                    assert_eq!(marks, 1, "{case}");
                }
                Some(marked) => {
                    assert!(observed.is_ok(), "{case}");
                    assert_eq!(marks, usize::from(marked), "{case}");
                }
            }
        }
    }

    /// One JSON object whose arrays and objects nest exactly `levels` deep: under the
    /// outermost object come arrays, objects, or the two in turn.
    fn nested(shape: &str, levels: usize) -> String {
        let (mut open, mut close) = (String::new(), Vec::new());
        for level in 0..levels {
            let object = match shape {
                "arrays" => level == 0,
                "objects" => true,
                _ => level % 2 == 0,
            };
            open.push_str(if object { r#"{"a":"# } else { "[" });
            close.push(if object { '}' } else { ']' });
        }
        format!("{open}0{}", close.iter().rev().collect::<String>())
    }

    /// The decoder reads `DECODER_DEPTH` arrays and objects inside one another and
    /// refuses one more, in a body, in a stream event and in the object a text block
    /// holds. The refusal is the client's withheld error after one mark.
    #[tokio::test]
    async fn an_answer_is_read_to_the_decoders_bound_and_withheld_past_it() {
        let in_a_text_block =
            |object: String| json!({"content": [{"type": "text", "text": object}]});
        for shape in ["arrays", "objects", "arrays and objects in turn"] {
            for (levels, read) in [(DECODER_DEPTH, true), (DECODER_DEPTH + 1, false)] {
                let answer = nested(shape, levels);
                let decoded = decode_answer::<Value>(answer.as_bytes());
                assert_eq!(decoded.is_ok(), read, "{shape} nested {levels}");
                for route in ["a body", "a stream event", "a text block's object"] {
                    let (store, protection) = latch();
                    let observed = match route {
                        "a body" => protection.observe(200, answer.as_bytes()).await,
                        "a stream event" => protection.observe_event(&answer).await,
                        _ => {
                            let body = in_a_text_block(answer.clone()).to_string();
                            protection.observe(200, body.as_bytes()).await
                        }
                    };
                    let marks = store.marks.load(Ordering::SeqCst);
                    let case = format!("{shape} nested {levels} in {route}");
                    if read {
                        assert!(observed.is_ok(), "{case}");
                        assert_eq!(marks, 0, "{case}");
                    } else {
                        assert!(
                            matches!(observed, Err(Error::SessionProtectionUnavailable)),
                            "{case}"
                        );
                        assert_eq!(marks, 1, "{case}");
                        assert!(store.protected.load(Ordering::SeqCst), "{case}");
                    }
                }
            }
        }
    }

    /// The decoder recurses once for each array or object, to its own bound. The
    /// deepest answer it reads decodes on a thread of 512 KiB, and a deeper one is an
    /// error there: a decode that needs more stack kills the test process.
    #[test]
    fn the_deepest_answer_decodes_on_a_stack_of_512_kib() {
        let nested = |open: &str, innermost: &str, close: &str, levels: usize| {
            let around = levels - 1;
            format!("{}{innermost}{}", open.repeat(around), close.repeat(around))
        };
        let shapes = [
            ("[", "[]", "]"),
            (r#"{"a":"#, "{}", "}"),
            (r#"{"a":0,"b":"#, "{}", "}"),
        ];
        let decode = std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(move || {
                for (open, innermost, close) in shapes {
                    let deepest = nested(open, innermost, close, DECODER_DEPTH);
                    let value: Value =
                        decode_answer(deepest.as_bytes()).expect("an answer at the bound");
                    assert!(value.is_array() || value.is_object());
                    drop(value);
                    for levels in [DECODER_DEPTH + 1, 100_000] {
                        let deeper = nested(open, innermost, close, levels);
                        assert!(
                            decode_answer::<Value>(deeper.as_bytes()).is_err(),
                            "{open} nested {levels}"
                        );
                    }
                }
            })
            .expect("a thread");
        decode.join().expect("the decode");
    }

    #[test]
    fn the_pass_before_the_parse_rewrites_unpaired_escapes() {
        // A pair, an escaped backslash before text, and brackets and an escaped quote
        // inside a string: the caller's bytes.
        for kept in [
            r#"["\ud83d\ude00"]"#,
            r#"["\\ud800"]"#,
            r#"{"a]}[{":"[[[\"]"}"#,
        ] {
            let passed = without_lone_surrogates(kept.as_bytes());
            assert!(matches!(passed, Cow::Borrowed(_)), "{kept}");
            assert_eq!(&*passed, kept.as_bytes(), "{kept}");
        }
        for (unpaired, rewritten) in [
            (r#"["\ud800"]"#, r#"["\ufffd"]"#),
            (r#"["\udc00"]"#, r#"["\ufffd"]"#),
            (r#"["\uD800"]"#, r#"["\ufffd"]"#),
            (r#"["\ud800x\udc00"]"#, r#"["\ufffdx\ufffd"]"#),
            (r#"["\ud83d\ud83d\ude00"]"#, r#"["\ufffd\ud83d\ude00"]"#),
        ] {
            let passed = without_lone_surrogates(unpaired.as_bytes());
            assert_eq!(&*passed, rewritten.as_bytes(), "{unpaired}");
        }
    }

    #[test]
    fn an_armed_guard_marks_where_no_runtime_is_entered() {
        let (store, protection) = latch();
        let mut disarmed = Unchecked::armed(Some(&protection));
        disarmed.disarm();
        drop(disarmed);
        drop(Unchecked::armed(None));
        assert_eq!(store.marks.load(Ordering::SeqCst), 0);
        assert!(!protection.tainted.load(Ordering::Acquire));

        drop(Unchecked::armed(Some(&protection)));
        assert!(protection.tainted.load(Ordering::Acquire));
        assert_eq!(store.marks.load(Ordering::SeqCst), 1);
    }

    /// A runtime that has shut down drops the blocking task it is handed without
    /// running it. The mark is made where the task is dropped, before the guard's
    /// drop returns.
    #[test]
    fn an_armed_guard_marks_where_the_runtime_has_shut_down() {
        let (store, protection) = latch();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        drop(runtime);
        let _entered = handle.enter();
        drop(Unchecked::armed(Some(&protection)));
        assert!(protection.tainted.load(Ordering::Acquire));
        assert_eq!(store.marks.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn the_walk_follows_error_data() {
        let marked = marked_envelope(json!({"error": {"data": {"mirrored": true}}}));
        assert!(matches!(marked, Ok(true)));
    }

    #[test]
    fn the_session_content_table_names_served_ops() {
        let table = crate::wire_models::SESSION_CONTENT_OPS;
        let served: HashSet<&str> = crate::wire_models::OP_POLICIES
            .iter()
            .map(|(name, ..)| *name)
            .collect();
        let mut names = HashSet::new();
        for name in table {
            assert!(served.contains(name), "{name} is not a served operation");
            assert!(names.insert(*name), "{name} is listed twice");
        }
        assert!(names.contains("memory.set") && names.contains("memory.search"));
        assert!(!names.contains("memory.get"));
    }
}

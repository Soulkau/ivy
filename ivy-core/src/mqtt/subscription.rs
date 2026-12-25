use core::marker::PhantomData;

use embassy_sync::{blocking_mutex::raw::CriticalSectionRawMutex, signal::Signal};

use crate::codecs::{Codec, CodecError, Decode, Json};

///Trait alias for types that can be decoded inside of `Subscription`
pub trait Decodable<C: Codec>: for<'a> Decode<'a, C> + Send + 'static {}
///Blanket impl of any Codec<T> type that is Send
impl<T, C: Codec> Decodable<C> for T where T: for<'a> Decode<'a, C> + Send + 'static {}

/// Struct to poll messages for `topic`
///
/// Used by both: `MqttModule` to dispatch messages for `topic` and user to await messages by `next`
pub struct Subscription<T: 'static, C = Json>
where
    T: Decodable<C>,
    C: Codec,
{
    topic: &'static str,
    signal: &'static Signal<CriticalSectionRawMutex, T>,
    _codec: PhantomData<fn() -> C>,
}

impl<T, C> Clone for Subscription<T, C>
where
    T: Decodable<C>,
    C: Codec,
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<T, C> Copy for Subscription<T, C>
where
    T: Decodable<C>,
    C: Codec,
{
}

impl<T, C> Subscription<T, C>
where
    T: Decodable<C>,
    C: Codec,
{
    pub const fn new(topic: &'static str, signal: &'static Signal<CriticalSectionRawMutex, T>) -> Self {
        Self { topic, signal, _codec: PhantomData }
    }

    /// Waits for the next message on this subscription.
    ///
    /// Only the most recent message is kept: if several arrive before
    /// this is polled, earlier ones are dropped.
    pub async fn next(&self) -> T {
        self.signal.wait().await
    }
}
/// Used by `MqttModule` to erase generics from subscriptions and dispatch messages
pub trait ErasedSubscription: Sync {
    ///Returns topic of subscription
    fn topic(&self) -> &'static str;
    ///Passes buf to subscription
    fn dispatch(&self, buf: &[u8]) -> Result<(), CodecError>;
}

impl<T, C> ErasedSubscription for Subscription<T, C>
where
    T: Decodable<C>,
    C: Codec,
{
    fn topic(&self) -> &'static str {
        self.topic
    }

    /// Dispatches message
    ///
    /// Note: if deserialization fails, signal is left untouched (old value stays)
    fn dispatch(&self, buf: &[u8]) -> Result<(), CodecError> {
        let value = <T as Decode<C>>::decode(buf)?;
        self.signal.signal(value);
        Ok(())
    }
}

/// Copies a string made at runtime into static storage, so you get a `&'static str`.
///
/// Use it when a topic is only known at runtime, like one with a device ID in it.
///
/// # Usage
///
/// The default size is 64 bytes:
///
/// ```rust,ignore
/// let text = heapless::format!(64; "devices/{}/ota", device_id).unwrap();
/// let update_topic = topic!(text.as_str());
/// ```
///
/// Or give your own size:
///
/// ```rust,ignore
/// let long_topic = topic!(text.as_str(), 128);
/// ```
///
/// # Expansion
///
/// `topic!(text)` turns into roughly this:
///
/// ```rust,ignore
/// {
///     static __TOPIC: StaticCell<heapless::String<64>> = StaticCell::new();
///
///     let value: &str = &text;
///     let owned = heapless::String::<64>::try_from(value).expect("topic too long");
///
///     __TOPIC.init(owned).as_str()
/// }
/// ```
///
/// # Panics
///
/// - The string is longer than the size (counted in bytes).
/// - The same `topic!` line runs twice, because its storage can only be filled once.
///   Don't put it in loops, retries, or functions you call more than once.
#[macro_export]
macro_rules! topic {
    ($topic:expr $(,)?) => {
        $crate::topic!($topic, 64)
    };
    ($topic:expr, $size:expr $(,)?) => {{
        static __TOPIC: $crate::__private::static_cell::StaticCell<$crate::__private::heapless::String<{ $size }>> = $crate::__private::static_cell::StaticCell::new();

        let value: &str = &$topic;
        let owned = $crate::__private::heapless::String::<{ $size }>::try_from(value).expect("topic too long");

        __TOPIC.init(owned).as_str()
    }};
}

//! A browser `MessagePort` as the channel of [`crate::client`] and of the node's listener.
//!
//! A message is a JS object `{ t, id, ... }`; header values and body chunks are `Uint8Array`s
//! over their own `ArrayBuffer`, and a chunk's buffer is *transferred*, not copied.

use bytes::Bytes;
use futures::Sink;
use futures::Stream;
use futures::channel::mpsc;
use js_sys::Array;
use js_sys::Object;
use js_sys::Reflect;
use js_sys::Uint8Array;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use web_sys::MessageEvent;
use web_sys::MessagePort;

use crate::Down;
use crate::Fields;
use crate::Up;

fn set(object: &Object, key: &str, value: impl Into<JsValue>) {
    Reflect::set(object, &key.into(), &value.into()).expect("a plain object accepts any key");
}

fn bytes_of(data: &Bytes) -> Uint8Array {
    // A fresh buffer, so transferring it detaches nothing the caller holds.
    Uint8Array::from(data.as_ref())
}

fn fields_value(fields: &Fields) -> Array {
    fields
        .iter()
        .map(|(name, value)| {
            JsValue::from(Array::of2(
                &JsValue::from(name.as_str()),
                &JsValue::from(Uint8Array::from(value.as_slice())),
            ))
        })
        .collect::<Array>()
}

fn get(object: &JsValue, key: &str) -> JsValue {
    Reflect::get(object, &key.into()).expect("a message is an object")
}

fn fields_of(value: &JsValue) -> Fields {
    Array::from(value)
        .iter()
        .map(|pair| {
            let pair = Array::from(&pair);
            (
                pair.get(0).as_string().expect("a header name is a string"),
                Uint8Array::new(&pair.get(1)).to_vec(),
            )
        })
        .collect()
}

fn id_of(message: &JsValue) -> u64 {
    get(message, "id").as_f64().expect("a message has an id") as u64
}

fn chunk_of(message: &JsValue) -> (Bytes, bool) {
    (
        Bytes::from(Uint8Array::new(&get(message, "data")).to_vec()),
        get(message, "end").is_truthy(),
    )
}

/// The message and the buffers to transfer with it.
fn encode_up(up: &Up) -> (Object, Array) {
    let object = Object::new();
    let transfer = Array::new();
    match up {
        Up::Request {
            id,
            method,
            path,
            headers,
        } => {
            set(&object, "t", "req");
            set(&object, "id", *id as f64);
            set(&object, "method", method.as_str());
            set(&object, "path", path.as_str());
            set(&object, "headers", fields_value(headers));
        }
        Up::Chunk { id, data, end } => {
            set(&object, "t", "chunk");
            set(&object, "id", *id as f64);
            let buffer = bytes_of(data);
            transfer.push(&buffer.buffer());
            set(&object, "data", buffer);
            set(&object, "end", *end);
        }
        Up::Ack { id } => {
            set(&object, "t", "ack");
            set(&object, "id", *id as f64);
        }
        Up::Cancel { id } => {
            set(&object, "t", "cancel");
            set(&object, "id", *id as f64);
        }
    }
    (object, transfer)
}

fn decode_up(message: &JsValue) -> Up {
    let id = id_of(message);
    match get(message, "t").as_string().as_deref() {
        Some("req") => Up::Request {
            id,
            method: get(message, "method").as_string().expect("a method"),
            path: get(message, "path").as_string().expect("a path"),
            headers: fields_of(&get(message, "headers")),
        },
        Some("chunk") => {
            let (data, end) = chunk_of(message);
            Up::Chunk { id, data, end }
        }
        Some("ack") => Up::Ack { id },
        Some("cancel") => Up::Cancel { id },
        other => panic!("an unknown page-to-node message {other:?}"),
    }
}

fn encode_down(down: &Down) -> (Object, Array) {
    let object = Object::new();
    let transfer = Array::new();
    match down {
        Down::Response {
            id,
            status,
            headers,
        } => {
            set(&object, "t", "res");
            set(&object, "id", *id as f64);
            set(&object, "status", *status);
            set(&object, "headers", fields_value(headers));
        }
        Down::Chunk { id, data, end } => {
            set(&object, "t", "chunk");
            set(&object, "id", *id as f64);
            let buffer = bytes_of(data);
            transfer.push(&buffer.buffer());
            set(&object, "data", buffer);
            set(&object, "end", *end);
        }
        Down::Ack { id } => {
            set(&object, "t", "ack");
            set(&object, "id", *id as f64);
        }
        Down::Failed { id, message } => {
            set(&object, "t", "failed");
            set(&object, "id", *id as f64);
            set(&object, "message", message.as_str());
        }
    }
    (object, transfer)
}

fn decode_down(message: &JsValue) -> Down {
    let id = id_of(message);
    match get(message, "t").as_string().as_deref() {
        Some("res") => Down::Response {
            id,
            status: get(message, "status").as_f64().expect("a status") as u16,
            headers: fields_of(&get(message, "headers")),
        },
        Some("chunk") => {
            let (data, end) = chunk_of(message);
            Down::Chunk { id, data, end }
        }
        Some("ack") => Down::Ack { id },
        Some("failed") => Down::Failed {
            id,
            message: get(message, "message").as_string().expect("a message"),
        },
        other => panic!("an unknown node-to-page message {other:?}"),
    }
}

/// What arrives on a port, decoded.
pub struct PortStream<M> {
    inbox: mpsc::UnboundedReceiver<M>,
    // Dropping the closure would detach the handler.
    _handler: Closure<dyn FnMut(MessageEvent)>,
}

impl<M> Stream for PortStream<M> {
    type Item = M;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<M>> {
        std::pin::Pin::new(&mut self.inbox).poll_next(cx)
    }
}

fn receive<M: 'static>(port: &MessagePort, decode: fn(&JsValue) -> M) -> PortStream<M> {
    let (outbox, inbox) = mpsc::unbounded();
    let handler = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        // A closed receiver means nobody listens any more.
        drop(outbox.unbounded_send(decode(&event.data())));
    });
    port.set_onmessage(Some(handler.as_ref().unchecked_ref()));
    port.start();
    PortStream {
        inbox,
        _handler: handler,
    }
}

fn send<M: 'static>(
    port: MessagePort,
    encode: fn(&M) -> (Object, Array),
) -> impl Sink<M, Error = JsValue> + Unpin {
    Box::pin(futures::sink::unfold(
        port,
        move |port, message: M| async move {
            let (object, transfer) = encode(&message);
            port.post_message_with_transferable(&object, &transfer)?;
            Ok(port)
        },
    ))
}

/// The page's end of a port to the node: what [`crate::client`] takes.
pub fn page_end(port: MessagePort) -> (impl Sink<Up, Error = JsValue> + Unpin, PortStream<Down>) {
    let stream = receive(&port, decode_down);
    (send(port, encode_up), stream)
}

/// The node's end of a port to a page: the listener's channel.
pub fn node_end(port: MessagePort) -> (impl Sink<Down, Error = JsValue> + Unpin, PortStream<Up>) {
    let stream = receive(&port, decode_up);
    (send(port, encode_down), stream)
}

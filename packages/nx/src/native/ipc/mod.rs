//! The socket message format Nx processes share: `NX_MSG_` framing around a
//! JSON or MessagePack payload.

pub mod decode;
pub mod framing;
pub mod message_pack;
pub mod value;

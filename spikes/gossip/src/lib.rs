//! Prototype of an in-house memberlist/Serf implementation for the gossip
//! spike (ADR-0004). Verbatim copy of ronin's spikes/gossip-memberlist
//! prototype (ronin commit fc89c6f), which was written there from ronin's
//! docs/protocol/gossip.md.
pub mod msgpack;
pub mod node;
pub mod wire;

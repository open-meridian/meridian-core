//! A process that asks the conductor for its owner map, on a real broker (M5
//! 5.1). Shared, by its path, by the broker tests of the binaries that do.

use std::time::Duration;

use meridian_bus::routing::READ_OWNER_MAP;
use meridian_bus::Bus;
use meridian_domain::v1::{ReadOwnerMapReply, ReadOwnerMapRequest};
use prost::Message;

use super::as_the_runtime::{held, runtime_bus};
use super::asks_the_lake::answered;

/// A conductor, a stand-in, that answers by `answer`; returned once `asking`,
/// which asks for its map again within a few seconds, sends `topic` where it
/// says, to a lake reader at `r0`.
pub async fn once_the_conductor_answers(
    asking: &Bus,
    topic: &str,
    answer: fn(&ReadOwnerMapRequest) -> ReadOwnerMapReply,
) -> Bus {
    let conductor = runtime_bus("conductor", "conductor").await;
    conductor.serve(READ_OWNER_MAP, move |envelope| {
        let request = ReadOwnerMapRequest::decode(&envelope.payload[..]).unwrap();
        let reply = answer(&request).encode_to_vec();
        Ok(("meridian.v1.ReadOwnerMapReply".to_string(), reply))
    });
    held(&conductor).await;
    // One ask at a time: the map may be taken between any two.
    let mut asked = 0;
    while answered(asking, topic).await != "reader at r0" {
        asked += 1;
        assert!(asked < 100, "still asked of any, the conductor answering");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    conductor
}

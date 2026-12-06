//! cTrader Open API messages. This module holds Spotware's protobuf types, which `build.rs`
//! generates from `proto/`. It also holds the payload type of each message the adapter uses, and
//! the `ProtoMessage` envelope.
//!
//! A frame is one binary WebSocket message that holds one `ProtoMessage`. The `ProtoMessage` has
//! the payload type, the encoded message, and the `clientMsgId`. The request sets the
//! `clientMsgId`, and its response echoes it (help.ctrader.com/open-api, "Send and receive
//! Protobuf messages"). Errors come back as `ProtoOAErrorRes`, or the proxy's `ProtoErrorRes`,
//! under the request's `clientMsgId`.

use std::fmt::Display;

use prost::Message as _;
use zeroize::Zeroize;

#[allow(
    clippy::all,
    clippy::pedantic,
    missing_docs,
    dead_code,
    unreachable_pub
)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/ctrader_open_api.rs"));
}

pub(crate) use proto::{
    ProtoErrorRes, ProtoHeartbeatEvent, ProtoMessage, ProtoOaAccountAuthReq, ProtoOaAccountAuthRes,
    ProtoOaAccountDisconnectEvent, ProtoOaAccountType, ProtoOaAccountsTokenInvalidatedEvent,
    ProtoOaAmendOrderReq, ProtoOaAmendPositionSltpReq, ProtoOaApplicationAuthReq,
    ProtoOaApplicationAuthRes, ProtoOaAsset, ProtoOaAssetClass, ProtoOaAssetClassListReq,
    ProtoOaAssetClassListRes, ProtoOaAssetListReq, ProtoOaAssetListRes, ProtoOaCancelOrderReq,
    ProtoOaClientDisconnectEvent, ProtoOaClosePositionReq, ProtoOaDeal,
    ProtoOaDealListByPositionIdReq, ProtoOaDealListByPositionIdRes, ProtoOaDealListReq,
    ProtoOaDealListRes, ProtoOaDealStatus, ProtoOaDynamicLeverage, ProtoOaErrorRes,
    ProtoOaExecutionEvent, ProtoOaExecutionType, ProtoOaGetDynamicLeverageByIdReq,
    ProtoOaGetDynamicLeverageByIdRes, ProtoOaGetTickDataReq, ProtoOaGetTickDataRes,
    ProtoOaLightSymbol, ProtoOaNewOrderReq, ProtoOaOrder, ProtoOaOrderDetailsReq,
    ProtoOaOrderDetailsRes, ProtoOaOrderErrorEvent, ProtoOaOrderListReq, ProtoOaOrderListRes,
    ProtoOaOrderStatus, ProtoOaOrderTriggerMethod, ProtoOaOrderType, ProtoOaPayloadType,
    ProtoOaPosition, ProtoOaPositionStatus, ProtoOaQuoteType, ProtoOaReconcileReq,
    ProtoOaReconcileRes, ProtoOaRefreshTokenReq, ProtoOaRefreshTokenRes, ProtoOaSpotEvent,
    ProtoOaSubscribeSpotsReq, ProtoOaSubscribeSpotsRes, ProtoOaSymbol, ProtoOaSymbolByIdReq,
    ProtoOaSymbolByIdRes, ProtoOaSymbolCategory, ProtoOaSymbolCategoryListReq,
    ProtoOaSymbolCategoryListRes, ProtoOaSymbolsListReq, ProtoOaSymbolsListRes, ProtoOaTickData,
    ProtoOaTimeInForce, ProtoOaTradeSide, ProtoOaTrader, ProtoOaTraderReq, ProtoOaTraderRes,
    ProtoOaUnsubscribeSpotsReq, ProtoOaUnsubscribeSpotsRes, ProtoPayloadType,
};
// Tests use these to build synthetic positions, deals and leverage tiers
#[cfg(test)]
pub(crate) use proto::{
    ProtoOaClosePositionDetail, ProtoOaDynamicLeverageTier, ProtoOaExpectedMarginRes,
    ProtoOaTradeData,
};

pub(crate) trait Payload: prost::Message + Default {
    const TYPE: u32;
}

macro_rules! payload {
    ($($message:ident => $payload_type:expr),* $(,)?) => {
        $(impl Payload for $message {
            const TYPE: u32 = $payload_type as u32;
        })*
    };
}

payload! {
    ProtoHeartbeatEvent => ProtoPayloadType::HeartbeatEvent,
    ProtoErrorRes => ProtoPayloadType::ErrorRes,
    ProtoOaErrorRes => ProtoOaPayloadType::ProtoOaErrorRes,
    ProtoOaApplicationAuthReq => ProtoOaPayloadType::ProtoOaApplicationAuthReq,
    ProtoOaApplicationAuthRes => ProtoOaPayloadType::ProtoOaApplicationAuthRes,
    ProtoOaAccountAuthReq => ProtoOaPayloadType::ProtoOaAccountAuthReq,
    ProtoOaAccountAuthRes => ProtoOaPayloadType::ProtoOaAccountAuthRes,
    ProtoOaAccountsTokenInvalidatedEvent => ProtoOaPayloadType::ProtoOaAccountsTokenInvalidatedEvent,
    ProtoOaAccountDisconnectEvent => ProtoOaPayloadType::ProtoOaAccountDisconnectEvent,
    ProtoOaClientDisconnectEvent => ProtoOaPayloadType::ProtoOaClientDisconnectEvent,
    ProtoOaRefreshTokenReq => ProtoOaPayloadType::ProtoOaRefreshTokenReq,
    ProtoOaRefreshTokenRes => ProtoOaPayloadType::ProtoOaRefreshTokenRes,
    ProtoOaAssetListReq => ProtoOaPayloadType::ProtoOaAssetListReq,
    ProtoOaAssetListRes => ProtoOaPayloadType::ProtoOaAssetListRes,
    ProtoOaAssetClassListReq => ProtoOaPayloadType::ProtoOaAssetClassListReq,
    ProtoOaAssetClassListRes => ProtoOaPayloadType::ProtoOaAssetClassListRes,
    ProtoOaSymbolCategoryListReq => ProtoOaPayloadType::ProtoOaSymbolCategoryReq,
    ProtoOaSymbolCategoryListRes => ProtoOaPayloadType::ProtoOaSymbolCategoryRes,
    ProtoOaSymbolsListReq => ProtoOaPayloadType::ProtoOaSymbolsListReq,
    ProtoOaSymbolsListRes => ProtoOaPayloadType::ProtoOaSymbolsListRes,
    ProtoOaSymbolByIdReq => ProtoOaPayloadType::ProtoOaSymbolByIdReq,
    ProtoOaSymbolByIdRes => ProtoOaPayloadType::ProtoOaSymbolByIdRes,
    ProtoOaGetDynamicLeverageByIdReq => ProtoOaPayloadType::ProtoOaGetDynamicLeverageReq,
    ProtoOaGetDynamicLeverageByIdRes => ProtoOaPayloadType::ProtoOaGetDynamicLeverageRes,
    ProtoOaGetTickDataReq => ProtoOaPayloadType::ProtoOaGetTickdataReq,
    ProtoOaGetTickDataRes => ProtoOaPayloadType::ProtoOaGetTickdataRes,
    ProtoOaSubscribeSpotsReq => ProtoOaPayloadType::ProtoOaSubscribeSpotsReq,
    ProtoOaSubscribeSpotsRes => ProtoOaPayloadType::ProtoOaSubscribeSpotsRes,
    ProtoOaUnsubscribeSpotsReq => ProtoOaPayloadType::ProtoOaUnsubscribeSpotsReq,
    ProtoOaUnsubscribeSpotsRes => ProtoOaPayloadType::ProtoOaUnsubscribeSpotsRes,
    ProtoOaSpotEvent => ProtoOaPayloadType::ProtoOaSpotEvent,
    ProtoOaTraderReq => ProtoOaPayloadType::ProtoOaTraderReq,
    ProtoOaTraderRes => ProtoOaPayloadType::ProtoOaTraderRes,
    ProtoOaReconcileReq => ProtoOaPayloadType::ProtoOaReconcileReq,
    ProtoOaReconcileRes => ProtoOaPayloadType::ProtoOaReconcileRes,
    ProtoOaDealListReq => ProtoOaPayloadType::ProtoOaDealListReq,
    ProtoOaDealListRes => ProtoOaPayloadType::ProtoOaDealListRes,
    ProtoOaDealListByPositionIdReq => ProtoOaPayloadType::ProtoOaDealListByPositionIdReq,
    ProtoOaDealListByPositionIdRes => ProtoOaPayloadType::ProtoOaDealListByPositionIdRes,
    ProtoOaOrderListReq => ProtoOaPayloadType::ProtoOaOrderListReq,
    ProtoOaOrderListRes => ProtoOaPayloadType::ProtoOaOrderListRes,
    ProtoOaOrderDetailsReq => ProtoOaPayloadType::ProtoOaOrderDetailsReq,
    ProtoOaOrderDetailsRes => ProtoOaPayloadType::ProtoOaOrderDetailsRes,
    ProtoOaNewOrderReq => ProtoOaPayloadType::ProtoOaNewOrderReq,
    ProtoOaAmendOrderReq => ProtoOaPayloadType::ProtoOaAmendOrderReq,
    ProtoOaAmendPositionSltpReq => ProtoOaPayloadType::ProtoOaAmendPositionSltpReq,
    ProtoOaCancelOrderReq => ProtoOaPayloadType::ProtoOaCancelOrderReq,
    ProtoOaClosePositionReq => ProtoOaPayloadType::ProtoOaClosePositionReq,
    ProtoOaExecutionEvent => ProtoOaPayloadType::ProtoOaExecutionEvent,
    ProtoOaOrderErrorEvent => ProtoOaPayloadType::ProtoOaOrderErrorEvent,
}

pub(crate) trait TradeRequest: Payload {
    fn set_account(&mut self, ctid_trader_account_id: i64);
}

macro_rules! trade_request {
    ($($message:ident),* $(,)?) => {
        $(impl TradeRequest for $message {
            fn set_account(&mut self, ctid_trader_account_id: i64) {
                self.ctid_trader_account_id = ctid_trader_account_id;
            }
        })*
    };
}

trade_request! {
    ProtoOaNewOrderReq,
    ProtoOaAmendOrderReq,
    ProtoOaAmendPositionSltpReq,
    ProtoOaCancelOrderReq,
    ProtoOaClosePositionReq,
}

/// Returns whether `payload_type` counts against cTrader's historical request limit.
///
/// The limit is 5 a second per connection. The tick requests, the deal lists and the order list
/// count against it. Spotware's docs name no list of either kind, so these requests are held to
/// the lower limit.
pub(crate) fn is_historical(payload_type: u32) -> bool {
    [
        ProtoOaGetTickDataReq::TYPE,
        ProtoOaDealListReq::TYPE,
        ProtoOaDealListByPositionIdReq::TYPE,
        ProtoOaOrderListReq::TYPE,
    ]
    .contains(&payload_type)
}

pub(crate) fn payload_name(payload_type: u32) -> String {
    let known = i32::try_from(payload_type).ok().and_then(|n| {
        ProtoOaPayloadType::try_from(n)
            .map(|t| t.as_str_name())
            .or_else(|_| ProtoPayloadType::try_from(n).map(|t| t.as_str_name()))
            .ok()
    });
    known.map_or_else(|| payload_type.to_string(), str::to_owned)
}

pub(crate) fn frame<M: Payload>(message: &M, client_msg_id: Option<String>) -> Vec<u8> {
    ProtoMessage {
        payload_type: M::TYPE,
        payload: Some(message.encode_to_vec()),
        client_msg_id,
    }
    .encode_to_vec()
}

/// Works as `frame`, then wipes the encoded copy of the message once the frame holds it.
///
/// The frame itself goes to the transport, out of the adapter's reach.
pub(crate) fn secret_frame<M: Payload>(message: &M, client_msg_id: Option<String>) -> Vec<u8> {
    let mut envelope = ProtoMessage {
        payload_type: M::TYPE,
        payload: Some(message.encode_to_vec()),
        client_msg_id,
    };
    let frame = envelope.encode_to_vec();
    envelope.payload.zeroize();
    frame
}

pub(crate) fn open<M: Payload>(envelope: &ProtoMessage) -> Result<M, CTraderError> {
    let payload = envelope.payload.as_deref().unwrap_or_default();
    let malformed = |e: prost::DecodeError| {
        CTraderError::Protocol(format!(
            "malformed {}: {e}",
            payload_name(envelope.payload_type)
        ))
    };

    match envelope.payload_type {
        t if t == M::TYPE => M::decode(payload).map_err(malformed),
        t if t == ProtoOaErrorRes::TYPE => {
            let error = ProtoOaErrorRes::decode(payload).map_err(malformed)?;
            Err(CTraderError::Venue {
                code: error.error_code,
                description: error.description,
            })
        }
        t if t == ProtoErrorRes::TYPE => {
            let error = ProtoErrorRes::decode(payload).map_err(malformed)?;
            Err(CTraderError::Venue {
                code: error.error_code,
                description: error.description,
            })
        }
        other => Err(CTraderError::Protocol(format!(
            "expected {}, received {}",
            payload_name(M::TYPE),
            payload_name(other)
        ))),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CTraderError {
    /// An error from cTrader, with a `ProtoOAErrorCode` or `ProtoErrorCode` name and a description.
    Venue {
        code: String,
        description: Option<String>,
    },
    Session(String),
    ConnectionLost,
    Timeout,
    Transport(String),
    Protocol(String),
}

impl Display for CTraderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Venue {
                code,
                description: Some(description),
            } => write!(f, "cTrader error {code}: {description}"),
            Self::Venue {
                code,
                description: None,
            } => write!(f, "cTrader error {code}"),
            Self::Session(reason) => write!(f, "no cTrader session: {reason}"),
            Self::ConnectionLost => f.write_str("the cTrader connection was lost"),
            Self::Timeout => f.write_str("cTrader did not answer in time"),
            Self::Transport(e) => write!(f, "sending to cTrader: {e}"),
            Self::Protocol(e) => write!(f, "unexpected cTrader response: {e}"),
        }
    }
}

impl std::error::Error for CTraderError {}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    fn envelope<M: Payload>(message: &M) -> ProtoMessage {
        ProtoMessage::decode(frame(message, Some("7".to_owned())).as_slice()).unwrap()
    }

    #[rstest]
    fn a_frame_is_the_envelope_of_the_message_and_its_id() {
        let request = ProtoOaSymbolByIdReq {
            ctid_trader_account_id: 1_000_001,
            symbol_id: vec![1, 41],
            ..Default::default()
        };

        let envelope = envelope(&request);

        assert_eq!(envelope.payload_type, 2116);
        assert_eq!(envelope.client_msg_id.as_deref(), Some("7"));
        assert_eq!(open::<ProtoOaSymbolByIdReq>(&envelope), Ok(request));
    }

    #[rstest]
    fn a_secret_frame_is_the_same_frame() {
        let request = ProtoOaApplicationAuthReq {
            client_id: "12345_clientIdValue".to_owned(),
            client_secret: "clientSecretValue".to_owned(),
            ..Default::default()
        };

        assert_eq!(
            secret_frame(&request, Some("1".to_owned())),
            frame(&request, Some("1".to_owned()))
        );
    }

    #[rstest]
    fn a_proxy_error_response_opens_as_the_venue_error() {
        let error = ProtoErrorRes {
            error_code: "BLOCKED_PAYLOAD_TYPE".to_owned(),
            ..Default::default()
        };

        let opened = open::<ProtoOaAssetListRes>(&envelope(&error));

        assert_eq!(
            opened,
            Err(CTraderError::Venue {
                code: "BLOCKED_PAYLOAD_TYPE".to_owned(),
                description: None,
            })
        );
    }

    #[rstest]
    fn another_message_is_a_protocol_error_naming_both() {
        let opened = open::<ProtoOaAssetListRes>(&envelope(&ProtoOaSymbolsListRes::default()));

        let Err(CTraderError::Protocol(error)) = &opened else {
            panic!("{opened:?}");
        };
        assert!(error.contains("PROTO_OA_ASSET_LIST_RES"), "{error}");
        assert!(error.contains("PROTO_OA_SYMBOLS_LIST_RES"), "{error}");
    }

    #[rstest]
    fn a_malformed_payload_is_a_protocol_error() {
        let envelope = ProtoMessage {
            payload_type: ProtoOaAssetListRes::TYPE,
            payload: Some(vec![0xff, 0xff, 0xff]),
            client_msg_id: None,
        };

        let opened = open::<ProtoOaAssetListRes>(&envelope);

        assert!(
            matches!(&opened, Err(CTraderError::Protocol(e)) if e.starts_with("malformed PROTO_OA_ASSET_LIST_RES")),
            "{opened:?}"
        );
    }

    #[rstest]
    #[case::tick_data(ProtoOaGetTickDataReq::TYPE, true)]
    #[case::deal_list(ProtoOaDealListReq::TYPE, true)]
    #[case::deal_list_by_position(ProtoOaDealListByPositionIdReq::TYPE, true)]
    #[case::order_list(ProtoOaOrderListReq::TYPE, true)]
    #[case::new_order(ProtoOaNewOrderReq::TYPE, false)]
    #[case::reconcile(ProtoOaReconcileReq::TYPE, false)]
    #[case::symbol_by_id(ProtoOaSymbolByIdReq::TYPE, false)]
    fn tick_deal_and_order_list_requests_are_historical_others_not(
        #[case] payload_type: u32,
        #[case] expected: bool,
    ) {
        assert_eq!(is_historical(payload_type), expected);
    }

    #[rstest]
    #[case::open_api(2131, "PROTO_OA_SPOT_EVENT")]
    #[case::common(51, "HEARTBEAT_EVENT")]
    #[case::unknown(9999, "9999")]
    fn a_payload_type_is_named_as_the_proto_spells_it_or_by_its_number(
        #[case] payload_type: u32,
        #[case] name: &str,
    ) {
        assert_eq!(payload_name(payload_type), name);
    }
}

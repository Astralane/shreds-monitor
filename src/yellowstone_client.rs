use bytes::Bytes;
use futures::{channel::mpsc, sink::Sink, stream::Stream};
use std::convert::TryInto;
use tonic::{
    Request, Response, Status,
    codec::Streaming,
    metadata::{AsciiMetadataValue, errors::InvalidMetadataValue},
    service::interceptor::InterceptedService,
    transport::{ClientTlsConfig, Endpoint, channel::Channel},
};

use crate::proto::geyser::{SubscribeRequest, SubscribeUpdate, geyser_client::GeyserClient};

#[derive(Clone, Debug)]
pub struct InterceptorXToken {
    pub x_token: Option<AsciiMetadataValue>,
}

impl tonic::service::Interceptor for InterceptorXToken {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(token) = self.x_token.clone() {
            request.metadata_mut().insert("x-token", token);
        }
        Ok(request)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GeyserGrpcClientError {
    #[error("gRPC status: {0}")]
    TonicStatus(#[from] Status),
    #[error("subscribe send error: {0}")]
    SubscribeSendError(#[from] mpsc::SendError),
}

pub struct GeyserGrpcClient {
    geyser: GeyserClient<InterceptedService<Channel, InterceptorXToken>>,
}

impl GeyserGrpcClient {
    pub fn build_from_shared(endpoint: impl Into<Bytes>) -> Result<GeyserGrpcBuilder, GeyserGrpcBuilderError> {
        Ok(GeyserGrpcBuilder::new(Endpoint::from_shared(endpoint)?))
    }

    pub async fn subscribe(
        &mut self,
    ) -> Result<
        (
            impl Sink<SubscribeRequest, Error = mpsc::SendError>,
            impl Stream<Item = Result<SubscribeUpdate, Status>>,
        ),
        GeyserGrpcClientError,
    > {
        let (subscribe_tx, subscribe_rx) = mpsc::unbounded::<SubscribeRequest>();
        let response: Response<Streaming<SubscribeUpdate>> = self.geyser.subscribe(subscribe_rx).await?;
        Ok((subscribe_tx, response.into_inner()))
    }

    fn new(geyser: GeyserClient<InterceptedService<Channel, InterceptorXToken>>) -> Self {
        Self { geyser }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum GeyserGrpcBuilderError {
    #[error("invalid x-token: {0}")]
    Metadata(#[from] InvalidMetadataValue),
    #[error("tonic transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
}

pub struct GeyserGrpcBuilder {
    endpoint: Endpoint,
    x_token: Option<AsciiMetadataValue>,
}

impl GeyserGrpcBuilder {
    fn new(endpoint: Endpoint) -> Self {
        Self { endpoint, x_token: None }
    }

    pub async fn connect(self) -> Result<GeyserGrpcClient, GeyserGrpcBuilderError> {
        let channel = self.endpoint.connect().await?;
        let interceptor = InterceptorXToken { x_token: self.x_token };
        let geyser = GeyserClient::with_interceptor(channel, interceptor)
            .max_decoding_message_size(64 * 1024 * 1024);
        Ok(GeyserGrpcClient::new(geyser))
    }

    pub fn x_token<T>(mut self, x_token: Option<T>) -> Result<Self, GeyserGrpcBuilderError>
    where
        T: TryInto<AsciiMetadataValue, Error = InvalidMetadataValue>,
    {
        self.x_token = x_token.map(|v| v.try_into()).transpose()?;
        Ok(self)
    }

    pub fn tls_config(mut self, tls: ClientTlsConfig) -> Result<Self, GeyserGrpcBuilderError> {
        self.endpoint = self.endpoint.tls_config(tls)?;
        Ok(self)
    }
}

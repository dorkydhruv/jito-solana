//! Block Engine & Relayer gRPC JWT challenge-response authentication
//!
//! Mirrors `core/src/proxy/auth.rs` so `jito-builder` authenticates seamlessly
//! with Jito Block Engine (`Role::Validator`).

use {
    anyhow::{Result, anyhow, bail},
    arc_swap::ArcSwap,
    jito_protos::proto::auth::{
        GenerateAuthChallengeRequest, GenerateAuthTokensRequest, RefreshAccessTokenRequest, Role,
        Token, auth_service_client::AuthServiceClient,
    },
    solana_keypair::Keypair,
    solana_pubkey::Pubkey,
    solana_signer::Signer,
    std::{
        sync::Arc,
        time::{Duration, SystemTime, UNIX_EPOCH},
    },
    tokio::time::timeout,
    tonic::{
        Request, Status,
        service::Interceptor,
        transport::{Channel, Endpoint},
    },
};

#[derive(Clone)]
pub struct AuthInterceptor {
    access_token: Arc<ArcSwap<Token>>,
}

impl Interceptor for AuthInterceptor {
    fn call(&mut self, mut request: Request<()>) -> std::result::Result<Request<()>, Status> {
        let header_val = format!("Bearer {}", self.access_token.load().value)
            .parse()
            .map_err(|_| Status::invalid_argument("Failed to parse authorization token"))?;
        request.metadata_mut().insert("authorization", header_val);
        Ok(request)
    }
}

pub struct AuthRefreshState {
    auth_client: AuthServiceClient<Channel>,
    access_token: Arc<ArcSwap<Token>>,
    refresh_token: Token,
    identity: Pubkey,
}

impl AuthRefreshState {
    pub async fn connect_and_authenticate(
        endpoint: &Endpoint,
        connect_timeout: Duration,
        keypair: &Keypair,
    ) -> Result<Self> {
        let channel = timeout(connect_timeout, endpoint.connect())
            .await
            .map_err(|_| anyhow!("Auth connection timed out"))??;
        let mut auth_client = AuthServiceClient::new(channel);
        let (access_token, refresh_token) = timeout(
            connect_timeout,
            generate_auth_tokens(&mut auth_client, keypair),
        )
        .await
        .map_err(|_| anyhow!("generate_auth_tokens timed out"))??;

        Ok(Self {
            auth_client,
            access_token: Arc::new(ArcSwap::from_pointee(access_token)),
            refresh_token,
            identity: keypair.pubkey(),
        })
    }

    pub fn interceptor(&self) -> AuthInterceptor {
        AuthInterceptor {
            access_token: self.access_token.clone(),
        }
    }

    pub fn validate_identity(&self, current_pubkey: Pubkey) -> Result<()> {
        if current_pubkey != self.identity {
            bail!(
                "Validator identity changed ({} -> {current_pubkey})",
                self.identity
            );
        }
        Ok(())
    }

    pub async fn maybe_refresh(
        &mut self,
        keypair: &Keypair,
        connect_timeout: Duration,
        refresh_within_secs: u64,
    ) -> Result<(bool, bool)> {
        self.validate_identity(keypair.pubkey())?;
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let deadline = now_secs.saturating_add_unsigned(refresh_within_secs);

        if expires_by(&self.refresh_token, deadline) {
            let (new_access, new_refresh) = timeout(
                connect_timeout,
                generate_auth_tokens(&mut self.auth_client, keypair),
            )
            .await
            .map_err(|_| anyhow!("generate_auth_tokens timed out"))??;
            self.access_token.store(Arc::new(new_access));
            self.refresh_token = new_refresh;
            Ok((true, true))
        } else if expires_by(&self.access_token.load(), deadline) {
            let new_access = timeout(
                connect_timeout,
                refresh_access_token(&mut self.auth_client, &self.refresh_token),
            )
            .await
            .map_err(|_| anyhow!("refresh_access_token timed out"))??;
            self.access_token.store(Arc::new(new_access));
            Ok((true, false))
        } else {
            Ok((false, false))
        }
    }
}

pub fn format_auth_challenge(pubkey: &Pubkey, challenge: &str) -> String {
    format!("{pubkey}-{challenge}")
}

pub fn expires_by(token: &Token, deadline: i64) -> bool {
    token
        .expires_at_utc
        .as_ref()
        .is_none_or(|ts| ts.seconds <= deadline)
}

pub fn validate_token(maybe_token: Option<Token>) -> Result<Token> {
    let token = maybe_token.ok_or_else(|| anyhow!("Received null auth token"))?;
    if token.value.is_empty() {
        bail!("Auth token value is empty");
    }
    if token.expires_at_utc.is_none() {
        bail!("Auth token expires_at_utc is null");
    }
    Ok(token)
}

async fn generate_auth_tokens(
    auth_client: &mut AuthServiceClient<Channel>,
    keypair: &Keypair,
) -> Result<(Token, Token)> {
    let challenge_resp = auth_client
        .generate_auth_challenge(GenerateAuthChallengeRequest {
            role: Role::Validator as i32,
            pubkey: keypair.pubkey().as_ref().to_vec(),
        })
        .await?
        .into_inner();

    let formatted = format_auth_challenge(&keypair.pubkey(), &challenge_resp.challenge);
    let signed_challenge = keypair.sign_message(formatted.as_bytes()).as_ref().to_vec();

    let tokens_resp = auth_client
        .generate_auth_tokens(GenerateAuthTokensRequest {
            challenge: formatted,
            client_pubkey: keypair.pubkey().as_ref().to_vec(),
            signed_challenge,
        })
        .await?
        .into_inner();

    Ok((
        validate_token(tokens_resp.access_token)?,
        validate_token(tokens_resp.refresh_token)?,
    ))
}

async fn refresh_access_token(
    auth_client: &mut AuthServiceClient<Channel>,
    refresh_token: &Token,
) -> Result<Token> {
    let resp = auth_client
        .refresh_access_token(RefreshAccessTokenRequest {
            refresh_token: refresh_token.value.clone(),
        })
        .await?
        .into_inner();
    validate_token(resp.access_token)
}

#[cfg(test)]
mod tests {
    use {super::*, prost_types::Timestamp};

    #[test]
    fn test_format_auth_challenge() {
        let kp = Keypair::new();
        let formatted = format_auth_challenge(&kp.pubkey(), "abc-123");
        assert_eq!(formatted, format!("{}-abc-123", kp.pubkey()));
    }

    #[test]
    fn test_validate_token_and_expiry() {
        assert!(validate_token(None).is_err());
        assert!(
            validate_token(Some(Token {
                value: String::new(),
                expires_at_utc: Some(Timestamp {
                    seconds: 100,
                    nanos: 0
                }),
            }))
            .is_err()
        );

        let valid = validate_token(Some(Token {
            value: "jwt-123".into(),
            expires_at_utc: Some(Timestamp {
                seconds: 200,
                nanos: 0,
            }),
        }))
        .unwrap();
        assert!(!expires_by(&valid, 199));
        assert!(expires_by(&valid, 200));
    }
}

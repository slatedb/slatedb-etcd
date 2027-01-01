use super::*;
use crate::auth::Command;
use serde::de::DeserializeOwned;

/// Takes a token out of `Service::renewing` when its renewal ends.
struct Renewing<'a>(&'a Service, &'a str);

impl Drop for Renewing<'_> {
    fn drop(&mut self) {
        self.0.renewing.lock().unwrap().remove(self.1);
    }
}

impl Service {
    /// The credentials of `request`, which uses its token now.
    pub(super) fn credentials<T>(&self, request: &Request<T>) -> crate::auth::Credentials {
        let credentials = credentials(request);
        self.used(&credentials);
        credentials
    }

    /// Keep the simple token of a request good for its lifetime from now on, as etcd does at each
    /// use. The request does not wait. Most uses change nothing. See `TokenIssuer::renewal`.
    pub(super) fn used(&self, credentials: &crate::auth::Credentials) {
        if credentials.token.is_empty() || !self.renewal_due(credentials) {
            return;
        }
        let token = credentials.token.clone();
        if !self.renewing.lock().unwrap().insert(token) {
            return;
        }
        let (service, credentials) = (self.clone(), credentials.clone());
        tokio::spawn(async move {
            let _renewing = Renewing(&service, &credentials.token);
            // After a failure, the next use tries again.
            if let Err(error) = service.renew(&credentials).await {
                tracing::debug!(%error, "cannot renew an auth token");
            }
        });
    }

    fn renewal_due(&self, credentials: &crate::auth::Credentials) -> bool {
        // The first requests of a process can come before the view. Then `renew` decides.
        self.forwarding
            .view()
            .is_none_or(|view| self.tokens.renewal(&view.auth(), credentials).is_some())
    }

    async fn renew(&self, credentials: &crate::auth::Credentials) -> Result<(), Status> {
        let view = self.forward_view().await?;
        let Some(command) = self.tokens.renewal(&view.auth(), credentials) else {
            return Ok(());
        };
        let (tx, rx) = oneshot::channel();
        self.submit(Event::Authenticated(
            credentials.clone(),
            Box::new(Event::Auth(command, tx)),
        ))?;
        let timed_out = "etcdserver: auth request timed out";
        match wait_reply(rx, Duration::from_secs(10), timed_out).await? {
            Ok(_) => Ok(()),
            // Any request with the token makes the leader renew it. This one reads no data.
            Err(error) if error.error == "not leader" => {
                let used = self.peer_channel(error.leader_id).await?;
                let probe = RangeRequest {
                    key: vec![0],
                    serializable: true,
                    count_only: true,
                    ..Default::default()
                };
                let result = KvClient::new(used.channel())
                    .range(forward_auth(probe, credentials))
                    .await;
                // A user without a grant for the key gets `PermissionDenied`, after the use.
                match self.forwarded(&used, result) {
                    Err(status) if status.code() != tonic::Code::PermissionDenied => Err(status),
                    _ => Ok(()),
                }
            }
            Err(error) => Err(node_status(error, "")),
        }
    }

    pub(super) async fn forward_unary<T, R>(
        &self,
        leader: u64,
        path: &'static str,
        body: T,
        credentials: &crate::auth::Credentials,
    ) -> Result<R, Status>
    where
        T: Message + Default + Send + Sync + 'static,
        R: Message + Default + Send + Sync + serde::Serialize + DeserializeOwned + 'static,
    {
        let used = self.peer_channel(leader).await?;
        let mut client = tonic::client::Grpc::new(used.channel());
        let response: Response<R> = self.forwarded(
            &used,
            async {
                client
                    .ready()
                    .await
                    .map_err(|e| Status::unavailable(e.to_string()))?;
                client
                    .unary(
                        forward_auth(body, credentials),
                        tonic::codegen::http::uri::PathAndQuery::from_static(path),
                        tonic_prost::ProstCodec::default(),
                    )
                    .await
            }
            .await,
        )?;
        if !path.starts_with("/etcdserverpb.Cluster/")
            && path != "/etcdserverpb.Maintenance/MoveLeader"
        {
            self.local_barrier().await?;
        }
        let mut value = serde_json::to_value(response.into_inner())
            .map_err(|e| Status::internal(e.to_string()))?;
        if let Some(header) = value
            .get_mut("header")
            .and_then(serde_json::Value::as_object_mut)
        {
            header.insert("member_id".into(), serde_json::json!(self.member));
        }
        serde_json::from_value(value).map_err(|e| Status::internal(e.to_string()))
    }

    async fn auth_call<T, R>(
        &self,
        request: Request<T>,
        command: Command,
        path: &'static str,
    ) -> Result<Response<R>, Status>
    where
        T: Message + Default + Send + Sync + 'static,
        R: Message + Default + Send + Sync + serde::Serialize + DeserializeOwned + 'static,
    {
        let credentials = self.credentials(&request);
        let forwarded = is_forwarded(&request);
        let (tx, rx) = oneshot::channel();
        self.submit(Event::Authenticated(
            credentials.clone(),
            Box::new(Event::Auth(command, tx)),
        ))?;
        let timed_out = "etcdserver: auth request timed out";
        let response = match wait_reply(rx, Duration::from_secs(10), timed_out).await? {
            Ok(value) => {
                let mut value = decode::<serde_json::Value>(value)?;
                value["header"]["member_id"] = serde_json::json!(self.member);
                serde_json::from_value(value).map_err(|e| Status::internal(e.to_string()))?
            }
            Err(error) if error.error == "not leader" && !forwarded => {
                self.forward_unary(error.leader_id, path, request.into_inner(), &credentials)
                    .await?
            }
            Err(error) => return Err(node_status(error, "")),
        };
        Ok(Response::new(response))
    }
}

async fn hash_password(password: String) -> Result<String, Status> {
    // bcrypt reads 72 bytes, and its Go library refuses to drop the rest.
    if password.len() > 72 {
        return Err(Status::unknown("bcrypt: password length exceeds 72 bytes"));
    }
    tokio::task::spawn_blocking(move || bcrypt::hash(password, 10))
        .await
        .map_err(|e| Status::internal(e.to_string()))?
        .map_err(|e| Status::invalid_argument(e.to_string()))
}

#[tonic::async_trait]
impl auth_server::Auth for Service {
    async fn authenticate(
        &self,
        request: Request<AuthenticateRequest>,
    ) -> Result<Response<AuthenticateResponse>, Status> {
        self.local_barrier().await?;
        let (tx, rx) = oneshot::channel();
        self.events
            .send(Event::AuthLookup(request.get_ref().name.clone(), tx))
            .await
            .map_err(|_| Status::unavailable("etcdserver: node unavailable"))?;
        let value = rx
            .await
            .map_err(|_| Status::unavailable("etcdserver: node unavailable"))?
            .map_err(|e| Status::unavailable(e.error))?;
        let stored: String = decode(value)?;
        let hash = stored.clone();
        let password = request.get_ref().password.clone();
        let verified = tokio::task::spawn_blocking(move || bcrypt::verify(password, &hash))
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .unwrap_or(false);
        if !verified {
            return Err(Status::invalid_argument(
                "etcdserver: authentication failed, invalid user ID or password",
            ));
        }
        let (token, expires) = self
            .tokens
            .issue(&request.get_ref().name, credentials(&request).time)
            .map_err(|e| Status::internal(e.to_string()))?;
        let command = Command::IssueToken {
            name: request.get_ref().name.clone(),
            password: stored,
            token,
            expires,
        };
        self.auth_call(request, command, "/etcdserverpb.Auth/Authenticate")
            .await
    }

    async fn user_add(
        &self,
        mut request: Request<AuthUserAddRequest>,
    ) -> Result<Response<AuthUserAddResponse>, Status> {
        // The member that the client called has hashed the password of a forwarded request.
        let forwarded = is_forwarded(&request);
        let body = request.get_mut();
        if body.options.as_ref().is_some_and(|o| o.no_password) {
            body.hashed_password.clear();
        } else if !forwarded {
            body.hashed_password = hash_password(std::mem::take(&mut body.password)).await?;
        }
        body.password.clear();
        let command = Command::UserAdd(body.clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserAdd")
            .await
    }

    async fn user_change_password(
        &self,
        mut request: Request<AuthUserChangePasswordRequest>,
    ) -> Result<Response<AuthUserChangePasswordResponse>, Status> {
        let body = request.get_mut();
        // Like etcd, an empty password leaves no hash, and no password opens that user.
        if !body.password.is_empty() {
            body.hashed_password = hash_password(std::mem::take(&mut body.password)).await?;
        }
        body.password.clear();
        let command = Command::UserChangePassword(body.clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserChangePassword")
            .await
    }
    async fn auth_enable(
        &self,
        request: Request<AuthEnableRequest>,
    ) -> Result<Response<AuthEnableResponse>, Status> {
        let command = Command::Enable(*request.get_ref());
        self.auth_call(request, command, "/etcdserverpb.Auth/AuthEnable")
            .await
    }
    async fn auth_disable(
        &self,
        request: Request<AuthDisableRequest>,
    ) -> Result<Response<AuthDisableResponse>, Status> {
        let command = Command::Disable(*request.get_ref());
        self.auth_call(request, command, "/etcdserverpb.Auth/AuthDisable")
            .await
    }
    async fn auth_status(
        &self,
        request: Request<AuthStatusRequest>,
    ) -> Result<Response<AuthStatusResponse>, Status> {
        let command = Command::Status(*request.get_ref());
        self.auth_call(request, command, "/etcdserverpb.Auth/AuthStatus")
            .await
    }
    async fn user_get(
        &self,
        request: Request<AuthUserGetRequest>,
    ) -> Result<Response<AuthUserGetResponse>, Status> {
        let command = Command::UserGet(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserGet")
            .await
    }
    async fn user_list(
        &self,
        request: Request<AuthUserListRequest>,
    ) -> Result<Response<AuthUserListResponse>, Status> {
        let command = Command::UserList(*request.get_ref());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserList")
            .await
    }
    async fn user_delete(
        &self,
        request: Request<AuthUserDeleteRequest>,
    ) -> Result<Response<AuthUserDeleteResponse>, Status> {
        let command = Command::UserDelete(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserDelete")
            .await
    }
    async fn user_grant_role(
        &self,
        request: Request<AuthUserGrantRoleRequest>,
    ) -> Result<Response<AuthUserGrantRoleResponse>, Status> {
        let command = Command::UserGrantRole(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserGrantRole")
            .await
    }
    async fn user_revoke_role(
        &self,
        request: Request<AuthUserRevokeRoleRequest>,
    ) -> Result<Response<AuthUserRevokeRoleResponse>, Status> {
        let command = Command::UserRevokeRole(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/UserRevokeRole")
            .await
    }
    async fn role_add(
        &self,
        request: Request<AuthRoleAddRequest>,
    ) -> Result<Response<AuthRoleAddResponse>, Status> {
        let command = Command::RoleAdd(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/RoleAdd")
            .await
    }
    async fn role_get(
        &self,
        request: Request<AuthRoleGetRequest>,
    ) -> Result<Response<AuthRoleGetResponse>, Status> {
        let command = Command::RoleGet(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/RoleGet")
            .await
    }
    async fn role_list(
        &self,
        request: Request<AuthRoleListRequest>,
    ) -> Result<Response<AuthRoleListResponse>, Status> {
        let command = Command::RoleList(*request.get_ref());
        self.auth_call(request, command, "/etcdserverpb.Auth/RoleList")
            .await
    }
    async fn role_delete(
        &self,
        request: Request<AuthRoleDeleteRequest>,
    ) -> Result<Response<AuthRoleDeleteResponse>, Status> {
        let command = Command::RoleDelete(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/RoleDelete")
            .await
    }
    async fn role_grant_permission(
        &self,
        request: Request<AuthRoleGrantPermissionRequest>,
    ) -> Result<Response<AuthRoleGrantPermissionResponse>, Status> {
        let command = Command::RoleGrantPermission(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/RoleGrantPermission")
            .await
    }
    async fn role_revoke_permission(
        &self,
        request: Request<AuthRoleRevokePermissionRequest>,
    ) -> Result<Response<AuthRoleRevokePermissionResponse>, Status> {
        let command = Command::RoleRevokePermission(request.get_ref().clone());
        self.auth_call(request, command, "/etcdserverpb.Auth/RoleRevokePermission")
            .await
    }
}

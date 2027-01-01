use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tonic::Code;

use crate::error::KvError;
use crate::proto::authpb::Permission;
use crate::proto::etcdserverpb::*;

pub const KEY: &[u8] = b"etcd/auth";
type Result<T> = std::result::Result<T, KvError>;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default)]
pub struct Credentials {
    pub user: Option<String>,
    pub token: String,
    pub time: u64,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct User {
    pub password: String,
    pub no_password: bool,
    pub roles: BTreeSet<String>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Token {
    user: String,
    revision: u64,
    expires: u64,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Store {
    pub enabled: bool,
    pub revision: u64,
    pub users: BTreeMap<String, User>,
    roles: BTreeMap<String, Vec<Permission>>,
    tokens: BTreeMap<String, Token>,
}

impl Default for Store {
    fn default() -> Self {
        Self {
            enabled: false,
            revision: 1,
            users: BTreeMap::new(),
            roles: BTreeMap::new(),
            tokens: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Command {
    Enable(AuthEnableRequest),
    Disable(AuthDisableRequest),
    Status(AuthStatusRequest),
    UserAdd(AuthUserAddRequest),
    UserGet(AuthUserGetRequest),
    UserList(AuthUserListRequest),
    UserDelete(AuthUserDeleteRequest),
    UserChangePassword(AuthUserChangePasswordRequest),
    UserGrantRole(AuthUserGrantRoleRequest),
    UserRevokeRole(AuthUserRevokeRoleRequest),
    RoleAdd(AuthRoleAddRequest),
    RoleGet(AuthRoleGetRequest),
    RoleList(AuthRoleListRequest),
    RoleDelete(AuthRoleDeleteRequest),
    RoleGrantPermission(AuthRoleGrantPermissionRequest),
    RoleRevokePermission(AuthRoleRevokePermissionRequest),
    IssueToken {
        name: String,
        password: String,
        token: String,
        expires: u64,
    },
    /// Move the end of the simple token in the credentials, because the client used it. See
    /// `TokenIssuer::renewal`.
    RenewToken {
        expires: u64,
    },
}

pub fn denied() -> KvError {
    KvError::new(Code::PermissionDenied, "permission denied")
}

fn invalid(message: &str) -> KvError {
    KvError::new(Code::InvalidArgument, message)
}

/// A JWT has two dots. A simple token is a UUID.
fn is_jwt(token: &str) -> bool {
    token.contains('.')
}

/// Return true when the grant `p` covers `key`. An empty range end grants one key, and `[0]`
/// grants every key from `p.key`.
fn covers(p: &Permission, key: &[u8]) -> bool {
    if p.range_end.is_empty() {
        key == p.key
    } else {
        key >= p.key.as_slice() && (p.range_end == [0] || key < p.range_end.as_slice())
    }
}

impl Store {
    pub(crate) fn reset_tokens(&mut self) {
        self.tokens.clear();
        self.revision += 1;
    }

    /// The user of a request, and the Auth revision at which the request proved it. A token
    /// decides, also when the client has a certificate. An empty `Credentials` has no user.
    fn caller<'a>(&'a self, auth: &'a Credentials) -> Result<(&'a str, u64)> {
        if auth.token.is_empty() {
            return match &auth.user {
                Some(user) => Ok((user, self.revision)),
                None => Err(invalid("user name is empty")),
            };
        }
        let token = self
            .tokens
            .get(&auth.token)
            .filter(|t| t.expires > auth.time)
            .ok_or_else(|| KvError::new(Code::Unauthenticated, "invalid auth token"))?;
        // A JWT carries the revision of its login. Any other token stands for the user as of now.
        let revision = match is_jwt(&auth.token) {
            true => token.revision,
            false => self.revision,
        };
        Ok((&token.user, revision))
    }

    /// The time at which the simple token of `auth` ends. `None` without a good simple token.
    fn simple_token_end(&self, auth: &Credentials) -> Option<u64> {
        let token = self.tokens.get(&auth.token)?;
        (!is_jwt(&auth.token) && token.expires > auth.time).then_some(token.expires)
    }

    fn simple_token_mut(&mut self, token: &str) -> Option<&mut Token> {
        match is_jwt(token) {
            true => None,
            false => self.tokens.get_mut(token),
        }
    }

    /// The user of a KV request.
    pub fn identity<'a>(&'a self, auth: &'a Credentials) -> Result<&'a str> {
        let (user, revision) = self.caller(auth)?;
        if revision < self.revision {
            return Err(invalid("revision of auth store is old"));
        }
        match self.users.contains_key(user) {
            true => Ok(user),
            false => Err(denied()),
        }
    }

    fn is_root(&self, name: &str) -> bool {
        self.users
            .get(name)
            .is_some_and(|u| u.roles.contains("root"))
    }

    pub fn admin(&self, auth: &Credentials) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        // Like etcd, an old JWT is good for an administrator.
        let (user, _) = self.caller(auth)?;
        self.user(user)?;
        match self.is_root(user) {
            true => Ok(()),
            false => Err(denied()),
        }
    }

    /// The password hash that Authenticate compares with the password of the request.
    pub fn password(&self, name: &str) -> Result<&str> {
        if !self.enabled {
            return Err(KvError::new(
                Code::FailedPrecondition,
                "authentication is not enabled",
            ));
        }
        match self.users.get(name) {
            Some(user) if !user.no_password => Ok(&user.password),
            // etcd has no gRPC error for this one, so its text goes out as it is.
            Some(_) => {
                let mut error = KvError::new(Code::Unknown, "");
                error.message =
                    "auth: authentication failed, password was given for no password user".into();
                Err(error)
            }
            None => Err(invalid(
                "authentication failed, invalid user ID or password",
            )),
        }
    }

    /// Refuse a bad token, and with `required` also a request without a user.
    pub(crate) fn known(&self, auth: &Credentials, required: bool) -> Result<()> {
        if self.enabled && (required || !auth.token.is_empty()) {
            self.caller(auth)?;
        }
        Ok(())
    }

    pub fn range(&self, auth: &Credentials, key: &[u8], end: &[u8], write: bool) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let name = self.identity(auth)?;
        if self.is_root(name) {
            return Ok(());
        }
        let user = &self.users[name];
        let mut ranges: Vec<_> = user
            .roles
            .iter()
            .filter_map(|r| self.roles.get(r))
            .flatten()
            .filter(|p| p.perm_type == 2 || p.perm_type == i32::from(write))
            .collect();
        ranges.sort_by(|a, b| a.key.cmp(&b.key));
        // As in etcd, a range that ends before it starts needs a grant for its key.
        if end.is_empty() || end != [0] && end <= key {
            if ranges.iter().any(|p| covers(p, key)) {
                return Ok(());
            }
        } else {
            // A point covers [key, key + NUL). Merge adjacent grants before checking the request.
            let mut covered = key.to_vec();
            for p in ranges {
                if p.key > covered {
                    continue;
                }
                if p.range_end == [0] {
                    return Ok(());
                }
                let grant_end = if p.range_end.is_empty() {
                    [p.key.as_slice(), &[0]].concat()
                } else {
                    p.range_end.clone()
                };
                if grant_end > covered {
                    covered = grant_end;
                }
                if end != [0] && covered.as_slice() >= end {
                    return Ok(());
                }
            }
        }
        Err(denied())
    }

    pub fn kv(&self, auth: &Credentials, request: &RequestOp) -> Result<()> {
        use request_op::Request as Op;
        match &request.request {
            Some(Op::RequestRange(r)) => self.range(auth, &r.key, &r.range_end, false),
            Some(Op::RequestPut(r)) => {
                self.range(auth, &r.key, &[], true)?;
                if r.prev_kv {
                    self.range(auth, &r.key, &[], false)?;
                }
                Ok(())
            }
            Some(Op::RequestDeleteRange(r)) => {
                self.range(auth, &r.key, &r.range_end, true)?;
                if r.prev_kv {
                    self.range(auth, &r.key, &r.range_end, false)?;
                }
                Ok(())
            }
            Some(Op::RequestTxn(r)) => {
                for c in &r.compare {
                    self.range(auth, &c.key, &c.range_end, false)?;
                }
                for op in r.success.iter().chain(&r.failure) {
                    self.kv(auth, op)?;
                }
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// Every Auth command needs an administrator, but a user may read itself and its roles.
    fn permitted(&self, auth: &Credentials, command: &Command) -> Result<()> {
        self.admin(auth).or_else(|error| {
            let (user, _) = self.caller(auth)?;
            let own = match command {
                Command::UserGet(r) => r.name == user,
                Command::RoleGet(r) => {
                    let user = self.users.get(user);
                    user.is_some_and(|u| u.roles.contains(&r.role))
                }
                _ => false,
            };
            own.then_some(()).ok_or(error)
        })
    }

    /// End the logins of `name`. A JWT stays valid until it expires, as in etcd.
    fn log_out(&mut self, name: &str) {
        self.tokens
            .retain(|token, t| t.user != name || is_jwt(token));
    }

    pub fn execute(
        &mut self,
        auth: &Credentials,
        command: &Command,
        revision: i64,
    ) -> Result<Value> {
        if !matches!(
            command,
            Command::IssueToken { .. } | Command::RenewToken { .. }
        ) {
            self.permitted(auth, command)?;
        }
        let mut changed = true;
        let header = ResponseHeader {
            revision,
            ..Default::default()
        };
        let mut response = json!({ "header": header });
        match command {
            Command::Enable(_) => {
                if !self.users.contains_key("root") {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "root user does not exist",
                    ));
                }
                if !self.is_root("root") {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "root user does not have root role",
                    ));
                }
                changed = false;
                self.enabled = true;
            }
            Command::Disable(_) => {
                changed = self.enabled;
                self.enabled = false;
                self.tokens.retain(|token, _| is_jwt(token));
            }
            Command::Status(_) => {
                changed = false;
                response["enabled"] = json!(self.enabled);
                response["auth_revision"] = json!(self.revision);
            }
            Command::UserAdd(r) => {
                if r.name.is_empty() {
                    return Err(invalid("user name is empty"));
                }
                if self.users.contains_key(&r.name) {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "user name already exists",
                    ));
                }
                self.users.insert(
                    r.name.clone(),
                    User {
                        password: r.hashed_password.clone(),
                        no_password: r.options.as_ref().is_some_and(|o| o.no_password),
                        roles: BTreeSet::new(),
                    },
                );
            }
            Command::UserGet(r) => {
                changed = false;
                response["roles"] = json!(self.user(&r.name)?.roles);
            }
            Command::UserList(_) => {
                changed = false;
                response["users"] = json!(self.users.keys().collect::<Vec<_>>());
            }
            Command::UserDelete(r) => {
                self.protect_root(&r.name)?;
                self.user(&r.name)?;
                self.users.remove(&r.name);
                self.log_out(&r.name);
            }
            Command::UserChangePassword(r) => {
                self.user(&r.name)?;
                let user = self.users.get_mut(&r.name).unwrap();
                // A user without a password stays one.
                if !user.no_password {
                    user.password = r.hashed_password.clone();
                }
                self.log_out(&r.name);
            }
            Command::UserGrantRole(r) => {
                self.user(&r.user)?;
                if r.role != "root" {
                    self.role(&r.role)?;
                }
                let user = self.users.get_mut(&r.user).unwrap();
                changed = user.roles.insert(r.role.clone());
            }
            Command::UserRevokeRole(r) => {
                if r.name == "root" && r.role == "root" {
                    self.protect_root("root")?;
                }
                self.user(&r.name)?;
                if !self.users.get_mut(&r.name).unwrap().roles.remove(&r.role) {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "role is not granted to the user",
                    ));
                }
            }
            Command::RoleAdd(r) => {
                if r.name.is_empty() {
                    return Err(invalid("role name is empty"));
                }
                if self.roles.contains_key(&r.name) {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "role name already exists",
                    ));
                }
                self.roles.insert(r.name.clone(), vec![]);
            }
            Command::RoleGet(r) => {
                changed = false;
                let permissions = self.role(&r.role)?;
                response["perm"] = if r.role == "root" {
                    json!([Permission {
                        perm_type: 2,
                        key: vec![],
                        range_end: vec![0]
                    }])
                } else {
                    json!(permissions)
                };
            }
            Command::RoleList(_) => {
                changed = false;
                response["roles"] = json!(self.roles.keys().collect::<Vec<_>>());
            }
            Command::RoleDelete(r) => {
                self.protect_root(&r.role)?;
                self.role(&r.role)?;
                self.roles.remove(&r.role);
                for u in self.users.values_mut() {
                    u.roles.remove(&r.role);
                }
            }
            Command::RoleGrantPermission(r) => {
                let p = r
                    .perm
                    .as_ref()
                    .ok_or_else(|| invalid("permission not given"))?;
                let end = p.range_end.as_slice();
                if p.key.is_empty() || !end.is_empty() && end != [0] && p.key.as_slice() >= end {
                    return Err(invalid("invalid auth management"));
                }
                self.role(&r.name)?;
                let permissions = self.roles.get_mut(&r.name).unwrap();
                // A grant on a range that the role has changes its type. etcd looks only at the
                // first range with the key, and after a miss the role has both types.
                match permissions
                    .iter_mut()
                    .find(|old| old.key == p.key && old.range_end == p.range_end)
                {
                    Some(old) => old.perm_type = p.perm_type,
                    None => {
                        permissions.push(p.clone());
                        permissions.sort_by(|a, b| a.key.cmp(&b.key));
                    }
                }
            }
            Command::RoleRevokePermission(r) => {
                self.role(&r.role)?;
                let permissions = self.roles.get_mut(&r.role).unwrap();
                let before = permissions.len();
                permissions.retain(|p| p.key != r.key || p.range_end != r.range_end);
                if before == permissions.len() {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "permission is not granted to the role",
                    ));
                }
            }
            Command::IssueToken {
                name,
                password,
                token,
                expires,
            } => {
                changed = false;
                if !self.enabled {
                    return Err(KvError::new(
                        Code::FailedPrecondition,
                        "authentication is not enabled",
                    ));
                }
                let user = self
                    .users
                    .get(name)
                    .filter(|u| !u.no_password && u.password == *password)
                    .ok_or_else(|| {
                        KvError::new(
                            Code::InvalidArgument,
                            "authentication failed, invalid user ID or password",
                        )
                    })?;
                let _ = user;
                self.tokens.retain(|_, t| t.expires > auth.time);
                if self.tokens.len() >= 10_000 {
                    return Err(KvError::new(
                        Code::ResourceExhausted,
                        "too many auth tokens",
                    ));
                }
                self.tokens.insert(
                    token.clone(),
                    Token {
                        user: name.clone(),
                        revision: self.revision,
                        expires: *expires,
                    },
                );
                response["token"] = json!(token);
            }
            Command::RenewToken { expires } => {
                changed = false;
                // Only a token that is still good. A logout or the end of the token wins.
                self.caller(auth)?;
                if let Some(token) = self.simple_token_mut(&auth.token) {
                    token.expires = token.expires.max(*expires);
                }
            }
        }
        if changed {
            self.revision += 1;
        }
        Ok(response)
    }

    fn protect_root(&self, name: &str) -> Result<()> {
        if self.enabled && name == "root" {
            Err(invalid("invalid auth management"))
        } else {
            Ok(())
        }
    }

    fn user(&self, name: &str) -> Result<&User> {
        self.users
            .get(name)
            .ok_or_else(|| KvError::new(Code::FailedPrecondition, "user name not found"))
    }

    fn role(&self, name: &str) -> Result<&Vec<Permission>> {
        self.roles
            .get(name)
            .ok_or_else(|| KvError::new(Code::FailedPrecondition, "role name not found"))
    }
}

/// The seconds that a simple token stays good after its last use, as in etcd.
pub const DEFAULT_SIMPLE_TOKEN_TTL: u64 = 300;

#[derive(Clone, Default)]
pub struct TokenIssuer {
    key: Option<std::sync::Arc<jsonwebtoken::EncodingKey>>,
    ttl: u64,
}

impl TokenIssuer {
    pub fn parse(config: &str) -> anyhow::Result<Self> {
        if config.is_empty() || config == "simple" {
            return Ok(Self {
                key: None,
                ttl: DEFAULT_SIMPLE_TOKEN_TTL,
            });
        }
        let mut parts = config.split(',');
        anyhow::ensure!(parts.next() == Some("jwt"), "invalid auth token type");
        let mut options = BTreeMap::new();
        for part in parts {
            let (key, value) = part
                .split_once('=')
                .ok_or_else(|| anyhow::anyhow!("invalid JWT option"))?;
            anyhow::ensure!(options.insert(key, value).is_none(), "duplicate JWT option");
        }
        anyhow::ensure!(
            options.get("sign-method") == Some(&"RS256"),
            "JWT requires RS256"
        );
        let path = options
            .get("priv-key")
            .ok_or_else(|| anyhow::anyhow!("JWT requires a private key"))?;
        let key = jsonwebtoken::EncodingKey::from_rsa_pem(&std::fs::read(path)?)?;
        let public = options
            .get("pub-key")
            .ok_or_else(|| anyhow::anyhow!("JWT requires a public key"))?;
        let public = jsonwebtoken::DecodingKey::from_rsa_pem(&std::fs::read(public)?)?;
        let ttl = options.get("ttl").copied().unwrap_or("300s");
        let ttl: u64 = ttl
            .strip_suffix('s')
            .ok_or_else(|| anyhow::anyhow!("JWT TTL must use seconds"))?
            .parse()?;
        anyhow::ensure!(ttl > 0, "JWT TTL must be positive");
        let issuer = Self {
            key: Some(std::sync::Arc::new(key)),
            ttl,
        };
        let (token, _) = issuer.issue("key-check", 4_000_000_000)?;
        jsonwebtoken::decode::<serde_json::Value>(
            &token,
            &public,
            &jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256),
        )?;
        Ok(issuer)
    }

    /// Set the lifetime of a simple token. Like etcd, zero selects the default. The options of a
    /// JWT hold its own lifetime.
    pub fn with_simple_ttl(mut self, ttl: u64) -> Self {
        if self.key.is_none() {
            self.ttl = match ttl {
                0 => DEFAULT_SIMPLE_TOKEN_TTL,
                ttl => ttl,
            };
        }
        self
    }

    /// The end of a simple token that a client uses at `now`.
    ///
    /// etcd moves the end at each use, in the memory of one member. Here the end is replicated, so
    /// a token gets a fifth of its lifetime more, and only the use after that fifth moves the end
    /// again. A token is good for at least its lifetime after its last use, and for a fifth more at
    /// most.
    fn simple_end(&self, now: u64) -> u64 {
        now.saturating_add(self.ttl)
            .saturating_add((self.ttl / 5).max(1))
    }

    /// The command that keeps the token of `auth` good after a use at `auth.time`. `None` when the
    /// token needs no change.
    pub(crate) fn renewal(&self, store: &Store, auth: &Credentials) -> Option<Command> {
        if self.key.is_some() || !store.enabled {
            return None;
        }
        // The times are whole seconds, so a token with exactly its lifetime left is due.
        let due = store.simple_token_end(auth)? <= auth.time.saturating_add(self.ttl);
        due.then(|| Command::RenewToken {
            expires: self.simple_end(auth.time),
        })
    }

    pub fn issue(&self, name: &str, now: u64) -> anyhow::Result<(String, u64)> {
        let expires = match self.key {
            Some(_) => now + self.ttl,
            None => self.simple_end(now),
        };
        let token = if let Some(key) = &self.key {
            jsonwebtoken::encode(
                &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
                &json!({"username": name, "exp": expires, "iat": now,
                    "jti": uuid::Uuid::new_v4().to_string()}),
                key,
            )?
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        Ok((token, expires))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn point_and_adjacent_grants_cover_only_the_authorized_range() {
        let mut store = Store {
            enabled: true,
            ..Store::default()
        };
        store.users.insert(
            "writer".into(),
            User {
                roles: BTreeSet::from(["points".into()]),
                ..User::default()
            },
        );
        store.roles.insert(
            "points".into(),
            vec![Permission {
                perm_type: 2,
                key: b"point".to_vec(),
                range_end: vec![],
            }],
        );
        let credentials = Credentials {
            user: Some("writer".into()),
            ..Credentials::default()
        };
        assert!(store
            .range(&credentials, b"point", b"point\0", false)
            .is_ok());
        assert!(store
            .range(&credentials, b"point", b"point\x01", false)
            .is_err());
        store.roles.get_mut("points").unwrap().push(Permission {
            perm_type: 2,
            key: b"point\0".to_vec(),
            range_end: b"q".to_vec(),
        });
        assert!(store.range(&credentials, b"point", b"q", true).is_ok());
        assert!(store.range(&credentials, b"point", b"r", true).is_err());
        assert!(store.range(&credentials, b"point", &[0], true).is_err());
    }

    #[test]
    fn a_use_keeps_a_simple_token_and_nothing_else() {
        let mut store = Store {
            enabled: true,
            ..Store::default()
        };
        store.users.insert("u".into(), User::default());
        let issuer = TokenIssuer::parse("simple").unwrap().with_simple_ttl(100);
        let at = |token: &str, time| Credentials {
            user: None,
            token: token.into(),
            time,
        };
        let (token, expires) = issuer.issue("u", 1000).unwrap();
        assert_eq!(expires, 1120);
        for token in [token.as_str(), "a.jwt"] {
            let token = (
                token.to_owned(),
                Token {
                    user: "u".into(),
                    revision: 1,
                    expires,
                },
            );
            store.tokens.extend([token]);
        }

        // A use before a fifth of the lifetime changes nothing.
        assert!(issuer.renewal(&store, &at(&token, 1019)).is_none());
        let command = issuer.renewal(&store, &at(&token, 1020)).unwrap();
        let revision = store.revision;
        store.execute(&at(&token, 1020), &command, 1).unwrap();
        assert_eq!(store.tokens[&token].expires, 1140);
        assert_eq!(store.revision, revision);
        // A renewal that arrives late does not shorten the token.
        let late = Command::RenewToken { expires: 1130 };
        store.execute(&at(&token, 1021), &late, 1).unwrap();
        assert_eq!(store.tokens[&token].expires, 1140);

        // A JWT, an unknown token and a token that ended get nothing.
        for (token, time) in [("a.jwt", 1100), ("other", 1020), (token.as_str(), 1140)] {
            assert!(issuer.renewal(&store, &at(token, time)).is_none());
        }
        let long = Command::RenewToken { expires: 9999 };
        assert!(store.execute(&at("other", 1020), &long, 1).is_err());
        assert!(store.execute(&at(&token, 1140), &long, 1).is_err());
        store.execute(&at("a.jwt", 1100), &long, 1).unwrap();
        assert_eq!(store.tokens["a.jwt"].expires, 1120);
        // A logout before the renewal wins.
        store.log_out("u");
        assert!(store.execute(&at(&token, 1100), &long, 1).is_err());
        assert!(!store.tokens.contains_key(&token));
    }

    #[test]
    fn a_short_lifetime_still_covers_each_use() {
        let issuer = |ttl| TokenIssuer::parse("simple").unwrap().with_simple_ttl(ttl);
        assert_eq!(issuer(0).issue("u", 0).unwrap().1, 360);
        // The times are whole seconds, so one second more than the lifetime must be left.
        for ttl in 1..=12 {
            assert!(issuer(ttl).issue("u", 0).unwrap().1 > ttl);
        }
    }
}

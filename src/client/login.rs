//! What a Location presents when it connects, and what a [`crate::Session`]
//! expects: the login, and the virtual host it opens. Apart from the
//! connection that presents it (`crate::client`).

use transport::Login;

/// What a Location presents when it connects, and what a [`crate::Session`]
/// expects: the login, and the virtual host it opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credentials {
    pub login: Login,
    pub virtual_host: String,
}

impl Credentials {
    /// `user` and `password` on the default virtual host `/`.
    #[must_use]
    pub fn new(user: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            login: Login::new(user, password),
            virtual_host: "/".to_string(),
        }
    }

    /// The same login on `virtual_host`.
    #[must_use]
    pub fn on(mut self, virtual_host: impl Into<String>) -> Self {
        self.virtual_host = virtual_host.into();
        self
    }
}

impl Default for Credentials {
    /// What a fresh broker accepts from the local machine.
    fn default() -> Self {
        Self::new("guest", "guest")
    }
}

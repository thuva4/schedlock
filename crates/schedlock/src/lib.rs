//! Durable asynchronous job scheduling. Enable the `postgres` or `mariadb` feature
//! for a SQL store. With no features the runtime uses only core dependencies.
pub use schedlock_core::*;

#[cfg(feature = "postgres")]
pub use schedlock_postgres::{self as postgres, PostgresStore};

#[cfg(feature = "mariadb")]
pub use schedlock_mariadb::{self as mariadb, MariaDbStore};

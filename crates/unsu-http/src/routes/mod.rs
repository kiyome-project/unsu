//! The routes, one file for each group.

mod status;

use axum::Router;

use crate::Api;

pub(crate) fn router() -> Router<Api> {
    Router::new().merge(status::router())
}

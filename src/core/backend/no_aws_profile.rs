//! Stands in for `aws_profile` in a build without the `aws-profile` feature:
//! there is no named profile, so [`AwsProfile`] has no values.

use crate::error::Result;
use object_store::aws::AwsCredentialProvider;
use std::convert::Infallible;

/// Never made: `with_s3_profile` is not compiled in.
pub struct AwsProfile(Infallible);

pub struct Settings {
    pub region: Option<String>,
    pub s3_endpoint: Option<String>,
}

impl AwsProfile {
    pub const fn settings(&self) -> Result<&Settings> {
        match self.0 {}
    }

    pub const fn credentials(&self) -> AwsCredentialProvider {
        match self.0 {}
    }
}

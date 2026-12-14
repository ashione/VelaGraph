use object_store::aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut};

pub fn disposable() -> (String, AmazonS3) {
    let endpoint = std::env::var("VELAGRAPH_TEST_S3_ENDPOINT").expect("explicit test endpoint");
    let port: u16 = endpoint
        .strip_prefix("http://127.0.0.1:")
        .expect("loopback HTTP only")
        .parse()
        .expect("numeric port only");
    assert_ne!(port, 0);
    let bucket = std::env::var("VELAGRAPH_TEST_S3_BUCKET").expect("explicit test bucket");
    assert_eq!(bucket, "velagraph-ci");
    let inner = AmazonS3Builder::new()
        .with_access_key_id("velagraph-ci-only")
        .with_secret_access_key("velagraph-ci-only-secret")
        .with_region("us-east-1")
        .with_endpoint(endpoint.clone())
        .with_bucket_name(bucket)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .build()
        .unwrap();
    (endpoint, inner)
}

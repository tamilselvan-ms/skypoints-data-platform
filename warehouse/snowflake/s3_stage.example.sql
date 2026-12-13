-- Substitute the approved IAM role and bucket. Follow the trust setup in docs/deployment.md.
create storage integration if not exists skypoints_s3
    type = external_stage
    storage_provider = 'S3'
    enabled = true
    storage_aws_role_arn = 'arn:aws:iam::<account-id>:role/<approved-role>'
    storage_allowed_locations = ('s3://<approved-bucket>/landing/');

desc integration skypoints_s3;

create stage if not exists raw.s3_landing
    url = 's3://<approved-bucket>/landing/'
    storage_integration = skypoints_s3
    file_format = raw.text_records;

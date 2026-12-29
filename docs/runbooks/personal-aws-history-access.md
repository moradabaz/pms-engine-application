# Personal AWS account: history writer access

The approved bucket is `pms-demo-history-20261228105830889900000001`, in account `940596268510` and region `eu-west-1`. The verified local AWS CLI identity is `arn:aws:iam::940596268510:user/moradabaz` (profile `personal`). This runbook is for the local demo. EC2 should use a separate EC2 instance role and instance profile rather than long-lived user credentials.

1. Sign in to the AWS console in the personal account as an administrator able to create and configure IAM roles. Confirm the account number before proceeding.
2. In IAM → Roles, create a role named `pms-demo-history-writer`. Choose **Custom trust policy** and paste the following policy. This permits the specified local IAM user to assume this role; it does not grant that user permission to administer IAM.

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {"AWS": "arn:aws:iam::940596268510:user/moradabaz"},
    "Action": "sts:AssumeRole"
  }]
}
```

3. On the role's **Permissions** tab, add an inline policy using the JSON editor. This grants access only to the warehouse prefix in the approved bucket, with bucket-level listing and location lookup. `DeleteObject` is required by Iceberg maintenance; in the versioned bucket it can create delete markers.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::pms-demo-history-20261228105830889900000001"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::pms-demo-history-20261228105830889900000001/warehouse/*"
    }
  ]
}
```

4. Provide only the role ARN, expected to be `arn:aws:iam::940596268510:role/pms-demo-history-writer`. Do not send access keys or session tokens. The local user may also need an identity policy allowing `sts:AssumeRole` on that ARN; permission boundaries, SCPs and explicit denies can still prevent access. Test effective access rather than assuming it.
5. The operator validates identity and role access and starts the consumer using temporary credentials only after the full data path is ready. Temporary credentials in Docker environment variables are visible to Docker administrators, and the current launcher issues a one-hour session which requires a restart before expiry. The consumer has written and read price decisions against real S3.

References: [AWS: create a role for an IAM user](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_create_for-user.html), [AWS: grant permission to switch roles](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_use_permissions-to-switch.html).

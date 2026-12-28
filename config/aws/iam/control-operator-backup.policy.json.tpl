{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "BackupSnapshotLifecycle",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:GetObject",
        "s3:DeleteObject"
      ],
      "Resource": "${BACKUP_BUCKET_ARN}/*"
    },
    {
      "Sid": "BackupSnapshotListing",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "${BACKUP_BUCKET_ARN}"
    },
    {
      "Sid": "BackupKMSEncryption",
      "Effect": "Allow",
      "Action": [
        "kms:GenerateDataKey",
        "kms:Decrypt"
      ],
      "Resource": "${BACKUP_KMS_KEY_ARN}"
    }
  ]
}

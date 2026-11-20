{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ControlOperatorAssumeRole",
      "Effect": "Allow",
      "Principal": {"AWS": "${CONTROL_ROLE_ARN}"},
      "Action": "sts:AssumeRole"
    },
    {
      "Sid": "ControlOperatorWebIdentityPin",
      "Effect": "Allow",
      "Principal": {"Federated": "${OIDC_PROVIDER_ARN}"},
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "${OIDC_ISSUER}:sub": "${CONTROL_SERVICE_ACCOUNT_SUBJECT}",
          "${OIDC_ISSUER}:aud": "sts.amazonaws.com"
        }
      }
    }
  ]
}

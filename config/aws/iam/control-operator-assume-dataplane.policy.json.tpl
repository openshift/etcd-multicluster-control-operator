{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AssumeDataplaneAdmin",
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "${DATAPLANE_ADMIN_ROLE_ARN}"
    }
  ]
}

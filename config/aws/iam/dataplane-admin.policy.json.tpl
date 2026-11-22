{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DescribeFleetClusters",
      "Effect": "Allow",
      "Action": "eks:DescribeCluster",
      "Resource": "${DATAPLANE_CLUSTER_ARNS}"
    },
    {
      "Sid": "DescribePlaneSubnets",
      "Effect": "Allow",
      "Action": "ec2:DescribeSubnets",
      "Resource": "*"
    }
  ]
}

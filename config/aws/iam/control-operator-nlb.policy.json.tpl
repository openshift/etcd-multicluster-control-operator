{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FleetEndpointLifecycle",
      "Effect": "Allow",
      "Action": [
        "elasticloadbalancing:CreateLoadBalancer",
        "elasticloadbalancing:ModifyLoadBalancerAttributes",
        "elasticloadbalancing:DeleteLoadBalancer",
        "elasticloadbalancing:CreateListener",
        "elasticloadbalancing:ModifyListener",
        "elasticloadbalancing:DeleteListener",
        "elasticloadbalancing:CreateTargetGroup",
        "elasticloadbalancing:ModifyTargetGroup",
        "elasticloadbalancing:ModifyTargetGroupAttributes",
        "elasticloadbalancing:DeleteTargetGroup"
      ],
      "Resource": [
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:loadbalancer/net/${NLB_NAME}-*/*",
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:listener/net/${NLB_NAME}-*/*",
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:targetgroup/${RESOURCE_PREFIX}-*",
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:targetgroup/*-tg/*"
      ]
    },
    {
      "Sid": "EndpointInspection",
      "Effect": "Allow",
      "Action": "elasticloadbalancing:Describe*",
      "Resource": "*"
    },
    {
      "Sid": "EndpointTags",
      "Effect": "Allow",
      "Action": [
        "elasticloadbalancing:AddTags",
        "elasticloadbalancing:RemoveTags"
      ],
      "Resource": [
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:loadbalancer/net/${NLB_NAME}-*/*",
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:listener/net/${NLB_NAME}-*/*",
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:targetgroup/${RESOURCE_PREFIX}-*",
        "arn:aws:elasticloadbalancing:${AWS_REGION}:${ACCOUNT_ID}:targetgroup/*-tg/*"
      ]
    }
  ]
}

# The service host: a catalog service the experiment measures (Q5's Polaris), on a host of its own as such a service
# is deployed. Absent unless service_host is set: the testbeds of Q1 to Q4 are unchanged. Reached through SSM; it
# takes the service's ports from the engine host alone, reaches the catalog's PostgreSQL, and reads and writes the
# data bucket, where the service keeps its metadata files.

resource "aws_iam_role" "service" {
  count              = var.service_host ? 1 : 0
  name               = "${local.name}-service"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
}

data "aws_iam_policy_document" "service" {
  statement {
    sid       = "ListTheDataBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${local.data_bucket}"]
  }

  statement {
    sid       = "ReadAndWriteData"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["arn:aws:s3:::${local.data_bucket}/*"]
  }

  # Its record goes to the results bucket with `aws s3 sync`, which lists the bucket first.
  statement {
    sid       = "ListResults"
    actions   = ["s3:ListBucket"]
    resources = ["arn:aws:s3:::${local.results_bucket}"]
  }

  # The session's script and image come from the results bucket, as the engine host's do.
  statement {
    sid       = "ReadResults"
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["arn:aws:s3:::${local.results_bucket}/*"]
  }

  statement {
    sid       = "ReadTheCatalogSecret"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_db_instance.catalog.master_user_secret[0].secret_arn]
  }

  # The credentials it makes at its start, kept as SecureStrings for the engine host; aws-run.sh deletes them.
  statement {
    sid       = "WriteTheServiceCredentials"
    actions   = ["ssm:PutParameter", "ssm:GetParameter"]
    resources = [local.service_parameters]
  }
}

locals {
  service_parameters = "arn:aws:ssm:${var.region}:${data.aws_caller_identity.current.account_id}:parameter/${local.name}/*"
}

resource "aws_iam_role_policy" "service" {
  count  = var.service_host ? 1 : 0
  name   = "service"
  role   = aws_iam_role.service[0].id
  policy = data.aws_iam_policy_document.service.json
}

resource "aws_iam_role_policy_attachment" "service_ssm" {
  count      = var.service_host ? 1 : 0
  role       = aws_iam_role.service[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "service" {
  count = var.service_host ? 1 : 0
  name  = "${local.name}-service"
  role  = aws_iam_role.service[0].name
}

resource "aws_security_group" "service" {
  count       = var.service_host ? 1 : 0
  name        = "${local.name}-service"
  description = "The service host: its ports from the engine host only, all egress"
  vpc_id      = aws_vpc.this.id
}

resource "aws_vpc_security_group_egress_rule" "service" {
  count             = var.service_host ? 1 : 0
  security_group_id = aws_security_group.service[0].id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_ingress_rule" "service_from_engine" {
  for_each = var.service_host ? toset([for p in var.service_ports : tostring(p)]) : toset([])

  security_group_id            = aws_security_group.service[0].id
  referenced_security_group_id = aws_security_group.engine.id
  ip_protocol                  = "tcp"
  from_port                    = tonumber(each.value)
  to_port                      = tonumber(each.value)
}

resource "aws_vpc_security_group_ingress_rule" "catalog_from_service" {
  count                        = var.service_host ? 1 : 0
  security_group_id            = aws_security_group.catalog.id
  referenced_security_group_id = aws_security_group.service[0].id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_instance" "service" {
  count                  = var.service_host ? 1 : 0
  ami                    = var.engine_ami
  instance_type          = var.service_instance_type
  subnet_id              = aws_subnet.engine.id
  vpc_security_group_ids = [aws_security_group.service[0].id]
  iam_instance_profile   = aws_iam_instance_profile.service[0].name

  # Powering off, as the lifetime limit does, terminates it: nothing is left running.
  instance_initiated_shutdown_behavior = "terminate"

  metadata_options {
    http_tokens = "required"
    # 2 hops: the service's containers read the instance's credentials through the metadata service.
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = 30
    encrypted   = true
  }

  user_data = templatefile("${path.module}/engine-init.sh", {
    max_lifetime_minutes = var.max_lifetime_minutes
  })

  tags = { Name = "${local.name}-service" }

  depends_on = [aws_db_instance.catalog]
}

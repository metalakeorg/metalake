# The engine host: where the harness image runs q1-scan, the probes and the runner. Reached through SSM only; it reads
# and writes the foundation's data and results buckets and reads the catalog's secret, nothing else.

data "aws_iam_policy_document" "assume_ec2" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "engine" {
  name               = "${local.name}-engine"
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
}

data "aws_iam_policy_document" "engine" {
  statement {
    sid       = "ListTheBuckets"
    actions   = ["s3:ListBucket"]
    resources = ["arn:aws:s3:::${local.data_bucket}", "arn:aws:s3:::${local.results_bucket}"]
  }

  statement {
    sid       = "ReadAndWriteData"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["arn:aws:s3:::${local.data_bucket}/*"]
  }

  # Results are added, never deleted.
  statement {
    sid       = "AddResults"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["arn:aws:s3:::${local.results_bucket}/*"]
  }

  statement {
    sid       = "ReadTheCatalogSecret"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_db_instance.catalog.master_user_secret[0].secret_arn]
  }

  # The service's credentials, which the service host makes at its start and leaves here for the clients.
  dynamic "statement" {
    for_each = var.service_host ? [1] : []
    content {
      sid       = "ReadTheServiceCredentials"
      actions   = ["ssm:GetParameter"]
      resources = [local.service_parameters]
    }
  }
}

resource "aws_iam_role_policy" "engine" {
  name   = "harness"
  role   = aws_iam_role.engine.id
  policy = data.aws_iam_policy_document.engine.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.engine.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "engine" {
  name = "${local.name}-engine"
  role = aws_iam_role.engine.name
}

resource "aws_instance" "engine" {
  ami                    = var.engine_ami
  instance_type          = var.engine_instance_type
  subnet_id              = aws_subnet.engine.id
  vpc_security_group_ids = [aws_security_group.engine.id]
  iam_instance_profile   = aws_iam_instance_profile.engine.name

  # Powering off, as the lifetime limit does, terminates it: nothing is left running.
  instance_initiated_shutdown_behavior = "terminate"

  metadata_options {
    http_tokens = "required"
    # 2 hops: the harness's containers read the instance's credentials through the metadata service.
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

  tags = { Name = "${local.name}-engine" }

  # The catalog first: the session reaches it as soon as the host is up.
  depends_on = [aws_db_instance.catalog]
}

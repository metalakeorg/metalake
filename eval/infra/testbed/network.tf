# One public subnet for the engine host, reaching the internet through an internet gateway and S3 through a gateway
# endpoint (no NAT: S3's traffic never pays per gigabyte). Two private subnets for RDS, which wants two zones in its
# subnet group even for an instance in one.

resource "aws_vpc" "this" {
  cidr_block           = "10.42.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.name }
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id
  tags   = { Name = local.name }
}

resource "aws_subnet" "engine" {
  vpc_id                  = aws_vpc.this.id
  cidr_block              = "10.42.0.0/24"
  availability_zone       = var.availability_zone
  map_public_ip_on_launch = true
  tags                    = { Name = "${local.name}-engine" }
}

resource "aws_subnet" "catalog" {
  for_each = {
    a = { zone = var.availability_zone, cidr = "10.42.10.0/24" }
    b = { zone = var.second_availability_zone, cidr = "10.42.11.0/24" }
  }

  vpc_id            = aws_vpc.this.id
  cidr_block        = each.value.cidr
  availability_zone = each.value.zone
  tags              = { Name = "${local.name}-catalog-${each.key}" }
}

resource "aws_route_table" "engine" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.this.id
  }
  tags = { Name = "${local.name}-engine" }
}

resource "aws_route_table_association" "engine" {
  subnet_id      = aws_subnet.engine.id
  route_table_id = aws_route_table.engine.id
}

resource "aws_route_table" "catalog" {
  vpc_id = aws_vpc.this.id
  tags   = { Name = "${local.name}-catalog" }
}

resource "aws_route_table_association" "catalog" {
  for_each = aws_subnet.catalog

  subnet_id      = each.value.id
  route_table_id = aws_route_table.catalog.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.engine.id]
  tags              = { Name = "${local.name}-s3" }
}

# The engine host takes no connection: it is reached through SSM, which it calls out to.
resource "aws_security_group" "engine" {
  name        = "${local.name}-engine"
  description = "The engine host: no ingress, all egress"
  vpc_id      = aws_vpc.this.id
}

resource "aws_vpc_security_group_egress_rule" "engine" {
  security_group_id = aws_security_group.engine.id
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
}

# The catalog takes PostgreSQL from the engine host alone.
resource "aws_security_group" "catalog" {
  name        = "${local.name}-catalog"
  description = "The catalog: PostgreSQL from the engine host only"
  vpc_id      = aws_vpc.this.id
}

resource "aws_vpc_security_group_ingress_rule" "catalog_from_engine" {
  security_group_id            = aws_security_group.catalog.id
  referenced_security_group_id = aws_security_group.engine.id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

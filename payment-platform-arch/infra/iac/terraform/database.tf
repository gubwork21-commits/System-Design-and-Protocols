# Sharded ACID SQL (PostgreSQL RDS). One cluster per ledger shard; sharded by
# account_id/merchant_id. PgBouncer sidecars provide connection pooling at each pod.
# (CockroachDB/YugabyteDB is a drop-in alternative providing native cross-node ACID —
# see docs/data_consistency.md §4.)

resource "aws_security_group" "db" {
  name        = "payments-db-${var.env}"
  description = "Ledger shard databases"
  vpc_id      = var.vpc_id
  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.worker_sg.id]
  }
  tags = local.common_tags
}

resource "aws_db_subnet_group" "payments" {
  name       = "payments-db-${var.env}"
  subnet_ids = var.private_subnet_ids
}

# One RDS cluster per ledger shard, sized per docs/capacity_model.md (~16 shards).
resource "aws_db_instance" "ledger_shard" {
  count                      = var.ledger_shard_count
  identifier                 = "payments-ledger-${var.env}-shard${count.index}"
  engine                     = "postgres"
  engine_version             = "16"
  instance_class             = var.ledger_instance_class
  allocated_storage          = var.ledger_storage_gb
  max_allocated_storage      = var.ledger_storage_max_gb
  multi_az                   = true
  deletion_protection        = true
  backup_retention_period    = 30
  copy_tags_to_snapshot      = true
  storage_encrypted          = true
  db_subnet_group_name       = aws_db_subnet_group.payments.name
  vpc_security_group_ids     = [aws_security_group.db.id]
  parameter_group_name       = aws_db_parameter_group.payments.name
  tags                       = merge(local.common_tags, { Tier = "ledger", Shard = tostring(count.index) })
}

resource "aws_db_parameter_group" "payments" {
  family = "postgres16"
  name   = "payments-pg-${var.env}"
  parameter {
    name  = "max_connections"
    value = "500"               # PgBouncer amortizes these far below app connections
  }
  parameter {
    name  = "synchronous_commit"
    value = "remote_apply"      # stronger durability for money movement
  }
}

# PgBouncer connection-pooler (transaction mode) — one per node via the worker charts.
# Pool sizing follows docs/capacity_model.md Q3 (≈50 conns/shard at p95).

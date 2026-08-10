# Redis Cluster — QoS priority queue (Sorted Sets), distributed locks (SET NX PX + INCR),
# and token-bucket rate limits. Replication + persistence + auto-failover for HA.

resource "aws_security_group" "redis" {
  name        = "payments-redis-${var.env}"
  description = "Redis queue/lock cluster"
  vpc_id      = var.vpc_id
  ingress {
    from_port       = 6379
    to_port         = 6379
    protocol        = "tcp"
    security_groups = [aws_security_group.worker_sg.id, aws_security_group.api_sg.id]
  }
  tags = local.common_tags
}

# 3 shards (masters) x 2 replicas each; automatic failover + multi-AZ.
resource "aws_elasticache_replication_group" "queue" {
  replication_group_id       = "payments-queue-${var.env}"
  description                = "QoS priority queue / locks / rate limits"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = var.redis_node_type
  num_node_groups            = 3                      # 3 masters (shards)
  replicas_per_node_group    = 2                      # 2 replicas per master
  automatic_failover_enabled = true
  multi_az_enabled           = true
  parameter_group_name       = aws_elasticache_parameter_group.redis.name
  subnet_group_name          = aws_elasticache_subnet_group.redis.name
  security_group_ids         = [aws_security_group.redis.id]
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  tags                       = local.common_tags
}

# Persistence (AOF) + eviction policy tuned for a priority queue.
resource "aws_elasticache_parameter_group" "redis" {
  family = "redis7"
  name   = "payments-redis-params-${var.env}"
  parameter {
    name  = "appendonly"
    value = "yes"
  }
  parameter {
    name  = "appendfsync"
    value = "everysec"          # durability vs throughput balance
  }
  parameter {
    name  = "maxmemory-policy"
    value = "allkeys-lru"       # evict least-recently-used on memory pressure; queue data is
                                # replay-safe via idempotency keys so eviction never corrupts
                                # money movement (see docs/capacity_model.md Q2)
  }
  parameter {
    name  = "timeout"
    value = "300"
  }
}

resource "aws_elasticache_subnet_group" "redis" {
  name       = "payments-redis-subnet-${var.env}"
  subnet_ids = var.private_subnet_ids
}

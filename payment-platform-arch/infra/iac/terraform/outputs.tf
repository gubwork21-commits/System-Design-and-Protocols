output "global_accelerator_dns" {
  value       = aws_globalaccelerator_accelerator.pay.dns_name
  description = "GSLB (Global Accelerator) DNS — clients connect here"
}

output "edge_nlb_arn" {
  value       = aws_lb.edge.arn
  description = "Edge NLB ARN (primary region)"
}

output "eks_cluster_name" {
  value       = aws_eks_cluster.pay.name
  description = "EKS cluster name for kubectl/helm"
}

output "eks_cluster_endpoint" {
  value       = aws_eks_cluster.pay.endpoint
  description = "EKS control-plane endpoint"
}

output "redis_queue_config_endpoint" {
  value       = aws_elasticache_replication_group.queue.configuration_endpoint_address
  description = "Redis cluster config endpoint for the priority queue / locks"
}

output "ledger_shard_endpoints" {
  value       = aws_db_instance.ledger_shard[*].endpoint
  description = "Ledger shard database endpoints (one per shard)"
}

output "redis_primary_endpoint" {
  value       = aws_elasticache_replication_group.queue.primary_endpoint_address
  description = "Redis primary endpoint (write path)"
}

output "redis_reader_endpoint" {
  value       = aws_elasticache_replication_group.queue.reader_endpoint_address
  description = "Redis reader endpoint (read path / re-score scan)"
}

output "worker_node_group_arns" {
  value = {
    p0 = aws_eks_node_group.worker_p0.arn
    p1 = aws_eks_node_group.worker_p1.arn
    p2 = aws_eks_node_group.worker_p2.arn
    p3 = aws_eks_node_group.worker_p3.arn
  }
  description = "ARNs of the per-priority-class worker node groups"
}

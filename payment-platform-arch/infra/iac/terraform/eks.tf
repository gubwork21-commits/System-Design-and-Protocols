# Kubernetes (EKS) for the stateless API services and QoS worker pools.
# Worker pools are class-scoped (P0..P3) so P0 capacity is never consumed by batch work.

# Security groups used by the data-tier rules (worker & api may reach redis/db).
resource "aws_security_group" "api_sg" {
  name        = "payments-api-${var.env}"
  description = "API tier"
  vpc_id      = var.vpc_id
  tags        = local.common_tags
}

resource "aws_security_group" "worker_sg" {
  name        = "payments-worker-${var.env}"
  description = "QoS worker tier"
  vpc_id      = var.vpc_id
  tags        = local.common_tags
}

resource "aws_iam_role" "payments_eks" {
  name = "payments-eks-${var.env}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = { Service = "eks.amazonaws.com" }
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "eks_cluster_policy" {
  role       = aws_iam_role.payments_eks.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_eks_cluster" "pay" {
  name     = local.cluster_name
  role_arn = aws_iam_role.payments_eks.arn
  version  = "1.29"
  vpc_config {
    subnet_ids              = var.private_subnet_ids
    endpoint_private_access = true
    endpoint_public_access  = false
  }
  tags = local.common_tags
}

resource "aws_iam_role" "payments_eks_node" {
  name = "payments-eks-node-${var.env}"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "node_worker" {
  role       = aws_iam_role.payments_eks_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy"
}

resource "aws_iam_role_policy_attachment" "node_cni" {
  role       = aws_iam_role.payments_eks_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy"
}

resource "aws_iam_role_policy_attachment" "node_registry" {
  role       = aws_iam_role.payments_eks_node.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

# --- API tier (stateless, autoscaled by CPU / queue depth) ---
resource "aws_eks_node_group" "api" {
  cluster_name    = aws_eks_cluster.pay.name
  node_group_name = "api"
  node_role_arn   = aws_iam_role.payments_eks_node.arn
  instance_types  = ["m6i.large"]
  scaling_config {
    desired_size = var.api_nodes_desired
    max_size     = var.api_nodes_max
    min_size     = var.api_nodes_min
  }
  labels = { tier = "api" }
  tags   = merge(local.common_tags, { Tier = "api" })
}

# --- QoS worker pools (one per priority class) ---
resource "aws_eks_node_group" "worker_p0" {
  cluster_name    = aws_eks_cluster.pay.name
  node_group_name = "worker-p0"
  node_role_arn   = aws_iam_role.payments_eks_node.arn
  instance_types  = ["c6i.2xlarge"]
  scaling_config {
    desired_size = var.worker_p0_desired
    max_size     = var.worker_p0_max
    min_size     = var.worker_p0_min
  }
  labels = { tier = "worker", class = "P0" }
  tags   = merge(local.common_tags, { Tier = "worker", Class = "P0" })
}

resource "aws_eks_node_group" "worker_p1" {
  cluster_name    = aws_eks_cluster.pay.name
  node_group_name = "worker-p1"
  node_role_arn   = aws_iam_role.payments_eks_node.arn
  instance_types  = ["c6i.2xlarge"]
  scaling_config {
    desired_size = var.worker_p1_desired
    max_size     = var.worker_p1_max
    min_size     = var.worker_p1_min
  }
  labels = { tier = "worker", class = "P1" }
  tags   = merge(local.common_tags, { Tier = "worker", Class = "P1" })
}

resource "aws_eks_node_group" "worker_p2" {
  cluster_name    = aws_eks_cluster.pay.name
  node_group_name = "worker-p2"
  node_role_arn   = aws_iam_role.payments_eks_node.arn
  instance_types  = ["c6i.2xlarge"]
  scaling_config {
    desired_size = var.worker_p2_desired
    max_size     = var.worker_p2_max
    min_size     = var.worker_p2_min
  }
  labels = { tier = "worker", class = "P2" }
  tags   = merge(local.common_tags, { Tier = "worker", Class = "P2" })
}

resource "aws_eks_node_group" "worker_p3" {
  cluster_name    = aws_eks_cluster.pay.name
  node_group_name = "worker-p3"
  node_role_arn   = aws_iam_role.payments_eks_node.arn
  instance_types  = ["c6i.2xlarge"]
  scaling_config {
    desired_size = var.worker_p3_desired
    max_size     = var.worker_p3_max
    min_size     = var.worker_p3_min
  }
  labels = { tier = "worker", class = "P3" }
  tags   = merge(local.common_tags, { Tier = "worker", Class = "P3" })
}

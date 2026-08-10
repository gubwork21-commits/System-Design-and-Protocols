# Infrastructure-as-Code — baseline topology for the payment platform.
# Provider files split as: main.tf (providers/GSLB), eks.tf (K8s), redis.tf (queue),
# database.tf (sharded SQL), variables.tf, outputs.tf.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.0"
    }
  }
  backend "s3" {
    bucket = "payments-tfstate"
    key    = "payment-platform/terraform.tfstate"
    region = "ap-south-1"
  }
}

provider "aws" {
  region = var.region
}

provider "kubernetes" {
  host                   = aws_eks_cluster.pay.endpoint
  cluster_ca_certificate = base64decode(aws_eks_cluster.pay.certificate_authority[0].data)
  token                  = data.aws_eks_cluster_auth.pay.token
}

data "aws_eks_cluster_auth" "pay" {
  name = aws_eks_cluster.pay.name
}

locals {
  cluster_name = "payments-${var.env}"
  common_tags = {
    Environment = var.env
    ManagedBy   = "terraform"
    System      = "payments"
  }
}

# ---------------------------------------------------------------------------
# LAYER 1 — GSLB: AWS Global Accelerator (anycast, health-driven cross-region routing)
# ---------------------------------------------------------------------------
resource "aws_globalaccelerator_accelerator" "pay" {
  name            = "payments-gslb-${var.env}"
  ip_address_type = "IPV4"
  enabled         = true
  attributes {
    flow_logs_enabled   = true
    flow_logs_s3_bucket = var.flow_logs_bucket
  }
}

resource "aws_globalaccelerator_listener" "pay" {
  accelerator_arn = aws_globalaccelerator_accelerator.pay.arn
  client_affinity = "NONE"     # edge is stateless; no sticky required
  protocol        = "TCP"
  port_range {
    from_port = 443
    to_port   = 443
  }
}

# Cross-region endpoint groups: primary (60%) and DR (40%) by health + weight.
resource "aws_globalaccelerator_endpoint_group" "primary" {
  listener_arn             = aws_globalaccelerator_listener.pay.arn
  endpoint_group_region    = var.region
  traffic_dial_percentage  = 60
  health_check_path        = "/healthz"
  health_check_interval_seconds = 30
  endpoint_configuration {
    endpoint_id = aws_lb.edge.arn
    weight      = 100
  }
}

resource "aws_globalaccelerator_endpoint_group" "dr" {
  listener_arn             = aws_globalaccelerator_listener.pay.arn
  endpoint_group_region    = var.dr_region
  traffic_dial_percentage  = 40
  health_check_path        = "/healthz"
  health_check_interval_seconds = 30
  endpoint_configuration {
    endpoint_id = var.dr_edge_nlb_arn
    weight      = 100
  }
}

# ---------------------------------------------------------------------------
# LAYER 2 — Edge NLB (L4) in front of Envoy (L7); Envoy config in ../load-balancer
# ---------------------------------------------------------------------------
resource "aws_lb" "edge" {
  name               = "payments-edge-${var.env}"
  internal           = false
  load_balancer_type = "network"
  subnets            = var.public_subnet_ids
  enable_cross_zone_load_balancing = true
  tags               = local.common_tags
}

resource "aws_lb_target_group" "edge" {
  name     = "payments-edge-tg-${var.env}"
  port     = 443
  protocol = "TCP"
  vpc_id   = var.vpc_id
  health_check {
    protocol            = "HTTPS"
    path                = "/healthz"
    interval            = 30
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "edge" {
  load_balancer_arn = aws_lb.edge.arn
  port              = 443
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.edge.arn
  }
}

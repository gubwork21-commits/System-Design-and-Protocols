variable "env" {
  type        = string
  description = "Deployment environment (dev, staging, prod)"
  default     = "prod"
}

variable "region" {
  type        = string
  description = "Primary region"
  default     = "ap-south-1"
}

variable "dr_region" {
  type        = string
  description = "Disaster-recovery / secondary region"
  default     = "ap-southeast-1"
}

variable "vpc_id" {
  type        = string
  description = "VPC for the platform"
}

variable "public_subnet_ids" {
  type        = list(string)
  description = "Public subnet IDs for the edge NLB"
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private subnet IDs for EKS, Redis, and DB"
}

variable "dr_edge_nlb_arn" {
  type        = string
  description = "ARN of the DR region edge NLB (for GSLB endpoint group)"
}

variable "flow_logs_bucket" {
  type        = string
  description = "S3 bucket for Global Accelerator flow logs"
  default     = "payments-gslb-flowlogs"
}

# --- API tier ---
variable "api_nodes_min" {
  type    = number
  default = 6
}
variable "api_nodes_desired" {
  type    = number
  default = 20
}
variable "api_nodes_max" {
  type    = number
  default = 80
}

# --- Worker pools (per priority class) ---
variable "worker_p0_min" { type = number; default = 30 }
variable "worker_p0_desired" { type = number; default = 60 }
variable "worker_p0_max" { type = number; default = 120 }

variable "worker_p1_min" { type = number; default = 20 }
variable "worker_p1_desired" { type = number; default = 40 }
variable "worker_p1_max" { type = number; default = 80 }

variable "worker_p2_min" { type = number; default = 10 }
variable "worker_p2_desired" { type = number; default = 20 }
variable "worker_p2_max" { type = number; default = 40 }

variable "worker_p3_min" { type = number; default = 3 }
variable "worker_p3_desired" { type = number; default = 8 }
variable "worker_p3_max" { type = number; default = 20 }

# --- Redis ---
variable "redis_node_type" {
  type    = string
  default = "cache.r6g.large"
}

# --- Database shards ---
variable "ledger_shard_count" {
  type    = number
  description = "Number of ledger shard clusters (see docs/capacity_model.md)"
  default = 16
}
variable "ledger_instance_class" {
  type    = string
  default = "db.r6g.2xlarge"
}
variable "ledger_storage_gb" {
  type    = number
  default = 1024
}
variable "ledger_storage_max_gb" {
  type    = number
  default = 4096
}

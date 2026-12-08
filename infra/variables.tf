variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name" {
  description = "Prefix for resource names"
  type        = string
  default     = "medicaid-lakehouse"
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query scan limit for the Athena workgroup (cost guardrail), in bytes"
  type        = number
  default     = 10737418240 # 10 GB
}

variable "enable_redshift" {
  description = "Create a Redshift Serverless namespace and workgroup for BI"
  type        = bool
  default     = false
}

variable "redshift_base_capacity" {
  type    = number
  default = 8
}

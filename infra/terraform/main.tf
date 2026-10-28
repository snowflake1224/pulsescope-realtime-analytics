terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.0" }
  }
}
provider "aws" {
  region = var.region
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "archive_days" {
  type    = number
  default = 30
}

locals {
  name     = "sd3-analytics-${var.environment}"
  services = toset(["ingest", "processor", "query", "replay", "web"])
  tags = {
    Project     = "sd3-realtime-analytics"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

resource "aws_ecr_repository" "service" {
  for_each = local.services
  name     = "${local.name}/${each.key}"
  image_scanning_configuration { scan_on_push = true }
  encryption_configuration { encryption_type = "AES256" }
  tags = local.tags
}
resource "aws_ecr_lifecycle_policy" "service" {
  for_each   = aws_ecr_repository.service
  repository = each.value.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep 20 release images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 20
      }
      action = { type = "expire" }
    }]
  })
}
resource "aws_cloudwatch_log_group" "service" {
  for_each          = local.services
  name              = "/${local.name}/${each.key}"
  retention_in_days = 14
  tags              = local.tags
}
resource "aws_s3_bucket" "archive" {
  bucket_prefix = "${local.name}-archive-"
  force_destroy = false
  tags          = local.tags
}
resource "aws_s3_bucket_public_access_block" "archive" {
  bucket                  = aws_s3_bucket.archive.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "archive" {
  bucket = aws_s3_bucket.archive.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
resource "aws_s3_bucket_lifecycle_configuration" "archive" {
  bucket = aws_s3_bucket.archive.id
  rule {
    id     = "archive-expiry"
    status = "Enabled"
    filter {}
    expiration {
      days = var.archive_days
    }
  }
}
output "repositories" {
  value = { for k, v in aws_ecr_repository.service : k => v.repository_url }
}
output "archive_bucket" {
  value = aws_s3_bucket.archive.id
}

variable "aws_region" {
  description = "AWS region; confirm before deployment."
  type        = string
  default     = "eu-west-1"
}

variable "subnet_id" {
  description = "Existing subnet with a route to SSM and required package registries."
  type        = string
}

variable "instance_type" {
  description = "Initial demo hypothesis; must be validated against measured resource use."
  type        = string
  default     = "t3.xlarge"
}

variable "root_volume_gib" {
  description = "Encrypted gp3 root volume size; Docker images and data share this disk."
  type        = number
  default     = 80
  validation {
    condition     = var.root_volume_gib >= 40
    error_message = "Use at least 40 GiB for the demo."
  }
}

variable "associate_public_ip_address" {
  description = "Set true only when the subnet requires a public address for outbound access."
  type        = bool
  default     = false
}

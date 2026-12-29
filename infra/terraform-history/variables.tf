variable "aws_region" {
  description = "Approved region for the history bucket."
  type        = string
}

variable "aws_account_id" {
  description = "Approved 12-digit AWS account ID; the provider refuses other accounts."
  type        = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.aws_account_id))
    error_message = "Provide a 12-digit AWS account ID."
  }
}

variable "history_trusted_principal_arn" {
  description = "ARN of the IAM user or role allowed to assume the history role."
  type        = string
  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:(user|role)/.+$", var.history_trusted_principal_arn))
    error_message = "Provide a specific IAM user or role ARN."
  }
}

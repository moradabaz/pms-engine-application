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

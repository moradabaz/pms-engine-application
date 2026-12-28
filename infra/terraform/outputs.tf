output "instance_id" {
  description = "Use with AWS Systems Manager Session Manager."
  value       = aws_instance.demo.id
}

output "private_ip" {
  value = aws_instance.demo.private_ip
}

output "front_door_endpoint_hostname" {
  description = "Front Door endpoint hostname for DNS configuration"
  value       = module.front_door.endpoint_hostname
}

output "front_door_profile_id" {
  description = "Front Door profile resource ID"
  value       = module.front_door.profile_id
}

output "front_door_endpoint_id" {
  description = "Front Door endpoint resource ID"
  value       = module.front_door.endpoint_id
}

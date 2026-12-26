output "url" {
  value = "https://${var.site_host}"
}

output "namespace" {
  value = local.namespace
}

output "image" {
  value = var.site_image
}

output "relay_host" {
  value = var.relay_host
}

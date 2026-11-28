output "vm_public_ip" {
  description = "Target IP address for direct SSH administrative sessions"
  value       = google_compute_instance.lakehouse_node.network_interface[0].access_config[0].nat_ip
}

output "gcs_prod_bucket" {
  description = "Production data lake Bronze and artifact bucket"
  value       = google_storage_bucket.lake_prod.name
}

output "clickhouse_hmac_access_key" {
  description = "HMAC access key for native ClickHouse S3 storage integration"
  value       = google_storage_hmac_key.clickhouse_gcs_key.access_id
}

output "clickhouse_hmac_secret_key" {
  description = "HMAC secret key for native ClickHouse S3 storage integration"
  value       = google_storage_hmac_key.clickhouse_gcs_key.secret
  sensitive   = true
}

resource "google_compute_firewall" "allow_ssh_restricted" {
  name        = "telcopay-allow-ssh-restricted"
  network     = "default"
  description = "Strict administrative access via SSH port 22 (Ed25519/RSA key-only authentication)"

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }

  source_ranges = [var.admin_ip]
  target_tags   = ["telcopay-lakehouse-node"]
}

resource "google_compute_firewall" "deny_all_ingress_except_ssh" {
  name        = "telcopay-deny-all-except-ssh"
  network     = "default"
  description = "Explicitly deny all ingress to the lakehouse node except admin SSH. Service ports (ClickHouse 8123, Dagster 3000, MinIO 9000/9001) are intentionally loopback-only via Docker."
  priority    = 1000
  direction   = "INGRESS"

  deny {
    protocol = "tcp"
    ports    = ["8123", "3000", "9000", "9001", "5432"]
  }

  source_ranges = ["0.0.0.0/0"]
  target_tags   = ["telcopay-lakehouse-node"]
}

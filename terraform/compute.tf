resource "google_compute_disk" "data_disk" {
  name        = "telcopay-persistent-data-volume"
  type        = "pd-standard"
  size        = 25
  zone        = var.zone
  description = "Detachable storage volume for ClickHouse parts and Dagster Postgres DB"

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_compute_instance" "lakehouse_node" {
  name         = "telcopay-lakehouse-host"
  machine_type = "e2-medium"
  zone         = var.zone
  tags         = ["telcopay-lakehouse-node"]

  scheduling {
    preemptible       = var.is_spot
    automatic_restart = !var.is_spot
  }

  boot_disk {
    auto_delete = true
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = 20
      type  = "pd-standard"
    }
  }

  attached_disk {
    source      = google_compute_disk.data_disk.id
    device_name = "telcopay-data"
    mode        = "READ_WRITE"
  }

  network_interface {
    network = "default"
    access_config {
      // Ephemeral public IPv4 address provisioned for direct SSH routing
    }
  }

  service_account {
    email  = google_service_account.lakehouse_sa.email
    scopes = ["storage-rw", "logging-write"]
  }

  metadata_startup_script = file("${path.module}/scripts/startup.sh")
}

resource "google_compute_resource_policy" "daily_snapshot" {
  count  = var.enable_disk_snapshots ? 1 : 0
  name   = "telcopay-daily-snapshot-policy"
  region = var.region
  snapshot_schedule_policy {
    schedule {
      daily_schedule {
        days_in_cycle = 1
        start_time    = "04:00"
      }
    }
    retention_policy {
      max_retention_days    = 14
      on_source_disk_delete = "KEEP_AUTO_SNAPSHOTS"
    }
  }
}

resource "google_compute_disk_resource_policy_attachment" "data_disk_attachment" {
  count = var.enable_disk_snapshots ? 1 : 0
  name  = google_compute_resource_policy.daily_snapshot[0].name
  disk  = google_compute_disk.data_disk.name
  zone  = var.zone
}
